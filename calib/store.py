"""校准表存储：一份物理 64 MiB 原表 + 4 KiB 块覆盖层。

磁盘模型（满足“修复期间卷上新增实占峰值 ≤ 65 MiB”）
------------------------------------------------------
- ``table.bin``：唯一的 64 MiB 物理表，由确定性格式生成。
  * 原始视图 ``original`` 永远读取其前 ``TABLE_SIZE`` 字节；
  * 旧模式缺陷路径会以 O_APPEND 在其后追加 4 KiB 错写块（演练三笔 +
    回退后一笔，共 +16 KiB），但前缀 64 MiB 永不被改写；
  * 修复模式**绝不**就地改写 ``table.bin``，因此不存在第二份 64 MiB 拷贝。
- ``overlay/blocks/<seq>-b<block>.bin``：修复模式每笔已确认更正的 4 KiB
  不可变载荷；同一 block 以 journal 中最大 seq 的记录为准（最后一笔已确认）。
- ``overlay/journal.jsonl``：只增审计日志（提交、尾部恢复均落账）。
- ``state.json``：当前模式、提交序号、旧模式错写计数（原子替换）。

逻辑上存在三张“表视图”，但物理上只有一份 64 MiB 数据 + 若干 4 KiB 块：
``original``（原始 64 MiB）、``fixed``（原表 + 覆盖拼装的补正 64 MiB）、
``legacy``（旧模式原始文件，含追加尾部，长度 > 64 MiB）。

下载在请求开始时快照覆盖映射，因此一个暂停在半路的旧下载即使在期间发生
切换/恢复/新更正，仍按发起时绑定的视图交付（``original`` 更是直接绑定
永不改变的前 64 MiB 前缀）。
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import os
import shutil
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

from . import tablefmt
from .config import (
    BLOCK_SIZE,
    DISK_BUDGET_BYTES,
    INITIAL_MODE,
    TABLE_BLOCKS,
    TABLE_SIZE,
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class RecoveryInProgressError(RuntimeError):
    """同一进程已有一轮尾部恢复在扫描中。"""


class RecoveryResetError(RuntimeError):
    """恢复轮次进行中数据被重置，本轮必须中止。"""


def _fsync_dir(path: Path) -> None:
    try:
        fd = os.open(str(path), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def dir_accounting(root: Path | str) -> dict[str, int]:
    """统计目录实际占用：apparent=逻辑字节和，allocated=st_blocks*512 实占。"""
    root = Path(root)
    apparent = 0
    allocated = 0
    files = 0
    if not root.exists():
        return {"files": 0, "apparent_bytes": 0, "allocated_bytes": 0}
    for dirpath, _dirnames, filenames in os.walk(root):
        for name in filenames:
            p = Path(dirpath) / name
            try:
                st = p.stat()
            except OSError:
                continue
            files += 1
            apparent += st.st_size
            # st_blocks 以 512B 为单位；这是卷上真实分配的块数
            allocated += st.st_blocks * 512
    return {"files": files, "apparent_bytes": apparent, "allocated_bytes": allocated}


class Store:
    def __init__(self, data_dir: str | Path):
        self.data_dir = Path(data_dir)
        self.table_path = self.data_dir / "table.bin"
        self.overlay_dir = self.data_dir / "overlay"
        self.blocks_dir = self.overlay_dir / "blocks"
        self.journal_path = self.overlay_dir / "journal.jsonl"
        self.state_path = self.data_dir / "state.json"
        self.base_sha_path = self.data_dir / "base.sha256"
        self.lock_path = self.data_dir / ".store.lock"
        # 恢复轮次状态：崩溃重启后续跑同一轮的事实来源（原子替换）
        self.recovery_path = self.overlay_dir / "recovery.json"

        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.blocks_dir.mkdir(parents=True, exist_ok=True)

        self._thread_lock = threading.RLock()
        # 跨进程串行化（compose 若未来扩多 worker 也安全）
        self._lock_fh = open(self.lock_path, "a+")

        self.mode: str = INITIAL_MODE
        self.seq: int = 0
        self.legacy_count: int = 0
        self.overrides: dict[int, dict[str, Any]] = {}
        # 当前恢复轮次状态（无进行中的轮次时为 None）；
        # _recovery_busy 保证同进程同一时刻只跑一轮扫描。
        self.recovery: dict[str, Any] | None = None
        self._recovery_busy = False
        self.started_at = _utc_now()

        self._load_state()
        self._rebuild_from_journal()
        self._load_recovery_state()
        self.ensure_sample()

    # ------------------------------------------------------------------ #
    # 事务 / 状态
    # ------------------------------------------------------------------ #
    @contextmanager
    def _tx(self) -> Iterator[None]:
        self._thread_lock.acquire()
        fcntl.flock(self._lock_fh.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(self._lock_fh.fileno(), fcntl.LOCK_UN)
            self._thread_lock.release()

    def _load_state(self) -> None:
        if not self.state_path.exists():
            return
        try:
            state = json.loads(self.state_path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            return
        if state.get("mode") in ("legacy", "fixed"):
            self.mode = state["mode"]
        try:
            self.seq = int(state.get("seq", 0))
            self.legacy_count = int(state.get("legacy_count", 0))
        except (TypeError, ValueError):
            pass

    def _write_state_locked(self) -> None:
        tmp = self.state_path.with_name("state.json.tmp")
        payload = {
            "mode": self.mode,
            "seq": self.seq,
            "legacy_count": self.legacy_count,
            "updated_at": _utc_now(),
        }
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.state_path)
        _fsync_dir(self.data_dir)

    # ------------------------------------------------------------------ #
    # 恢复轮次状态（recovery.json：轮次冻结快照 + 逐槽进度，原子替换）
    # ------------------------------------------------------------------ #
    def _load_recovery_state(self) -> None:
        if not self.recovery_path.exists():
            return
        try:
            rec = json.loads(self.recovery_path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            return
        if not isinstance(rec, dict) or "round_id" not in rec:
            return
        # 重启后续跑：上次强停时停在 running 的轮次仍按同一轮继续
        self.recovery = rec

    def _write_recovery_locked(self) -> None:
        if self.recovery is None:
            return
        tmp = self.recovery_path.with_name("recovery.json.tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(self.recovery, f, ensure_ascii=False, indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.recovery_path)
        _fsync_dir(self.overlay_dir)

    def _rebuild_from_journal(self) -> None:
        """journal 是更正事实来源；重放以重建同块“最后一笔生效”索引。"""
        if not self.journal_path.exists():
            return
        with open(self.journal_path, "r", encoding="utf-8") as j:
            for line in j:
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if rec.get("kind") != "correction":
                    continue
                block = int(rec["block"])
                seq = int(rec["seq"])
                if seq > self.seq:
                    self.seq = seq
                # 顺序重放：后到的同块记录覆盖前者 => 最后一笔已确认生效
                self.overrides[block] = rec

    def ensure_sample(self) -> str:
        """确保 64 MiB 原始样表存在；已存在（含被旧模式追加过）则保留。"""
        if not self.table_path.exists():
            sha = tablefmt.write_sample_table(self.table_path)
            self._write_base_sha(sha)
            return sha
        if not self.base_sha_path.exists():
            sha = self._prefix_sha()
            self._write_base_sha(sha)
        return self.base_sha_path.read_text(encoding="utf-8").split()[0]

    def _write_base_sha(self, sha: str) -> None:
        self.base_sha_path.write_text(
            f"{sha}  table.bin  pristine first {TABLE_SIZE} bytes (64 MiB)\n",
            encoding="utf-8",
        )

    def _prefix_sha(self) -> str:
        h = hashlib.sha256()
        with open(self.table_path, "rb") as f:
            remaining = TABLE_SIZE
            while remaining > 0:
                chunk = f.read(min(1 << 20, remaining))
                if not chunk:
                    break
                h.update(chunk)
                remaining -= len(chunk)
        return h.hexdigest()

    def set_mode(self, mode: str) -> dict[str, Any]:
        if mode not in ("legacy", "fixed"):
            raise ValueError(f"unknown mode: {mode!r}")
        with self._tx():
            old = self.mode
            self.mode = mode
            self._write_state_locked()
            return {"changed": old != mode, "old_mode": old, "new_mode": mode,
                    "status": self.status()}

    def note_legacy_write(self) -> None:
        with self._tx():
            self.legacy_count += 1
            self._write_state_locked()

    def reset(self) -> dict[str, Any]:
        """演练重置：清覆盖层/日志/计数，并在原路径重建确定性 64 MiB 样表。"""
        with self._tx():
            self._recovery_busy = False
            shutil.rmtree(self.overlay_dir, ignore_errors=True)
            self.blocks_dir.mkdir(parents=True, exist_ok=True)
            self.recovery = None
            if self.state_path.exists():
                self.state_path.unlink()
            if self.base_sha_path.exists():
                self.base_sha_path.unlink()
            # 直接截断重写，避免 temp+rename 瞬间并存两份 64 MiB
            sha = tablefmt.write_sample_table(self.table_path)
            self._write_base_sha(sha)
            self.overrides.clear()
            self.seq = 0
            self.legacy_count = 0
            self.mode = INITIAL_MODE
            self._write_state_locked()
            return self.status()

    # ------------------------------------------------------------------ #
    # 修复模式：块覆盖提交 / 尾部错写恢复
    # ------------------------------------------------------------------ #
    def _commit_locked(
        self, block: int, payload: bytes, source: str = "api", extra: dict | None = None
    ) -> dict[str, Any]:
        if not isinstance(block, int) or not (0 <= block < TABLE_BLOCKS):
            raise ValueError(f"block out of range: {block!r}")
        if len(payload) != BLOCK_SIZE:
            raise ValueError(
                f"correction must be exactly {BLOCK_SIZE} bytes, got {len(payload)}"
            )
        self.seq += 1
        seq = self.seq
        sha = hashlib.sha256(payload).hexdigest()
        try:
            tag = tablefmt.parse_block(payload).get("tag") or ""
        except Exception:  # 块头不规范也允许提交原始 4 KiB
            tag = ""
        fname = f"{seq:06d}-b{block}.bin"
        fpath = self.blocks_dir / fname
        tmp = self.blocks_dir / f"{fname}.tmp"
        with open(tmp, "wb") as f:
            f.write(payload)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, fpath)
        rec: dict[str, Any] = {
            "seq": seq,
            "ts": _utc_now(),
            "kind": "correction",
            "source": source,
            "block": block,
            "bytes": len(payload),
            "sha256": sha,
            "tag": tag,
            "file": str(fpath.relative_to(self.data_dir)),
        }
        if extra:
            rec.update(extra)
        with open(self.journal_path, "a", encoding="utf-8") as j:
            j.write(json.dumps(rec, ensure_ascii=False) + "\n")
            j.flush()
            os.fsync(j.fileno())
        self.overrides[block] = rec  # 同块后写覆盖先写 => 最后一笔已确认生效
        # 恢复轮进行中：只有测量台 API 新更正（而非恢复自身入账）才登记为
        # “本轮开始后确认的新更正”，使同块后续旧槽跳过、读回保留新值。
        # 恢复自身的同块多槽仍须逐槽入账，以满足“最后一个有效槽为准”。
        if (self.recovery is not None
                and source != "legacy-tail-recovery"):
            confirmed = self.recovery.setdefault("api_confirmed_blocks", [])
            if block not in confirmed:
                confirmed.append(block)
                confirmed.sort()
                self._write_recovery_locked()
        self._write_state_locked()
        return rec

    def commit_correction(
        self, block: int, payload: bytes, source: str = "api"
    ) -> dict[str, Any]:
        with self._tx():
            return self._commit_locked(block, payload, source=source)

    # ------------------------------------------------------------------ #
    # 恢复轮次状态查询
    # ------------------------------------------------------------------ #
    def recovery_status(self) -> dict[str, Any] | None:
        """返回当前/最近恢复轮次的对外状态副本；没有任何轮次时返回 None。"""
        with self._tx():
            if self.recovery is None:
                return None
            return self._recovery_result_locked()

    def _recovery_result_locked(self) -> dict[str, Any]:
        r = self.recovery
        processed = r.get("processed", 0)
        return {
            "round_id": r["round_id"],
            "state": r["state"],
            "started_at": r.get("started_at"),
            "finished_at": r.get("finished_at"),
            "frozen_tail_slots": r.get("frozen_tail_slots", 0),
            "frozen_raw_size": r.get("frozen_raw_size", 0),
            "next_slot": r.get("next_slot", 0),
            "processed_slots": processed,
            "remaining_slots": max(0, r.get("frozen_tail_slots", 0) - processed),
            "recovered_count": len(r.get("recovered", [])),
            "recovered": list(r.get("recovered", [])),
            "skipped": list(r.get("skipped", [])),
            # 因“块已有更新确认值”而跳过的块号（页面重点标出）
            "skipped_blocks": sorted({int(s["block"]) for s in r.get("skipped", [])
                                      if s.get("block") is not None}),
            # 校验失败、无有效块号的无效槽位号（同样永久跳过、不补录）
            "invalid_slot_numbers": sorted({
                int(s["slot"]) for s in r.get("skipped", [])
                if s.get("reason") == "invalid-slot"}),
            "invalid_slots": list(r.get("invalid_slots", [])),
            "baseline_blocks": list(r.get("baseline_blocks", [])),
            "api_confirmed_blocks": list(r.get("api_confirmed_blocks", [])),
        }

    def recover_legacy_tail(self) -> dict[str, Any]:
        """把旧模式追加在 table.bin 尾部的 4 KiB 错写槽位恢复为 fixed 更正。

        语义（修复模式恢复轮）
        ----------------------
        - 每轮开始时**冻结**当时的尾槽集合（只补录开始时已存在的完整 4 KiB
          槽），轮次之后新追加的尾槽不属于本轮，下一轮才会看到。
        - 逐槽处理、每个槽独立短事务；扫描线程不长期持锁，因此测量台在扫描
          期间提交的新更正能立刻拿到确认回执。
        - 槽位必须通过 magic + CRC + 块号范围校验。同块的旧更正按槽位顺序
          入账，最后一个有效槽在 journal 中 seq 最大，即“最后一个有效槽为准”。
        - 某块若在本轮开始后确认过新更正（或轮次开始时已有覆盖），其对应旧
          槽一律跳过、永不补回，读回保留新值；跳过的块号在结果与页面标出。
        - 每个槽处理完即原子落盘轮次状态：强停后用原卷重启并再次调用本接口，
          会接着处理**同一轮**的剩余尾槽；已补录的槽只入账一次，已跳过的旧值
          在以后重试时也不会补回（跳过与已入账偏移双重持久化）。
        """
        # 同进程并发守卫：同一时刻只允许一轮扫描在跑
        with self._thread_lock:
            if self._recovery_busy:
                raise RecoveryInProgressError("已有一轮尾部恢复正在进行")
            self._recovery_busy = True
        try:
            return self._run_recovery_round()
        finally:
            with self._thread_lock:
                self._recovery_busy = False

    def _run_recovery_round(self) -> dict[str, Any]:
        with self._tx():
            if not self.table_path.exists():
                raise FileNotFoundError(self.table_path)

            # 续跑：存在未落盘完成的轮次（含强停后重启）=> 同一轮继续，
            # 不重新冻结尾槽。
            if self.recovery is not None and self.recovery.get("state") != "done":
                rnd = self.recovery
                rnd["state"] = "running"
                rnd["resumed_at"] = _utc_now()
                self._write_recovery_locked()
                resumed = True
            else:
                # 全新一轮：冻结开始时刻的尾槽集合
                size = self.table_path.stat().st_size
                tail_bytes = max(0, size - TABLE_SIZE)
                slot_count = tail_bytes // BLOCK_SIZE
                rnd = {
                    "round_id": _utc_now().replace(":", "").replace("-", "")
                               + f"-s{slot_count}",
                    "state": "running",
                    "started_at": _utc_now(),
                    "frozen_raw_size": size,
                    "frozen_tail_bytes": tail_bytes,
                    "frozen_tail_slots": slot_count,
                    "next_slot": 0,
                    # 轮次开始时已被确认更正覆盖的块：其旧槽整轮跳过
                    "baseline_blocks": sorted(self.overrides.keys()),
                    # 本轮开始后由测量台 API 新确认更正的块（不含恢复自身入账；
                    # baseline 块在判定时单独按 baseline_blocks 识别）
                    "api_confirmed_blocks": [],
                    "recovered": [],
                    "skipped": [],
                    "invalid_slots": [],
                    "processed": 0,
                }
                self.recovery = rnd
                self._write_recovery_locked()
                resumed = False

            round_id = rnd["round_id"]
            slot_count = int(rnd["frozen_tail_slots"])
            # journal 中已入账的尾槽偏移：崩溃/重复入账的第二道保险
            committed_offsets = self._committed_tail_offsets_locked()

        while True:
            # 短事务取当前槽位描述；锁在槽与槽之间释放，新更正可即时确认
            with self._tx():
                if self.recovery is None or self.recovery.get("round_id") != round_id:
                    raise RecoveryResetError("恢复轮次已被重置，本轮中止")
                slot = int(self.recovery["next_slot"])
                if slot >= slot_count:
                    break
                offset = TABLE_SIZE + slot * BLOCK_SIZE

            with open(self.table_path, "rb") as f:
                f.seek(offset)
                buf = f.read(BLOCK_SIZE)
            info = tablefmt.parse_block(buf)
            # 可选的逐槽节拍（默认 0、零开销）：用于演示/测试“扫描期间仍可
            # 确认新更正”，由环境变量 CALIB_RECOVERY_SLOT_DELAY 指定毫秒数。
            slot_delay_ms = int(os.environ.get("CALIB_RECOVERY_SLOT_DELAY", "0") or 0)
            if slot_delay_ms > 0:
                time.sleep(slot_delay_ms / 1000.0)
            valid = (
                len(buf) == BLOCK_SIZE
                and info["magic_ok"]
                and info["crc_ok"]
                and info["block_id"] is not None
                and 0 <= int(info["block_id"]) < TABLE_BLOCKS
            )

            with self._tx():
                if self.recovery is None or self.recovery.get("round_id") != round_id:
                    raise RecoveryResetError("恢复轮次已被重置，本轮中止")
                r = self.recovery
                # 重启续跑 / 状态文件落后时的幂等保护
                already = offset in committed_offsets or any(
                    int(x.get("tail_offset", -1)) == offset for x in r["recovered"]
                )
                if already and not any(
                    int(x.get("tail_offset", -1)) == offset for x in r["recovered"]
                ):
                    # journal 已入账但轮次状态缺记录（极端崩溃窗口）：
                    # 只补登记，不再二次入账
                    r["recovered"].append({
                        "slot": slot, "tail_offset": offset,
                        "block": int(info["block_id"]) if valid else None,
                        "tag": info.get("tag"), "deduplicated": True,
                    })
                elif not already and not valid:
                    entry = {"slot": slot, "offset": offset, "block": None,
                             "reason": "invalid-slot",
                             "magic_ok": info["magic_ok"],
                             "crc_ok": info["crc_ok"]}
                    r["invalid_slots"].append(entry)
                    r["skipped"].append(entry)
                elif not already:
                    block = int(info["block_id"])
                    baseline = r.get("baseline_blocks", [])
                    api_confirmed = r.get("api_confirmed_blocks", [])
                    if block in baseline or block in api_confirmed:
                        # 该块已有更新的确认更正（轮前覆盖或本轮期间的新更正）：
                        # 保留新值，旧槽跳过，且以后重试也不再补回
                        reason = ("baseline-override" if block in baseline
                                  else "newer-confirmed-correction")
                        r["skipped"].append({
                            "slot": slot, "offset": offset, "tail_offset": offset,
                            "block": block, "tag": info.get("tag"), "reason": reason,
                        })
                    else:
                        rec = self._commit_locked(
                            block,
                            buf,
                            source="legacy-tail-recovery",
                            extra={
                                "recovery_round": round_id,
                                "tail_slot": slot,
                                "tail_offset": offset,
                                "embedded_seq": info["record_seq"],
                                "embedded_tag": info["tag"],
                            },
                        )
                        committed_offsets.add(offset)
                        r["recovered"].append({
                            "slot": slot,
                            "tail_offset": offset,
                            "block": block,
                            "tag": info["tag"],
                            "embedded_seq": info["record_seq"],
                            "commit_seq": rec["seq"],
                            "sha256": rec["sha256"],
                        })
                r["next_slot"] = slot + 1
                r["processed"] = slot + 1
                self._write_recovery_locked()  # 每槽原子落盘 => 强停可续跑

        with self._tx():
            if self.recovery is None or self.recovery.get("round_id") != round_id:
                raise RecoveryResetError("恢复轮次已被重置，本轮中止")
            r = self.recovery
            r["state"] = "done"
            r["finished_at"] = _utc_now()
            self._write_recovery_locked()
            result = self._recovery_result_locked()

        result["ok"] = True
        result["resumed"] = resumed
        result["raw_size"] = int(rnd["frozen_raw_size"])
        result["tail_bytes"] = int(rnd["frozen_tail_bytes"])
        result["tail_slots"] = slot_count
        result["override_summary"] = self.override_summary()
        return result

    def _committed_tail_offsets_locked(self) -> set[int]:
        offsets: set[int] = set()
        if not self.journal_path.exists():
            return offsets
        with open(self.journal_path, "r", encoding="utf-8") as j:
            for line in j:
                try:
                    old = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if "tail_offset" in old:
                    try:
                        offsets.add(int(old["tail_offset"]))
                    except (TypeError, ValueError):
                        continue
        return offsets

    def override_summary(self) -> dict[str, Any]:
        return {str(b): {
            "seq": r["seq"], "tag": r.get("tag", ""),
            "source": r.get("source", ""), "sha256": r["sha256"],
        } for b, r in sorted(self.overrides.items())}

    # ------------------------------------------------------------------ #
    # 读回 / 下载视图
    # ------------------------------------------------------------------ #
    def resolve_view(self, view: str | None) -> tuple[str, int]:
        v = (view or "current").strip().lower()
        if v == "current":
            v = "fixed" if self.mode == "fixed" else "legacy"
        if v not in ("original", "fixed", "legacy", "raw"):
            raise ValueError(f"unknown view: {view!r}")
        if v == "raw":
            v = "legacy"
        if v == "original":
            return v, TABLE_SIZE
        if v == "fixed":
            return v, TABLE_SIZE
        return v, self.table_path.stat().st_size if self.table_path.exists() else 0

    def read_block(self, block: int, view: str = "current") -> tuple[bytes, dict]:
        if not isinstance(block, int) or not (0 <= block < TABLE_BLOCKS):
            raise ValueError(f"block out of range: {block!r}")
        resolved, _length = self.resolve_view(view)
        offset = block * BLOCK_SIZE
        if resolved == "fixed":
            rec = self.overrides.get(block)
            if rec is not None:
                payload = (self.data_dir / rec["file"]).read_bytes()
                return payload, {"view": resolved, "source": "overlay",
                                 "commit_seq": rec["seq"], "tag": rec.get("tag", "")}
            with open(self.table_path, "rb") as f:
                f.seek(offset)
                return f.read(BLOCK_SIZE), {"view": resolved, "source": "base",
                                            "commit_seq": None, "tag": None}
        # original 与 legacy 的前 16384 块都落在原表前缀（legacy 只在 EOF 追加）
        with open(self.table_path, "rb") as f:
            f.seek(offset)
            data = f.read(BLOCK_SIZE)
        source = "pristine-prefix" if resolved == "original" else "raw-prefix"
        return data, {"view": resolved, "source": source,
                      "commit_seq": None, "tag": None}

    def stream_view(self, view: str | None) -> Iterator[bytes]:
        """返回字节生成器。快照在生成器首次迭代时（响应开始）固化。"""
        resolved, length = self.resolve_view(view)
        snapshot = dict(self.overrides) if resolved == "fixed" else None
        table_path = self.table_path
        block_size = BLOCK_SIZE

        def generate() -> Iterator[bytes]:
            if resolved == "legacy":
                with open(table_path, "rb") as f:
                    while True:
                        chunk = f.read(1 << 20)
                        if not chunk:
                            break
                        yield chunk
                return

            if resolved == "original":
                with open(table_path, "rb") as f:
                    remaining = TABLE_SIZE
                    while remaining > 0:
                        chunk = f.read(min(1 << 20, remaining))
                        if not chunk:
                            break
                        remaining -= len(chunk)
                        yield chunk
                return

            # fixed：原表按块顺序读取，命中覆盖则替换为不可变更正载荷
            out = bytearray()
            with open(table_path, "rb") as f:
                for block in range(TABLE_BLOCKS):
                    base = f.read(block_size)
                    rec = snapshot.get(block) if snapshot else None
                    if rec is not None:
                        block_bytes = (self.data_dir / rec["file"]).read_bytes()
                    else:
                        block_bytes = base
                    out.extend(block_bytes)
                    if len(out) >= (1 << 20):
                        yield bytes(out)
                        out.clear()
            if out:
                yield bytes(out)

        return generate()

    def hash_view(self, view: str | None) -> tuple[str, int]:
        resolved, length = self.resolve_view(view)
        h = hashlib.sha256()
        for chunk in self.stream_view(resolved):
            h.update(chunk)
        return h.hexdigest(), length

    # ------------------------------------------------------------------ #
    # 状态 / 计量
    # ------------------------------------------------------------------ #
    def status(self) -> dict[str, Any]:
        accounting = dir_accounting(self.data_dir)
        try:
            usage = shutil.disk_usage(self.data_dir)
            volume = {"total_bytes": usage.total, "free_bytes": usage.free,
                      "used_bytes": usage.used}
        except OSError:
            volume = {}
        try:
            raw_size = self.table_path.stat().st_size
        except OSError:
            raw_size = 0
        return {
            "ok": True,
            "service_pid": os.getpid(),
            "started_at": self.started_at,
            "time": _utc_now(),
            "mode": self.mode,
            "initial_mode": INITIAL_MODE,
            "reset_allowed": False,  # 由 app 层覆盖为 config.ALLOW_RESET
            "block_size": BLOCK_SIZE,
            "table_blocks": TABLE_BLOCKS,
            "nominal_table_bytes": TABLE_SIZE,
            "disk_budget_bytes": DISK_BUDGET_BYTES,
            "table": {
                "path": str(self.table_path),
                "raw_size": raw_size,
                "grown_bytes": max(0, raw_size - TABLE_SIZE),
            },
            "corrections": {
                "committed_seq": self.seq,
                "overridden_block_count": len(self.overrides),
                "overridden_blocks": sorted(self.overrides.keys()),
                "last_per_block": self.override_summary(),
                "legacy_write_count": self.legacy_count,
            },
            "recovery": self._recovery_result_locked() if self.recovery else None,
            "disk": {**accounting, "volume": volume},
        }
