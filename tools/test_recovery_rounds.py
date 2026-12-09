#!/usr/bin/env python3
"""尾部恢复轮次新语义回归测试（纯标准库，直接调用 Store，无需 Flask）。

覆盖任务书要求：
1. 每轮只补录开始时已有的完整有效尾槽；同块旧更正以最后一个有效槽为准。
2. 扫描逐槽短事务：期间测量台 API 新更正能立即拿到确认回执（不被整轮阻塞）。
3. 本轮开始后某块确认了新更正时，同块旧槽永久跳过、读回保留新值，
   跳过的块号在结果中标出；以后重试也不补回。
4. 强停后用原卷重启并再次恢复：接着处理同一轮尾槽；已补录槽只入账一次，
   已跳过的旧值不再补回。
5. 无效尾槽不补录并标记槽位号；轮次冻结后新追加的尾槽不属于本轮。
6. 同进程并发第二轮恢复被拒绝；reset 清除轮次状态。

用法：
    python3 tools/test_recovery_rounds.py            # 自动使用临时目录
    CALIB_DATA_DIR=... python3 tools/test_recovery_rounds.py
"""
from __future__ import annotations

import json
import shutil
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from calib import tablefmt  # noqa: E402
from calib.store import (  # noqa: E402
    RecoveryInProgressError,
    Store,
)

PASS = 0
FAIL = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name}  {detail}")


def append_tail(st: Store, block: int, tag: str, seq: int) -> bytes:
    """模拟旧模式 O_APPEND：把一个带块头的 4 KiB 槽追加到表尾。"""
    payload = tablefmt.make_block(block, tag, seq)
    with open(st.table_path, "ab") as f:
        f.write(payload)
    return payload


def append_garbage(st: Store) -> None:
    with open(st.table_path, "ab") as f:
        f.write(b"\x00" * 4096)


def main() -> int:
    work = Path(tempfile.mkdtemp(prefix="calib-recovery-test-"))
    try:
        print("== 1. 基本恢复 + 同块最后有效槽为准 + 重试幂等 ==")
        st = Store(work)
        p_b = append_tail(st, 1000, "BAD-A", 1)
        p_b = append_tail(st, 1000, "BAD-B", 2)
        p_c = append_tail(st, 2000, "BAD-C", 3)
        st.set_mode("fixed")
        res = st.recover_legacy_tail()
        check("3 槽全部补录", res["recovered_count"] == 3, str(res["recovered_count"]))
        check("无跳过/无无效槽", res["skipped"] == [] and res["invalid_slots"] == [])
        data, _ = st.read_block(1000, "fixed")
        check("块1000以最后有效槽 BAD-B 为准", data == p_b)
        data, _ = st.read_block(2000, "fixed")
        check("块2000=BAD-C", data == p_c)
        res2 = st.recover_legacy_tail()
        check("重试不重复入账（全部去重）",
              res2["recovered_count"] == 3
              and all(x.get("deduplicated") for x in res2["recovered"]))
        n_journal = sum(
            1 for line in st.journal_path.read_text().splitlines()
            if json.loads(line).get("source") == "legacy-tail-recovery")
        check("journal 恢复记录仍为 3 条", n_journal == 3, str(n_journal))
        del st
        shutil.rmtree(work, ignore_errors=True)

        print("== 2. 扫描期间新更正即时确认，同块旧槽跳过并保留新值 ==")
        st = Store(work)
        append_tail(st, 1000, "BAD-A", 1)
        append_tail(st, 1000, "BAD-B", 2)
        append_tail(st, 2000, "BAD-C", 3)
        st.set_mode("fixed")
        new_payload = tablefmt.make_block(1000, "NEW-1000", 99)
        release = threading.Event()
        orig_commit = st._commit_locked

        def patched(block, payload, source="api", extra=None):
            if (source == "legacy-tail-recovery" and extra
                    and extra.get("tail_slot") == 0):
                def inject():
                    st.commit_correction(1000, new_payload, source="api")
                    release.set()
                t = threading.Thread(target=inject)
                t.start()
                release.wait(5)
                t.join(5)
            return orig_commit(block, payload, source=source, extra=extra)

        st._commit_locked = patched
        res = st.recover_legacy_tail()
        check("API 新更正在扫描结束前完成确认", release.is_set())
        check("跳过块号标出 1000", res["skipped_blocks"] == [1000],
              str(res["skipped_blocks"]))
        check("跳过原因为本轮新更正",
              any(s.get("reason") == "newer-confirmed-correction"
                  for s in res["skipped"]))
        recovered = [(x["slot"], x["block"], x["tag"]) for x in res["recovered"]]
        check("补录 slot0(BAD-A)、slot2(BAD-C)，slot1 跳过",
              recovered == [(0, 1000, "BAD-A"), (2, 2000, "BAD-C")], str(recovered))
        data, _ = st.read_block(1000, "fixed")
        check("读回块1000保留新值", data == new_payload)
        res2 = st.recover_legacy_tail()
        check("重试后跳过的旧值仍不补回", res2["skipped_blocks"] == [1000])
        data, _ = st.read_block(1000, "fixed")
        check("重试后读回仍为新值", data == new_payload)
        del st
        shutil.rmtree(work, ignore_errors=True)

        print("== 3. 强停后续跑同一轮，已入账只一次，跳过不补回 ==")
        st = Store(work)
        append_tail(st, 1000, "BAD-A", 1)
        append_tail(st, 2000, "BAD-C", 3)
        append_tail(st, 3000, "BAD-E", 4)
        st.set_mode("fixed")

        class HardStop(Exception):
            pass

        class CrashStore(Store):
            def _commit_locked(self, block, payload, source="api", extra=None):
                rec = super()._commit_locked(block, payload,
                                             source=source, extra=extra)
                if (source == "legacy-tail-recovery" and extra
                        and extra.get("tail_slot") == 1):
                    raise HardStop  # 槽1 journal 已 fsync，模拟 SIGKILL
                return rec

        try:
            CrashStore(work).recover_legacy_tail()
            check("强停应抛出", False)
        except HardStop:
            check("处理完槽1后强停", True)
        disk = json.loads((work / "overlay/recovery.json").read_text())
        check("轮次状态落盘为 running", disk["state"] == "running")
        st2 = Store(work)  # 用原卷“重启”
        check("重启后自动载入未完成轮次",
              st2.recovery is not None and st2.recovery["state"] == "running")
        res = st2.recover_legacy_tail()
        check("续跑同一轮且 resumed=True",
              res["round_id"] == disk["round_id"] and res["resumed"] is True)
        check("整轮 3 槽补录",
              [(x["slot"], x["block"]) for x in res["recovered"]]
              == [(0, 1000), (1, 2000), (2, 3000)], str(res["recovered"]))
        n_journal = sum(
            1 for line in st2.journal_path.read_text().splitlines()
            if json.loads(line).get("source") == "legacy-tail-recovery")
        check("journal 恢复入账恰好 3 条（只入账一次）",
              n_journal == 3, str(n_journal))
        check("最终轮次状态 done", res["state"] == "done")
        del st2
        shutil.rmtree(work, ignore_errors=True)

        print("== 4. 轮前已有覆盖的块，其旧槽整轮跳过 ==")
        st = Store(work)
        pre = tablefmt.make_block(1000, "PRE-1000", 7)
        st.set_mode("fixed")
        st.commit_correction(1000, pre)
        append_tail(st, 1000, "BAD-A", 1)
        append_tail(st, 2000, "BAD-C", 3)
        res = st.recover_legacy_tail()
        check("块1000旧槽跳过、块2000补录",
              res["skipped_blocks"] == [1000] and res["recovered_count"] == 1)
        check("跳过原因 baseline-override",
              res["skipped"][0]["reason"] == "baseline-override")
        data, _ = st.read_block(1000, "fixed")
        check("读回保留轮前新值", data == pre)
        del st
        shutil.rmtree(work, ignore_errors=True)

        print("== 5. 无效槽标记 + 轮次冻结后新增尾槽不属本轮 ==")
        st = Store(work)
        append_tail(st, 1000, "BAD-A", 1)
        append_garbage(st)
        append_tail(st, 2000, "BAD-C", 3)
        st.set_mode("fixed")
        frozen = threading.Event()
        orig_write = st._write_recovery_locked

        def patched_write():
            orig_write()
            if st.recovery and st.recovery.get("next_slot") == 0 and not frozen.is_set():
                frozen.set()
                append_tail(st, 4000, "LATE-X", 8)  # 轮次开始后才出现
        st._write_recovery_locked = patched_write
        res = st.recover_legacy_tail()
        check("冻结 3 槽（不含轮后新槽）",
              res["frozen_tail_slots"] == 3, str(res["frozen_tail_slots"]))
        check("无效槽位号被标记", res["invalid_slot_numbers"] == [1],
              str(res["invalid_slot_numbers"]))
        check("有效 2 槽补录", res["recovered_count"] == 2)
        _, meta = st.read_block(4000, "fixed")
        check("轮后尾槽对应块4000本轮未补录", meta["source"] == "base", str(meta))
        res2 = st.recover_legacy_tail()
        late = [x for x in res2["recovered"]
                if not x.get("deduplicated") and x.get("block") == 4000]
        check("下一轮才补录块4000", len(late) == 1 and late[0]["tag"] == "LATE-X")
        del st
        shutil.rmtree(work, ignore_errors=True)

        print("== 6. 并发第二轮被拒绝；reset 清除轮次状态 ==")
        st = Store(work)
        for i in range(6):
            append_tail(st, 5000 + i, f"T{i}", i + 1)
        st.set_mode("fixed")
        hold = threading.Event()
        orig_commit = st._commit_locked

        def slow(block, payload, source="api", extra=None):
            if source == "legacy-tail-recovery" and extra and extra.get("tail_slot") == 0:
                hold.set(); time.sleep(0.3)
            return orig_commit(block, payload, source=source, extra=extra)
        st._commit_locked = slow
        errs = []

        def run():
            try:
                st.recover_legacy_tail()
            except RecoveryInProgressError as exc:
                errs.append(str(exc))
        t = threading.Thread(target=run)
        t.start()
        hold.wait(5)
        try:
            st.recover_legacy_tail()
            check("并发恢复应被拒绝", False)
        except RecoveryInProgressError:
            check("并发恢复抛出 RecoveryInProgressError", True)
        t.join(10)
        check("首轮正常完成", not errs, str(errs))
        st.recover_legacy_tail()
        check("recovery.json 已生成", st.recovery_path.exists())
        st.reset()
        check("reset 清除轮次状态文件与内存",
              not st.recovery_path.exists() and st.recovery is None)
        del st

        print(f"\n恢复轮次回归：{PASS} 通过, {FAIL} 失败")
        return 1 if FAIL else 0
    finally:
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
