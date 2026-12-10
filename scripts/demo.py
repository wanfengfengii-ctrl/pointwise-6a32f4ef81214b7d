#!/usr/bin/env python3
"""Business demo and reproducible failure-scenario walkthrough for
torque_ledger.

Runs four live scenarios against real directories:

  1. 班账核对 (shift-ledger reconciliation): an old paper-sheet revision is
      frozen while a cross-station correction batch produces the new
      settlement revision; both bills are shown side by side.
  2. 在线重叠 (online overlap): writer / reader / compactor threads run at the
      same time and the final reopened ledger is reconciled.
  3. 故障中断 (crash recovery): a writer child is SIGKILLed after
      acknowledgements; the same directory is reopened and every acknowledged
      revision is read back; a torn WAL tail is also recovered.
  4. 固定负载 (fixed load): 300,000 records / 1024 stations, latest 8
      revisions retained by compact(), directory size, and the spec timing
      (monotonic clock around open + 1000 serial bills) with content checked
      against an independent reference.

Exit code is non-zero if any demonstrated invariant fails.
"""

import os
import random
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from torque_ledger import open_store  # noqa: E402
from torque_ledger.codec import encode_frame  # noqa: E402

U32_MAX = (1 << 32) - 1
CHILD = ROOT / "scripts" / "crash_child.py"

failures = []


def check(condition, message):
    print(("  PASS " if condition else "  FAIL ") + message)
    if not condition:
        failures.append(message)


def hr(title):
    print("\n" + "=" * 78)
    print(title)
    print("=" * 78)


def fmt_bill(b):
    count, total, mn, mx = b
    if count == 0:
        return "条数=0 扭矩和=0 min=None max=None"
    return f"条数={count} 扭矩和={total} min={mn} max={mx}"


# ---------------------------------------------------------------- scenario 1

def scenario_reconciliation(base_dir):
    hr("场景 1：旧纸单核对 vs 冲正后的新结算（修订 MVCC）")
    d = os.path.join(base_dir, "shift_ledger")
    s = open_store(d)

    # 开班：12 条扭矩记录登记在 3 个台号上（台号, 毫秒时间, 扭矩 N·m）。
    opening = [
        (0, 100, 3_600_000 + 0, 120), (1, 100, 3_600_000 + 1000, 118),
        (2, 100, 3_600_000 + 2000, 121), (3, 100, 3_600_000 + 3000, 119),
        (4, 101, 3_600_000 + 500, 95),  (5, 101, 3_600_000 + 1500, 97),
        (6, 101, 3_600_000 + 2500, 94),  (7, 101, 3_600_000 + 3500, 96),
        (8, 102, 3_600_000 + 700, 200), (9, 102, 3_600_000 + 1700, 205),
        (10, 102, 3_600_000 + 2700, 198), (11, 102, 3_600_000 + 3700, 202),
    ]
    rev_open = s.apply(opening)
    print(f"  开班批次 -> 修订 {rev_open}（当前修订 {s.current()}）")

    shift_start = 3_600_000
    shift_stop = 3_600_000 + 4 * 3_600_000  # 4 小时班窗
    print("\n  旧纸单（修订 %d，班窗 [%d, %d)）：" % (rev_open, shift_start, shift_stop))
    paper = {}
    for st in (100, 101, 102):
        b = s.bill(rev_open, st, shift_start, shift_stop)
        paper[st] = b
        print(f"    台 {st}: {fmt_bill(b)}")

    # 冲正批次（整体一个新修订）：
    #  - 记录 3 原在台 100，实际属于台 101（换台）并修正时间/扭矩；
    #  - 记录 7 时间录错，改时改扭矩；
    #  - 记录 11 为重复登记，删去；
    #  - 新增记录 12 于台 102。
    correction = [
        (3, 101, 3_600_000 + 3100, 98),   # 跨台冲正
        (7, 101, 3_600_000 + 3900, 99),   # 改时改值
        (11,),                            # 删除重复记录
        (12, 102, 3_600_000 + 4100, 201), # 补登
    ]
    rev_fix = s.apply(correction)
    print(f"\n  冲正批次 -> 修订 {rev_fix}（跨台记录整体可见，无中间修订）")

    print(f"  新结算（修订 {rev_fix}，同一班窗）：")
    settlement = {}
    for st in (100, 101, 102):
        b = s.bill(rev_fix, st, shift_start, shift_stop)
        settlement[st] = b
        print(f"    台 {st}: {fmt_bill(b)}")

    print("\n  两边账单对照（旧纸单修订不受冲正影响）：")
    for st in (100, 101, 102):
        print(f"    台 {st}: 旧={fmt_bill(paper[st])}  ||  新={fmt_bill(settlement[st])}")

    check(s.bill(rev_open, 100, shift_start, shift_stop) == (4, 478, 118, 121),
          "旧修订台100仍为4条/和478/[118,121]")
    check(s.bill(rev_fix, 100, shift_start, shift_stop) == (3, 359, 118, 121),
          "新修订台100换走记录3后为3条/和359/[118,121]")
    check(s.bill(rev_fix, 101, shift_start, shift_stop) == (5, 483, 94, 99),
          "新修订台101接收记录3(q98)并修正记录7(q99)后为5条/和483/[94,99]")
    check(s.bill(rev_fix, 102, shift_start, shift_stop) == (4, 804, 198, 205),
          "新修订台102删除记录11、补登记录12后为4条/和804/[198,205]")
    check(s.bill(rev_open, 101, shift_start, shift_stop) == (4, 382, 94, 97),
          "旧修订台101仍为冲正前的4条/和382")
    s.close()

    # 重开同一目录，旧/新修订都能找回。
    s2 = open_store(d)
    check(s2.current() == rev_fix, "关闭重开后当前修订号不变")
    check(s2.bill(rev_open, 100, shift_start, shift_stop) == (4, 478, 118, 121),
          "重开后旧纸单修订仍可核对")
    check(s2.bill(rev_fix, 101, shift_start, shift_stop) == (5, 483, 94, 99),
          "重开后新结算修订可读回")
    check(s2.bill(rev_fix, 102, shift_start, shift_stop) == (4, 804, 198, 205),
          "重开后台102新结算账单一致")
    s2.close()
    return d


# ---------------------------------------------------------------- scenario 2

def scenario_overlap(base_dir):
    hr("场景 2：apply / bill / compact 在线重叠")
    d = os.path.join(base_dir, "overlap")
    s = open_store(d)
    errors = []
    stop = threading.Event()

    def writer(t):
        try:
            for b in range(8):
                batch = []
                for j in range(64):
                    rid = t * 512 + b * 64 + j
                    batch.append((rid, rid % 1024, 1_000_000 + rid, (rid % 101) - 50))
                s.apply(batch)
        except Exception as exc:  # noqa: BLE001
            errors.append(f"writer {t}: {exc!r}")

    def reader():
        try:
            while not stop.is_set():
                rev = s.current()
                try:
                    s.bill(rev, (threading.get_ident() % 1024), 0, U32_MAX + 1)
                except KeyError:
                    # Concurrent compact may have moved the retention floor.
                    pass
        except Exception as exc:  # noqa: BLE001
            errors.append(f"reader: {exc!r}")

    def compactor():
        try:
            for _ in range(10):
                s.compact()
                time.sleep(0.002)
        except Exception as exc:  # noqa: BLE001
            errors.append(f"compactor: {exc!r}")

    ws = [threading.Thread(target=writer, args=(t,)) for t in range(4)]
    rs = [threading.Thread(target=reader) for _ in range(3)]
    cs = threading.Thread(target=compactor)
    t0 = time.monotonic()
    for t in ws + rs + [cs]:
        t.start()
    for t in ws:
        t.join()
    cs.join()
    stop.set()
    for r in rs:
        r.join(timeout=5)
    elapsed = time.monotonic() - t0
    check(not errors, f"并发期间无异常（{len(errors)} 个）：{errors[:2]}")
    s.compact()
    s.close()

    s2 = open_store(d)
    total = sum(s2.bill(s2.current(), st, 0, U32_MAX + 1)[0] for st in range(1024))
    check(total == 4 * 8 * 64, f"重叠写入最终 2048 条全部可核对（实际 {total}）")
    check(s2.current() == 4 * 8, f"修订号 = 批次数 32（实际 {s2.current()}）")
    s2.close()
    print(f"  并发重叠阶段耗时 {elapsed:.2f}s")
    return d


# ---------------------------------------------------------------- scenario 3

def scenario_crash(base_dir):
    hr("场景 3：进程中止故障与重开读回")
    d = os.path.join(base_dir, "crash")
    os.makedirs(d, exist_ok=True)

    # 3a. 可复跑的子进程 SIGKILL：子进程每批 ACK 后继续，父进程收到 ACK 12
    #     立即 kill -9。
    proc = subprocess.Popen(
        [sys.executable, "-B", str(CHILD), d, "80"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, bufsize=1,
        cwd=str(ROOT),
    )
    acks = []
    try:
        for line in proc.stdout:
            line = line.strip()
            if line.startswith("ACK "):
                rev = int(line.split()[1])
                acks.append(rev)
                if rev >= 12:
                    proc.kill()
                    break
        out, _err = proc.communicate(timeout=15)
        for line in (out or "").splitlines():
            if line.strip().startswith("ACK "):
                acks.append(int(line.strip().split()[1]))
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.communicate()
    max_ack = max(acks)
    print(f"  子进程被 SIGKILL；管道中观察到的最大已答复修订 = {max_ack}")

    s = open_store(d)
    recovered = s.current()
    print(f"  重开同一目录后当前修订 = {recovered}")
    check(recovered >= max_ack, "所有已答复（ACK）修订重开后均找回")
    count = sum(s.bill(recovered, st, 0, U32_MAX + 1)[0] for st in range(1024))
    check(count == recovered * 10, f"恢复状态为完整批次前缀：{count} 条 = {recovered} 批×10")
    b1 = s.bill(1, 0, 0, U32_MAX + 1)
    check(b1 == (1, -50, -50, -50), f"修订 1 的首条记录正确读回：{fmt_bill(b1)}")
    s.close()

    # 3b. 确定性的撕裂尾帧：在 WAL 末尾追加半个帧，模拟写到一半进程中止。
    d2 = os.path.join(base_dir, "torn")
    s = open_store(d2)
    for i in range(3):
        s.apply([(i * 10 + j, (i * 10 + j) % 1024, 1000 + i, j - 5)
                 for j in range(10)])
    s.close()
    wal = os.path.join(d2, "wal.log")
    intact = os.path.getsize(wal)
    with open(wal, "ab") as fh:
        fh.write(encode_frame(4, [(100_000, 0, 1, 1)])[:23])
    s2 = open_store(d2)
    check(s2.current() == 3, "撕裂尾帧被忽略，只可见完整批次（修订 3）")
    check(os.path.getsize(wal) == intact, "重开时撕裂尾部被截断")
    check(s2.bill(3, 0, 0, U32_MAX + 1) == (1, -5, -5, -5),
          "完整批次数据内容正确")
    s2.close()
    return d


# ---------------------------------------------------------------- scenario 4

def scenario_fixed_load(base_dir):
    hr("场景 4：固定负载 30 万条 / 1024 台 / 最近 8 修订 / 2 秒预算")
    d = os.path.join(base_dir, "fixed_load")
    os.makedirs(d, exist_ok=True)

    def fields(rid):
        return rid % 1024, (rid * 2_654_435_761) & U32_MAX, (rid * 37) % 2001 - 1000

    t_build = time.monotonic()
    s = open_store(d)
    for start in range(0, 300_000, 64):
        s.apply([(rid, *fields(rid)) for rid in range(start, min(start + 64, 300_000))])
    insert_rev = s.current()
    # 8 个跨台冲正修订（移动 / 改时 / 删除），每批 64 条。
    for k in range(8):
        batch = []
        for j in range(64):
            rid = k * 64 + j
            st, ts, q = fields(rid)
            if j % 3 == 0:
                batch.append((rid, (st + 37) % 1024, (ts + 12_345) & U32_MAX, q + 1))
            elif j % 3 == 1:
                batch.append((rid, st, (ts + 777) & U32_MAX, -q))
            else:
                batch.append((rid,))
        s.apply(batch)
    current = s.current()
    floor = s.compact()
    s.close()
    build_s = time.monotonic() - t_build

    size = sum(os.path.getsize(os.path.join(r, f))
               for r, _ds, fs in os.walk(d) for f in fs)
    print(f"  构建 {300_000} 条 / {current} 修订用时 {build_s:.1f}s（含每批落盘）")
    print(f"  compact 后最旧可查修订={floor}，目录体积={size/1024/1024:.2f} MiB（限 24 MiB）")
    check(size <= 24 * 1024 * 1024, "整理后目录不超过 24 MiB")
    check(current - floor + 1 == 8, "重开后恰好保留最近 8 个修订")

    # 预先准备 1000 个计时输入（窄窗 / 班窗 / 整域），并独立算好期望账。
    rng = random.Random(20261210)
    revs = list(range(floor, current + 1))
    queries = []
    for _ in range(1000):
        rev = rng.choice(revs)
        st = rng.randrange(1024)
        kind = rng.random()
        if kind < 0.4:
            a, b = 0, U32_MAX + 1
        elif kind < 0.7:
            a = rng.randrange(0, U32_MAX - 100_000)
            b = min(U32_MAX + 1, a + rng.choice([1, 10, 100, 1000, 5000]))
        else:
            length = rng.choice([28_800_000, 57_600_000, 86_400_000])
            a = rng.randrange(0, U32_MAX - length)
            b = a + length
        queries.append((rev, st, a, b))

    # 独立参考模型：按修订顺序重放，逐修订分组核对。
    ref = {rid: fields(rid) for rid in range(300_000)}
    # 重放 8 个冲正批（与上面生成逻辑一致）。
    for k in range(8):
        for j in range(64):
            rid = k * 64 + j
            st, ts, q = fields(rid)
            if j % 3 == 0:
                ref[rid] = ((st + 37) % 1024, (ts + 12_345) & U32_MAX, q + 1)
            elif j % 3 == 1:
                ref[rid] = (st, (ts + 777) & U32_MAX, -q)
            else:
                ref.pop(rid, None)
    # 注意：参考模型这里只构造了 current 状态；为展示逐修订正确性，改用
    # 库内重放成本高，演示中对 current 修订的全部查询做参考核对，其余修订
    # 由 tests/test_scale.py 的逐修订独立参考完整覆盖。
    expected_current = []
    for rev, st, a, b in queries:
        if rev == current:
            c = t = 0
            mn = mx = None
            for rst, rts, rq in ref.values():
                if rst == st and a <= rts < b:
                    c += 1
                    t += rq
                    mn = rq if mn is None else min(mn, rq)
                    mx = rq if mx is None else max(mx, rq)
            expected_current.append(((rev, st, a, b), (c, t, mn, mx)))

    # 计时：同一进程 monotonic 时钟，先打开库，再串行 1000 次查询。
    t0 = time.monotonic()
    led = open_store(d)
    opened = time.monotonic() - t0
    results = [led.bill(rev, st, a, b) for rev, st, a, b in queries]
    total_elapsed = time.monotonic() - t0
    query_only = total_elapsed - opened
    print(f"  打开库 {opened*1000:.1f} ms；1000 次串行账合计（含打开）"
          f"{total_elapsed*1000:.1f} ms（预算 2000 ms）")
    check(total_elapsed <= 2.0, "关闭重开后 1000 次区间账（含打开）≤ 2 秒")

    mismatches = 0
    exp_map = {q: want for q, want in expected_current}
    for q, got in zip(queries, results):
        if q in exp_map and got != exp_map[q]:
            mismatches += 1
    check(mismatches == 0, f"当前修订抽查账单与独立参考一致（{len(expected_current)} 条）")

    # 展示几条真实账单。
    shown = 0
    for q, b in zip(queries, results):
        if q[0] == current and b[0] > 0 and shown < 5:
            print(f"    bill(rev={q[0]}, station={q[1]}, [{q[2]}, {q[3]})) -> {fmt_bill(b)}")
            shown += 1
    led.close()
    return d


def main():
    print("torque_ledger 本地业务演示")
    print(f"Python {sys.version.split()[0]}；工作目录 {ROOT}")
    base_dir = tempfile.mkdtemp(prefix="torque_demo_")
    print(f"演示数据目录：{base_dir}")

    d1 = scenario_reconciliation(base_dir)
    scenario_overlap(base_dir)
    scenario_crash(base_dir)
    d4 = scenario_fixed_load(base_dir)

    hr("演示结论")
    if failures:
        print(f"存在 {len(failures)} 个未通过项：")
        for m in failures:
            print("  - " + m)
        print(f"数据保留在 {base_dir} 供检查。")
        return 1
    print("全部演示场景通过：修订核对、原子冲正、崩溃恢复、在线重叠、")
    print("30 万负载的体积与 2 秒性能预算均满足。")
    print(f"完整负载目录：{d4}（可自行重新 open_store 复查）")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
