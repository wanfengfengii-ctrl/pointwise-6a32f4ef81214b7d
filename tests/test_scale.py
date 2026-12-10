"""Fixed-load acceptance test for the task's performance/space contract.

Load: 300,000 records uniformly spread over 1024 stations, built through the
public ``apply`` API in batches of 64 (4688 insert revisions) followed by 8
cross-station correction revisions.  ``compact()`` retains the latest 8
revisions.  After close + reopen, 1000 pre-prepared serial interval bills
(narrow windows, shift windows and whole-station windows over all 8 retained
revisions) must total <= 2.0 s measured with ``time.monotonic()`` around open
+ queries in this process.  The compacted directory must be <= 24 MiB and
every bill must match an independent brute-force reference.
"""

import os
import random
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from torque_ledger import open_store  # noqa: E402

N_RECORDS = 300_000
N_STATIONS = 1024
BATCH = 64
KEEP = 8
BUDGET_SECONDS = 2.0
SIZE_LIMIT = 24 * 1024 * 1024
N_QUERIES = 1000
U32_MAX = (1 << 32) - 1
DAY_MS = 24 * 3600 * 1000
SHIFT_MS = 8 * 3600 * 1000


def record_fields(rid):
    station = rid % N_STATIONS
    ts = (rid * 2_654_435_761) & U32_MAX  # deterministic spread over u32
    torque = (rid * 37) % 2001 - 1000       # [-1000, 1000]
    return station, ts, torque


def build_insert_batches():
    batches = []
    for start in range(0, N_RECORDS, BATCH):
        chunk = []
        for rid in range(start, min(start + BATCH, N_RECORDS)):
            st, ts, q = record_fields(rid)
            chunk.append((rid, st, ts, q))
        batches.append(chunk)
    return batches


def build_correction_batches():
    """8 batches touching rids 0..511 once each (moves / retimes / deletes)."""
    batches = []
    for k in range(KEEP):
        changes = []
        for j in range(BATCH):
            rid = k * BATCH + j
            st, ts, q = record_fields(rid)
            action = j % 3
            if action == 0:  # cross-station move + new time
                changes.append((rid, (st + 37) % N_STATIONS,
                                 (ts + 12_345) & U32_MAX, q + 1))
            elif action == 1:  # same station, changed time and torque
                changes.append((rid, st, (ts + 777) & U32_MAX, -q))
            else:  # delete
                changes.append((rid,))
        batches.append(changes)
    return batches


def prepare_queries(retained_revs, seed=20261210):
    rng = random.Random(seed)
    queries = []
    for _ in range(N_QUERIES):
        rev = rng.choice(retained_revs)
        station = rng.randrange(N_STATIONS)
        kind = rng.random()
        if kind < 0.4:  # whole domain / whole shift-equivalent
            start, stop = 0, U32_MAX + 1
            window = "whole"
        elif kind < 0.7:  # narrow millisecond window
            start = rng.randrange(0, U32_MAX - 100_000)
            width = rng.choice([1, 2, 5, 10, 50, 200, 1000, 5000])
            stop = min(U32_MAX + 1, start + width)
            window = "narrow"
        else:  # broad shift / day window, possibly aligned
            length = rng.choice([SHIFT_MS, 2 * SHIFT_MS, DAY_MS,
                                 rng.randrange(1_000_000, DAY_MS)])
            start = rng.randrange(0, U32_MAX - length)
            stop = start + length
            window = "shift"
        queries.append((rev, station, start, stop, window))
    return queries


def expected_answers(insert_batches, correction_batches, retained_revs, queries):
    """Brute-force expected bills, building one retained revision at a time."""
    state = {}
    for batch in insert_batches:
        for rid, st, ts, q in batch:
            state[rid] = (st, ts, q)
    # Revision after all inserts is insert_rev = len(insert_batches).
    answers = {}
    by_rev = {rev: [] for rev in retained_revs}
    for idx, q in enumerate(queries):
        by_rev[q[0]].append(idx)

    for k, batch in enumerate(correction_batches, start=1):
        rev = len(insert_batches) + k
        for ch in batch:
            if len(ch) == 1 or ch[1] is None:
                state.pop(ch[0], None)
            else:
                state[ch[0]] = (ch[1], ch[2], ch[3])
        if rev not in by_rev:
            continue
        groups = {}
        for rec in state.values():
            groups.setdefault(rec[0], []).append(rec)
        for idx in by_rev[rev]:
            _rev, station, start, stop, _kind = queries[idx]
            count = total = 0
            mn = mx = None
            for st, ts, q in groups.get(station, ()):
                if start <= ts < stop:
                    count += 1
                    total += q
                    mn = q if mn is None else min(mn, q)
                    mx = q if mx is None else max(mx, q)
            answers[idx] = (count, total, mn, mx)
    return [answers[i] for i in range(len(queries))]


class TestFixedLoad(unittest.TestCase):
    def test_300k_load_performance_space_and_correctness(self):
        d = tempfile.mkdtemp(prefix="tl_scale_")
        insert_batches = build_insert_batches()
        correction_batches = build_correction_batches()
        insert_rev = len(insert_batches)          # 4688
        current_rev = insert_rev + KEEP           # 4696
        floor_rev = current_rev - (KEEP - 1)      # 4689
        retained_revs = list(range(floor_rev, current_rev + 1))
        self.assertEqual(len(retained_revs), 8)

        # --- Build the fixed load through the public API -------------------
        t_build0 = time.monotonic()
        store = open_store(d)
        for batch in insert_batches:
            store.apply(batch)
        self.assertEqual(store.current(), insert_rev)
        for batch in correction_batches:
            store.apply(batch)
        self.assertEqual(store.current(), current_rev)
        build_seconds = time.monotonic() - t_build0

        floor = store.compact()
        self.assertEqual(floor, floor_rev)
        store.close()

        # --- Space budget after compaction --------------------------------
        total_bytes = 0
        for root, _dirs, files in os.walk(d):
            for f in files:
                total_bytes += os.path.getsize(os.path.join(root, f))
        print(f"\n[scale] build {N_RECORDS} records / {current_rev} revisions "
              f"in {build_seconds:.2f}s; compacted dir = {total_bytes/1024/1024:.2f} MiB")
        self.assertLessEqual(total_bytes, SIZE_LIMIT,
                             f"directory {total_bytes} bytes exceeds 24 MiB")

        # --- Timing inputs prepared in advance (and their expected answers) -
        queries = prepare_queries(retained_revs)
        expected = expected_answers(insert_batches, correction_batches,
                                    retained_revs, queries)
        narrow = sum(1 for q in queries if q[4] == "narrow")
        whole = sum(1 for q in queries if q[4] == "whole")
        shift = N_QUERIES - narrow - whole
        print(f"[scale] queries prepared: {whole} whole-domain, "
              f"{shift} shift/wide, {narrow} narrow")

        # --- The measured window: open first, then serial queries ----------
        t0 = time.monotonic()
        reopened = open_store(d)
        self.assertEqual(reopened.current(), current_rev)
        results = []
        for rev, station, start, stop, _kind in queries:
            results.append(reopened.bill(rev, station, start, stop))
        elapsed = time.monotonic() - t0
        reopened.close()
        print(f"[scale] open + {N_QUERIES} serial bills: {elapsed*1000:.1f} ms "
              f"(budget {BUDGET_SECONDS*1000:.0f} ms)")
        self.assertLessEqual(elapsed, BUDGET_SECONDS,
                             f"open+1000 bills took {elapsed:.3f}s > 2.0s")

        # --- Content correctness against the independent reference ---------
        mismatches = 0
        for i, (got, want) in enumerate(zip(results, expected)):
            if got != want:
                mismatches += 1
                if mismatches <= 10:
                    print(f"[scale] MISMATCH query {i}: q={queries[i]} "
                          f"got={got} want={want}")
        self.assertEqual(mismatches, 0, f"{mismatches} bill results wrong")

        # --- Retention contract on the reopened store ---------------------
        check = open_store(d)
        self.assertEqual(check.current(), current_rev)
        for old in (0, floor_rev - 1, insert_rev):
            with self.assertRaises(KeyError, msg=f"rev {old} should be reclaimed"):
                check.bill(old, 0, 0, U32_MAX + 1)
        for rev in retained_revs:
            self.assertIsNotNone(check.bill(rev, 0, 0, U32_MAX + 1))
        # A known deleted correction rid (rid 2, j=2 in batch k=0 -> rev
        # floor_rev=4689) must be absent at rev 4689 but present at 4688...
        # 4688 is reclaimed; instead check the deletion is visible in the
        # earliest retained revision via station 2 % 1024 == 2 window.
        c, _q, _mn, _mx = check.bill(floor_rev, 2, 0, U32_MAX + 1)
        # rid 2 was deleted by correction batch 1; station 2 also hosts other
        # rids r with r % 1024 == 2 (2, 1026, ...).  Just assert the exact
        # reference value for that station/revision.
        state = {}
        for batch in insert_batches:
            for rid, st, ts, q in batch:
                state[rid] = (st, ts, q)
        for batch in correction_batches[:1]:
            for ch in batch:
                if len(ch) == 1 or ch[1] is None:
                    state.pop(ch[0], None)
                else:
                    state[ch[0]] = (ch[1], ch[2], ch[3])
        want_st2 = sum(1 for rec in state.values()
                       if rec[0] == 2 and 0 <= rec[1] < U32_MAX + 1)
        self.assertEqual(c, want_st2)
        check.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
