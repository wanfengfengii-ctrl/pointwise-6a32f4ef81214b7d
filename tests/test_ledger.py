"""Correctness, validation, MVCC, persistence, compaction and concurrency
tests for torque_ledger.  Runs with ``python3 -B -m unittest discover -s tests``.
"""

import os
import random
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from torque_ledger import Change, open_store  # noqa: E402
from torque_ledger.changes import MAX_BATCH  # noqa: E402

U32_MAX = (1 << 32) - 1
I32_MIN = -(1 << 31)
I32_MAX = (1 << 31) - 1


def make_dir():
    return tempfile.mkdtemp(prefix="tl_test_")


def brute_bill(state, station, start, stop):
    """Independent reference over a plain rid -> (st, ts, q) dict."""
    count = 0
    total = 0
    mn = None
    mx = None
    for st, ts, q in state.values():
        if st == station and start <= ts < stop:
            count += 1
            total += q
            mn = q if mn is None else min(mn, q)
            mx = q if mx is None else max(mx, q)
    return count, total, mn, mx


def apply_ref(state, changes):
    for ch in changes:
        rid = ch[0]
        if ch[1] is None:
            state.pop(rid, None)
        else:
            state[rid] = (ch[1], ch[2], ch[3])


class TestBasics(unittest.TestCase):
    def test_new_store_starts_at_revision_zero(self):
        d = make_dir()
        s = open_store(d)
        self.assertEqual(s.current(), 0)
        self.assertEqual(s.bill(0, 0, 0, U32_MAX + 1), (0, 0, None, None))
        s.close()

    def test_aggregates_and_negative_torque(self):
        d = make_dir()
        s = open_store(d)
        s.apply([
            (0, 7, 100, 10),
            (1, 7, 200, -5),
            (2, 7, 300, 20),
            (3, 8, 100, 100),
        ])
        self.assertEqual(s.bill(1, 7, 0, 10**12), (3, 25, -5, 20))
        self.assertEqual(s.bill(1, 8, 0, 10**12), (1, 100, 100, 100))
        # Left-closed / right-open.
        self.assertEqual(s.bill(1, 7, 100, 300), (2, 5, -5, 10))
        self.assertEqual(s.bill(1, 7, 100, 101), (1, 10, 10, 10))
        self.assertEqual(s.bill(1, 7, 300, 301), (1, 20, 20, 20))
        # Equal endpoints are valid and empty.
        self.assertEqual(s.bill(1, 7, 200, 200), (0, 0, None, None))
        # Window that misses everything.
        self.assertEqual(s.bill(1, 7, 10_000, 20_000), (0, 0, None, None))
        s.close()

    def test_large_sum_is_exact_python_int(self):
        d = make_dir()
        s = open_store(d)
        batch = [(i, 0, i, I32_MAX) for i in range(MAX_BATCH)]
        s.apply(batch)
        count, total, mn, mx = s.bill(1, 0, 0, MAX_BATCH)
        self.assertEqual(count, MAX_BATCH)
        self.assertEqual(total, MAX_BATCH * I32_MAX)
        self.assertEqual((mn, mx), (I32_MAX, I32_MAX))
        s.close()


class TestValidation(unittest.TestCase):
    def setUp(self):
        self.d = make_dir()
        self.s = open_store(self.d)

    def tearDown(self):
        self.s.close()

    def assertUnchanged(self, rev):
        self.assertEqual(self.s.current(), rev)

    def test_batch_max_64(self):
        too_many = [(i, 0, i, 1) for i in range(MAX_BATCH + 1)]
        with self.assertRaises(ValueError):
            self.s.apply(too_many)
        self.assertUnchanged(0)
        # Exactly 64 is fine.
        rev = self.s.apply([(i, 0, i, 1) for i in range(MAX_BATCH)])
        self.assertEqual(rev, 1)

    def test_duplicate_record_ids_rejected_atomically(self):
        with self.assertRaises(ValueError):
            self.s.apply([(1, 0, 1, 1), (1, 1, 2, 2)])
        self.assertUnchanged(0)
        with self.assertRaises(ValueError):
            self.s.apply([{"record_id": 5, "station": 0, "time": 1, "torque": 1},
                          {"id": 5, "station": 1, "time": 2, "torque": 2}])
        self.assertUnchanged(0)
        # Duplicate with a delete in the same batch is still a duplicate.
        with self.assertRaises(ValueError):
            self.s.apply([(7, 0, 1, 1), (7,)])
        self.assertUnchanged(0)
        self.assertEqual(self.s.bill(0, 0, 0, 10**12)[0], 0)

    def test_field_domain_errors(self):
        bad = [
            ([(-1, 0, 1, 1)], "rid negative"),
            ([(U32_MAX + 1, 0, 1, 1)], "rid too big"),
            ([(True, 0, 1, 1)], "rid bool"),
            ([(1.5, 0, 1, 1)], "rid float"),
            ([(0, -1, 1, 1)], "station negative"),
            ([(0, 1024, 1, 1)], "station 1024"),
            ([(0, 1023, 1, 1)], "station max ok"),  # control: valid
            ([(0, 0, -1, 1)], "time negative"),
            ([(0, 0, U32_MAX + 1, 1)], "time too big"),
            ([(0, 0, 1, I32_MIN - 1)], "torque too small"),
            ([(0, 0, 1, I32_MAX + 1)], "torque too big"),
            ([(0, 0, 1, True)], "torque bool"),
        ]
        # The control entry is valid; apply it first.
        self.s.apply([(0, 1023, 1, 1)])
        for changes, label in bad:
            if label == "station max ok":
                continue
            with self.subTest(label=label):
                with self.assertRaises(ValueError):
                    self.s.apply(changes)
        self.assertEqual(self.s.current(), 1)

    def test_delete_missing_record(self):
        with self.assertRaises(ValueError):
            self.s.apply([(42,)])
        with self.assertRaises(ValueError):
            self.s.apply([Change.delete(43)])
        self.assertUnchanged(0)

    def test_reversed_interval(self):
        self.s.apply([(0, 0, 100, 1)])
        with self.assertRaises(ValueError):
            self.s.bill(1, 0, 200, 100)
        with self.assertRaises(ValueError):
            self.s.bill(1, 0, 5, 4)
        # Equal endpoints are valid.
        self.assertEqual(self.s.bill(1, 0, 100, 100), (0, 0, None, None))

    def test_bill_bad_station(self):
        with self.assertRaises(ValueError):
            self.s.bill(0, 1024, 0, 10)
        with self.assertRaises(ValueError):
            self.s.bill(0, -1, 0, 10)

    def test_unknown_revision_keyerror(self):
        self.s.apply([(0, 0, 1, 1)])
        with self.assertRaises(KeyError):
            self.s.bill(2, 0, 0, 10**12)
        with self.assertRaises(KeyError):
            self.s.bill(-1, 0, 0, 10**12)
        with self.assertRaises(KeyError):
            self.s.bill(999, 0, 0, 10**12)

    def test_failed_batch_writes_nothing_to_wal(self):
        wal = os.path.join(self.d, "wal.log")
        before = os.path.getsize(wal) if os.path.exists(wal) else 0
        with self.assertRaises(ValueError):
            self.s.apply([(1, 0, 1, 1), (1, 0, 2, 2)])
        self.assertEqual(os.path.getsize(wal), before)


class TestRevisionMVCC(unittest.TestCase):
    def test_move_retime_delete_reflects_revision(self):
        d = make_dir()
        s = open_store(d)
        # Revision 1: record 0 lives on station 10 at t=1000, torque 10.
        s.apply([(0, 10, 1000, 10)])
        # Revision 2: same record moves to station 20, time 2000, torque -5.
        s.apply([(0, 20, 2000, -5)])
        # Revision 3: deleted.
        s.apply([(0,)])

        whole = (0, U32_MAX + 1)
        # Revision 1 views.
        self.assertEqual(s.bill(1, 10, *whole), (1, 10, 10, 10))
        self.assertEqual(s.bill(1, 20, *whole), (0, 0, None, None))
        # Revision 2 views.
        self.assertEqual(s.bill(2, 10, *whole), (0, 0, None, None))
        self.assertEqual(s.bill(2, 20, *whole), (1, -5, -5, -5))
        self.assertEqual(s.bill(2, 20, 2000, 2001), (1, -5, -5, -5))
        self.assertEqual(s.bill(2, 20, 1000, 2000), (0, 0, None, None))
        # Revision 3 views: gone everywhere; old revisions still answer.
        self.assertEqual(s.bill(3, 10, *whole), (0, 0, None, None))
        self.assertEqual(s.bill(3, 20, *whole), (0, 0, None, None))
        self.assertEqual(s.bill(1, 10, 1000, 1001), (1, 10, 10, 10))
        self.assertEqual(s.bill(2, 20, 2000, 2001), (1, -5, -5, -5))
        s.close()

    def test_cross_station_batch_is_one_atomic_revision(self):
        d = make_dir()
        s = open_store(d)
        s.apply([
            (0, 1, 100, 1),
            (1, 2, 100, 2),
            (2, 3, 100, 3),
        ])
        rev_before = s.current()
        # One batch simultaneously moves/corrects/deletes across stations.
        batch = [
            (0, 4, 200, 10),    # move station 1 -> 4
            (1, 2, 250, 20),    # retime same station
            (2,),               # delete from station 3
            (3, 5, 300, 30),    # new record on station 5
        ]
        rev = s.apply(batch)
        self.assertEqual(rev, rev_before + 1)
        self.assertEqual(s.current(), 2)
        # The new revision sees the whole batch atomically.
        self.assertEqual(s.bill(2, 1, 0, 10**12), (0, 0, None, None))
        self.assertEqual(s.bill(2, 4, 0, 10**12), (1, 10, 10, 10))
        self.assertEqual(s.bill(2, 2, 0, 10**12), (1, 20, 20, 20))
        self.assertEqual(s.bill(2, 3, 0, 10**12), (0, 0, None, None))
        self.assertEqual(s.bill(2, 5, 0, 10**12), (1, 30, 30, 30))
        # The previous revision still shows the pre-batch world.
        self.assertEqual(s.bill(1, 1, 0, 10**12), (1, 1, 1, 1))
        self.assertEqual(s.bill(1, 2, 0, 10**12), (1, 2, 2, 2))
        self.assertEqual(s.bill(1, 3, 0, 10**12), (1, 3, 3, 3))
        self.assertEqual(s.bill(1, 5, 0, 10**12), (0, 0, None, None))
        s.close()

    def test_empty_batch_still_advances_revision(self):
        d = make_dir()
        s = open_store(d)
        self.assertEqual(s.apply([]), 1)
        self.assertEqual(s.current(), 1)
        self.assertEqual(s.bill(1, 0, 0, 10), (0, 0, None, None))
        s.close()


class TestInputFormats(unittest.TestCase):
    def test_each_spelling_in_separate_batches(self):
        d = make_dir()
        s = open_store(d)
        s.apply([(0, 1, 100, 10)])
        s.apply([[1, 2, 200, -3]])
        s.apply([{"record_id": 2, "station": 3, "time": 300, "torque": 4}])
        s.apply([{"id": 3, "station_id": 4, "ts": 400, "value": -5}])
        s.apply([{"recordId": 4, "stationNo": 5, "timeMillis": 500, "torqueNm": 6}])
        s.apply([Change.put(5, 6, 600, 7)])
        s.apply([("put", 6, 7, 700, 8)])
        # Deletions using alternate spellings.
        s.apply([Change.delete(0)])
        s.apply([(1,)])
        s.apply([{"record_id": 2}])
        s.apply([("delete", 3)])
        s.apply([{"id": 4, "op": "remove"}])
        s.apply([{"record_id": 5, "deleted": True}])
        s.apply([(6, "delete")])
        self.assertEqual(s.current(), 14)
        # Everything deleted -> current bills empty.
        for st in range(8):
            self.assertEqual(s.bill(14, st, 0, U32_MAX + 1)[0], 0)
        # Old revisions remain readable.
        self.assertEqual(s.bill(1, 1, 0, U32_MAX + 1), (1, 10, 10, 10))
        self.assertEqual(s.bill(2, 2, 0, U32_MAX + 1), (1, -3, -3, -3))
        s.close()

    def test_single_change_passed_directly(self):
        d = make_dir()
        s = open_store(d)
        s.apply((0, 1, 100, 10))
        self.assertEqual(s.current(), 1)
        self.assertEqual(s.bill(1, 1, 0, 10**12), (1, 10, 10, 10))
        s.apply({"record_id": 1, "station": 2, "time": 200, "torque": 5})
        self.assertEqual(s.bill(2, 2, 0, 10**12), (1, 5, 5, 5))
        s.close()

    def test_generator_batch(self):
        d = make_dir()
        s = open_store(d)

        def gen():
            for i in range(3):
                yield (i, i, 100 + i, i + 1)

        s.apply(gen())
        self.assertEqual(s.current(), 1)
        self.assertEqual(s.bill(1, 0, 0, 10**12), (1, 1, 1, 1))
        s.close()


class TestPersistenceAndCompact(unittest.TestCase):
    def test_close_reopen_preserves_everything(self):
        d = make_dir()
        s = open_store(d)
        s.apply([(0, 1, 100, 10), (1, 1, 200, -5)])
        s.apply([(0, 2, 300, 42), (2, 3, 400, 7)])
        s.close()

        s2 = open_store(d)
        self.assertEqual(s2.current(), 2)
        self.assertEqual(s2.bill(1, 1, 0, 10**12), (2, 5, -5, 10))
        self.assertEqual(s2.bill(2, 2, 0, 10**12), (1, 42, 42, 42))
        self.assertEqual(s2.bill(2, 3, 0, 10**12), (1, 7, 7, 7))
        # Historical revision survives too (no compaction).
        self.assertEqual(s2.bill(1, 2, 0, 10**12), (0, 0, None, None))
        s2.close()

    def test_compact_retains_latest_eight_and_numbers_unchanged(self):
        d = make_dir()
        s = open_store(d)
        ref = {}
        batches = []
        for rev in range(1, 21):  # 20 revisions, 3 fresh upserts each
            changes = []
            for j in range(3):
                rid = (rev - 1) * 3 + j
                st = rid % 1024
                ts = 1000 * rev + j
                q = (rid % 50) - 25
                changes.append((rid, st, ts, q))
            # On revisions 8/12/16/20 also delete 3 records from 6 revisions
            # back (those rids belong to a non-delete batch and still exist;
            # each delete wave targets distinct rids).
            if rev in (8, 12, 16, 20):
                for j in range(3):
                    old_rid = (rev - 7) * 3 + j  # rids of batch rev-6
                    changes.append((old_rid, None, None, None))
            batches.append(changes)
            apply_ref(ref, changes)
            s.apply(changes)
        self.assertEqual(s.current(), 20)

        floor = s.compact()
        self.assertEqual(floor, 13)  # 20 - 7
        self.assertEqual(s.current(), 20)  # revision numbers unchanged

        # Revisions 13..20 answer correctly against the independent model.
        state = {}
        for rev, changes in enumerate(batches, start=1):
            apply_ref(state, changes)
            if rev >= 13:
                for st in range(0, 12):
                    got = s.bill(rev, st, 0, U32_MAX + 1)
                    want = brute_bill(state, st, 0, U32_MAX + 1)
                    self.assertEqual(got, want, msg=f"rev {rev} st {st}")
        # Older revisions may now be unknown.
        with self.assertRaises(KeyError):
            s.bill(12, 0, 0, 10**12)
        with self.assertRaises(KeyError):
            s.bill(0, 0, 0, 10**12)
        s.close()

        # Reopen: same retention window and contents.
        s2 = open_store(d)
        self.assertEqual(s2.current(), 20)
        state = {}
        for rev, changes in enumerate(batches, start=1):
            apply_ref(state, changes)
            if rev >= 13:
                for st in range(0, 12):
                    got = s2.bill(rev, st, 0, U32_MAX + 1)
                    want = brute_bill(state, st, 0, U32_MAX + 1)
                    self.assertEqual(got, want, msg=f"reopen rev {rev} st {st}")
        with self.assertRaises(KeyError):
            s2.bill(12, 0, 0, 10**12)
        s2.close()

    def test_compact_then_apply_then_compact_again(self):
        d = make_dir()
        s = open_store(d)
        for i in range(12):
            s.apply([(i, i % 1024, 1000 + i, i)])
        s.compact()  # floor 5
        self.assertEqual(s.current(), 12)
        s.apply([(100, 0, 9000, 99)])  # rev 13
        floor2 = s.compact()
        self.assertEqual(floor2, 6)  # 13 - 7
        self.assertEqual(s.current(), 13)
        # Rev 6..13 queryable; rev 5 gone.
        s.bill(6, 0, 0, 10**12)
        s.bill(13, 0, 0, 10**12)
        with self.assertRaises(KeyError):
            s.bill(5, 0, 0, 10**12)
        s.close()
        s2 = open_store(d)
        self.assertEqual(s2.current(), 13)
        self.assertEqual(s2.bill(13, 0, 9000, 9001), (1, 99, 99, 99))
        with self.assertRaises(KeyError):
            s2.bill(5, 0, 0, 10**12)
        s2.close()

    def test_compact_empty_store(self):
        d = make_dir()
        s = open_store(d)
        self.assertEqual(s.compact(), 0)
        s.close()
        s2 = open_store(d)
        self.assertEqual(s2.current(), 0)
        self.assertEqual(s2.bill(0, 0, 0, 10), (0, 0, None, None))
        s2.close()

    def test_directory_contains_only_lean_files_after_compact(self):
        d = make_dir()
        s = open_store(d)
        for b in range(60):
            s.apply([(b * 64 + j, (b * 64 + j) % 1024, j, j) for j in range(64)])
        s.compact()
        s.close()
        total = sum(
            os.path.getsize(os.path.join(d, f))
            for f in os.listdir(d) if os.path.isfile(os.path.join(d, f))
        )
        # 3840 records snapshot is well under 1 MiB.
        self.assertLess(total, 1 << 20)
        self.assertEqual(sorted(os.listdir(d)), ["snapshot.bin", "wal.log"])


class TestConcurrency(unittest.TestCase):
    def test_apply_query_compact_overlap(self):
        d = make_dir()
        s = open_store(d)
        errors = []
        N_THREADS = 6
        BATCHES = 10
        BATCH = 64
        PER_THREAD = BATCHES * BATCH  # 640

        def writer(t):
            try:
                base = t * PER_THREAD
                for b in range(BATCHES):
                    changes = []
                    for j in range(BATCH):
                        rid = base + b * BATCH + j
                        changes.append((rid, rid % 1024, 1000 + (rid % 5000),
                                        (rid % 201) - 100))
                    s.apply(changes)
            except Exception as exc:  # pragma: no cover
                errors.append(("writer", t, repr(exc)))

        stop = threading.Event()

        def reader():
            try:
                while not stop.is_set():
                    rev = s.current()
                    st = threading.get_ident() % 1024
                    # A revision sampled via current() can be reclaimed by a
                    # concurrent compact before the bill call; KeyError is the
                    # contracted response for revisions outside the window.
                    try:
                        s.bill(rev, st, 0, U32_MAX + 1)
                        s.bill(max(0, rev - 3), st, 0, U32_MAX + 1)
                    except KeyError:
                        pass
            except Exception as exc:  # pragma: no cover
                errors.append(("reader", repr(exc)))

        def compactor():
            try:
                for _ in range(6):
                    s.compact()
                    threading.Event().wait(0.005)
            except Exception as exc:  # pragma: no cover
                errors.append(("compactor", repr(exc)))

        threads = [threading.Thread(target=writer, args=(t,)) for t in range(N_THREADS)]
        readers = [threading.Thread(target=reader) for _ in range(4)]
        comp = threading.Thread(target=compactor)
        for t in threads + readers + [comp]:
            t.start()
        for t in threads:
            t.join()
        comp.join()
        stop.set()
        for r in readers:
            r.join(timeout=5)

        self.assertEqual(errors, [])
        s.compact()
        s.close()

        # Verify the full final dataset after reopen against the formula.
        s2 = open_store(d)
        self.assertEqual(s2.current(), N_THREADS * BATCHES)  # one rev per batch
        total_count = 0
        global_sum = 0
        gmin = None
        gmax = None
        for st in range(1024):
            c, q, mn, mx = s2.bill(s2.current(), st, 0, U32_MAX + 1)
            total_count += c
            global_sum += q
            if mn is not None:
                gmin = mn if gmin is None else min(gmin, mn)
                gmax = mx if gmax is None else max(gmax, mx)
        self.assertEqual(total_count, N_THREADS * PER_THREAD)
        expected_sum = sum((rid % 201) - 100
                           for t in range(N_THREADS)
                           for rid in range(t * PER_THREAD, (t + 1) * PER_THREAD))
        self.assertEqual(global_sum, expected_sum)
        self.assertEqual(gmin, -100)
        self.assertEqual(gmax, 100)
        s2.close()


class TestLongWalReopen(unittest.TestCase):
    """Reopen WITHOUT compact after hundreds of revisions (long WAL).

    Guards the O(records) recovery path and the recent-8 in-memory base used
    for historical bills when the WAL has not been compacted.
    """

    BATCHES = 400
    BATCH = 64

    def test_reopen_and_recent_revision_bills(self):
        d = make_dir()
        s = open_store(d)
        for b in range(self.BATCHES):
            changes = []
            for j in range(self.BATCH):
                rid = b * self.BATCH + j
                changes.append((rid, rid % 1024, 1000 + rid, (rid % 201) - 100))
            s.apply(changes)
        self.assertEqual(s.current(), self.BATCHES)
        s.close()

        t0 = time.monotonic()
        s2 = open_store(d)
        open_ms = (time.monotonic() - t0) * 1000
        self.assertEqual(s2.current(), self.BATCHES)

        rng = random.Random(7)
        queries = []
        for _ in range(200):
            # Mostly the latest 8 revisions (the perf-critical window), plus
            # a few current and older revisions.
            if rng.random() < 0.85:
                rev = rng.randrange(self.BATCHES - 7, self.BATCHES + 1)
            else:
                rev = rng.randrange(1, self.BATCHES + 1)
            st = rng.randrange(1024)
            a = rng.randrange(0, 200_000)
            b = a + rng.choice([1, 100, 10_000, 10**9])
            queries.append((rev, st, a, b))

        t1 = time.monotonic()
        for rev, st, a, b in queries:
            got = s2.bill(rev, st, a, b)
            # Independent cumulative-prefix reference: revision rev holds
            # rids [0, rev*64).
            want_c = want_q = 0
            wmn = wmx = None
            for rid in range(rev * self.BATCH):
                if rid % 1024 == st:
                    ts = 1000 + rid
                    q = (rid % 201) - 100
                    if a <= ts < b:
                        want_c += 1
                        want_q += q
                        wmn = q if wmn is None else min(wmn, q)
                        wmx = q if wmx is None else max(wmx, q)
            want = (want_c, want_q, wmn if want_c else None,
                    wmx if want_c else None)
            self.assertEqual(got, want, msg=f"rev={rev} st={st} [{a},{b})")
        elapsed = time.monotonic() - t1
        s2.close()
        print(f"\n[long-wal] open={open_ms:.0f}ms; 200 mixed bills="
              f"{elapsed*1000:.0f}ms (wal {self.BATCHES} frames, no compact)")
        # Generous regression guard; the headline 1000-query gate is test_scale.
        self.assertLess(elapsed, 2.0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
