"""Crash / abort recovery tests: torn WAL tails and SIGKILL of a writer."""

import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from torque_ledger import open_store  # noqa: E402
from torque_ledger.codec import encode_frame, encode_snapshot, read_wal  # noqa: E402

CHILD = ROOT / "scripts" / "crash_child.py"
U32_MAX = (1 << 32) - 1


def make_dir():
    return tempfile.mkdtemp(prefix="tl_crash_")


class TestTornTail(unittest.TestCase):
    def test_partial_frame_ignored_and_truncated(self):
        d = make_dir()
        s = open_store(d)
        for i in range(3):
            s.apply([(i * 10 + j, (i * 10 + j) % 1024, 1000 + i, j - 5)
                     for j in range(10)])
        s.close()

        wal = os.path.join(d, "wal.log")
        intact_size = os.path.getsize(wal)

        # Simulate a process aborted mid-append: a prefix of a valid frame.
        partial = encode_frame(4, [(100_000, 0, 1, 1)])[:23]
        with open(wal, "ab") as fh:
            fh.write(partial)
        self.assertGreater(os.path.getsize(wal), intact_size)

        s2 = open_store(d)
        self.assertEqual(s2.current(), 3)
        # All acknowledged data is present and correct.
        c, total, mn, mx = s2.bill(3, 0, 0, U32_MAX + 1)
        # rids 0..29; station = rid % 1024 == 0 only for rid 0 -> torque -5.
        self.assertEqual((c, total, mn, mx), (1, -5, -5, -5))
        # Torn tail was truncated away.
        self.assertEqual(os.path.getsize(wal), intact_size)

        # New writes work after recovery and survive another reopen.
        self.assertEqual(s2.apply([(999, 1, 5, 9)]), 4)
        s2.close()
        s3 = open_store(d)
        self.assertEqual(s3.current(), 4)
        self.assertEqual(s3.bill(4, 1, 5, 6), (1, 9, 9, 9))
        self.assertEqual(s3.bill(4, 0, 0, U32_MAX + 1), (1, -5, -5, -5))
        s3.close()

    def test_torn_tail_after_compact(self):
        d = make_dir()
        s = open_store(d)
        for i in range(12):
            s.apply([(i * 64 + j, (i * 64 + j) % 1024, 1000 + i, j)
                     for j in range(64)])
        s.compact()
        s.close()

        wal = os.path.join(d, "wal.log")
        intact = os.path.getsize(wal)
        with open(wal, "ab") as fh:
            fh.write(encode_frame(99, [(1, 0, 1, 1)])[:10])

        s2 = open_store(d)
        # Compact retained floor = 12 - 7 = 5; current stays 12.
        self.assertEqual(s2.current(), 12)
        self.assertEqual(os.path.getsize(wal), intact)
        s2.close()

    def test_crash_between_snapshot_and_wal_rename(self):
        """Compact writes the new snapshot first, then the compact WAL.

        If the process dies in between, the directory holds a snapshot at
        floor=8 plus the OLD full WAL.  Recovery must filter old frames by
        snapshot revision and reconstruct the true current revision 15.
        """
        d = make_dir()
        s = open_store(d)
        for i in range(15):
            s.apply([(i * 10 + j, (i * 10 + j) % 1024,
                      1000 + i * 100 + j, (i * 7 + j) % 101 - 50)
                     for j in range(10)])
        s.close()

        frames, _valid = read_wal(os.path.join(d, "wal.log"))
        self.assertEqual([rev for rev, _ in frames], list(range(1, 16)))

        floor = 15 - 7  # 8
        state_at_floor = {}
        for rev, changes in frames:
            if rev > floor:
                break
            for rid, st, ts, q in changes:
                if st is None:
                    state_at_floor.pop(rid, None)
                else:
                    state_at_floor[rid] = (st, ts, q)

        # Step 1 of compact committed (snapshot replaced); step 2 never ran.
        with open(os.path.join(d, "snapshot.bin"), "wb") as fh:
            fh.write(encode_snapshot(floor, state_at_floor))
        # A temp file left by an interrupted snapshot write is cleaned up.
        with open(os.path.join(d, "snapshot.bin.tmp"), "wb") as fh:
            fh.write(b"stale partial")

        s2 = open_store(d)
        self.assertEqual(s2.current(), 15)
        self.assertEqual(s2._snap_rev, floor)
        self.assertFalse(os.path.exists(os.path.join(d, "snapshot.bin.tmp")))
        # Revision 8 is served from the new snapshot; revision 15 by replay.
        self.assertEqual(s2.bill(8, 0, 0, U32_MAX + 1), (1, -50, -50, -50))
        self.assertEqual(s2.bill(15, 0, 0, U32_MAX + 1), (1, -50, -50, -50))
        # Revisions older than the snapshot floor are outside the retention.
        with self.assertRaises(KeyError):
            s2.bill(floor - 1, 0, 0, U32_MAX + 1)
        # Writes after recovery append to the (old, full) WAL and survive.
        self.assertEqual(s2.apply([(1000, 1, 1, 1)]), 16)
        s2.close()

        s3 = open_store(d)
        self.assertEqual(s3.current(), 16)
        self.assertEqual(s3.bill(16, 1, 1, 2), (1, 1, 1, 1))
        s3.close()


class TestSubprocessKill(unittest.TestCase):
    def test_sigkill_after_acknowledged_batches(self):
        d = make_dir()
        proc = subprocess.Popen(
            [sys.executable, "-B", str(CHILD), d, "60"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
            cwd=str(ROOT),
        )
        acks = []
        try:
            assert proc.stdout is not None
            for line in proc.stdout:
                line = line.strip()
                if line.startswith("ACK "):
                    rev = int(line.split()[1])
                    acks.append(rev)
                    if rev >= 12:
                        proc.kill()  # SIGKILL: process abort, no cleanup
                        break
            try:
                out, err = proc.communicate(timeout=15)
            except subprocess.TimeoutExpired:
                proc.kill()
                out, err = proc.communicate(timeout=15)
            for line in (out or "").splitlines():
                line = line.strip()
                if line.startswith("ACK "):
                    acks.append(int(line.split()[1]))
            rc = proc.returncode
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.communicate()

        self.assertNotEqual(rc, 0, "child should have been killed")
        self.assertTrue(acks, "expected at least one ACK from child")
        max_ack = max(acks)
        self.assertGreaterEqual(max_ack, 12)

        # Reopen the same directory in this process.
        store = open_store(d)
        recovered = store.current()
        # Every printed/acknowledged revision must be found; the child may have
        # committed at most a couple more batches before the kill landed.
        self.assertGreaterEqual(recovered, max_ack)
        self.assertLessEqual(recovered, max_ack + 4)

        # The recovered state must be a complete, contiguous prefix: batch i
        # holds rids [(i-1)*10, i*10).  Verify global aggregates for the
        # recovered revision against the deterministic formula.
        total_count = 0
        global_sum = 0
        gmin = None
        gmax = None
        for st in range(1024):
            c, q, mn, mx = store.bill(recovered, st, 0, U32_MAX + 1)
            total_count += c
            global_sum += q
            if mn is not None:
                gmin = mn if gmin is None else min(gmin, mn)
                gmax = mx if gmax is None else max(gmax, mx)

        n_records = recovered * 10
        self.assertEqual(total_count, n_records)
        expected_sum = sum((r * 13) % 101 - 50 for r in range(n_records))
        self.assertEqual(global_sum, expected_sum)
        expected_min = min((r * 13) % 101 - 50 for r in range(n_records))
        expected_max = max((r * 13) % 101 - 50 for r in range(n_records))
        self.assertEqual((gmin, gmax), (expected_min, expected_max))

        # Spot-check early / middle / final revisions through MVCC against
        # the cumulative prefix of all insert batches.
        for rev in {1, max(1, recovered // 2), recovered}:
            if rev > recovered:
                continue
            for st in {0, 1, 7, 512}:
                got = store.bill(rev, st, 0, U32_MAX + 1)
                want_c = want_q = 0
                wmn = wmx = None
                for r in range(rev * 10):  # batches 1..rev are all inserts
                    if r % 1024 == st:
                        q = (r * 13) % 101 - 50
                        want_c += 1
                        want_q += q
                        wmn = q if wmn is None else min(wmn, q)
                        wmx = q if wmx is None else max(wmx, q)
                want = (want_c, want_q, wmn if want_c else None,
                        wmx if want_c else None)
                self.assertEqual(got, want, msg=f"rev={rev} station={st}")
        store.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
