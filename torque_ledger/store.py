"""torque_ledger: revisioned torque shift ledger.

A store is a directory containing an append-only WAL of batch frames and,
after ``compact()``, a full-state snapshot.  Every successful ``apply`` is one
atomic, durable revision (revision 0 is the empty new store).

Bills are MVCC reads: ``bill(revision, ...)`` answers against the immutable
state of that revision.  The latest 8 revisions always remain queryable after
compaction; older revisions may raise ``KeyError``.
"""

from __future__ import annotations

import numbers
import os
import threading
from typing import Any, Dict, List, Optional, Tuple

from .changes import MAX_BATCH, parse_changes
from .codec import (
    encode_frame,
    encode_snapshot,
    read_snapshot,
    read_wal,
)
from .index import StationArr, build_groups

KEEP_REVISIONS = 8
_U32_MAX = (1 << 32) - 1
_STATION_MAX = 1023

Rec = Tuple[int, int, int]  # (station, time_ms, torque)
ChangeTuple = Tuple[int, Optional[int], Optional[int], Optional[int]]


class _Frame:
    __slots__ = ("rev", "changes")

    def __init__(self, rev: int, changes: Tuple[ChangeTuple, ...]):
        self.rev = rev
        self.changes = changes

    def __repr__(self) -> str:
        return f"_Frame(rev={self.rev}, n={len(self.changes)})"


class _OverlayView:
    """Bill result for a historical revision via a base index + delta overlay.

    ``overlay`` maps every rid touched between the base revision and the
    target revision to its effective record (or ``None`` for a deletion).
    """

    __slots__ = ("base_arr", "overlay", "station")

    def __init__(self, base_arr: Optional[StationArr],
                 overlay: Dict[int, Optional[Rec]], station: int):
        self.base_arr = base_arr
        self.overlay = overlay
        self.station = station

    def bill(self, start: int, stop: int):
        count = total = 0
        mn: Optional[int] = None
        mx: Optional[int] = None

        if self.base_arr is not None and self.base_arr.size:
            i, j = self.base_arr.range_edges(start, stop)
            c, s, bmn, bmx = self.base_arr.slice_minmax_excluding(
                i, j, self.overlay)
            count += c
            total += s
            if bmn is not None:
                mn, mx = bmn, bmx

        for rec in self.overlay.values():
            if rec is None:
                continue
            station, ts, torque = rec
            if station == self.station and start <= ts < stop:
                count += 1
                total += torque
                if mn is None:
                    mn = mx = torque
                elif torque < mn:
                    mn = torque
                elif torque > mx:
                    mx = torque

        if count == 0:
            return 0, 0, None, None
        return count, total, mn, mx


def _fsync_dir(path: str) -> None:
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


class TorqueLedger:
    """A revisioned torque ledger opened on a directory."""

    def __init__(self, path: os.PathLike | str):
        self._dir = os.fspath(path)
        if not isinstance(self._dir, str):
            self._dir = str(self._dir)
        os.makedirs(self._dir, exist_ok=True)

        self._snap_path = os.path.join(self._dir, "snapshot.bin")
        self._wal_path = os.path.join(self._dir, "wal.log")
        self._snap_tmp = self._snap_path + ".tmp"
        self._wal_tmp = self._wal_path + ".tmp"

        self._mu = threading.RLock()
        self._closed = False

        # Persistent base: state at ``_snap_rev`` (revision 0 / empty when
        # there is no snapshot file).
        self._snap_rev = 0
        self._base: Dict[int, Rec] = {}
        self._base_groups: Dict[int, Dict[int, Rec]] = {}
        self._base_idx: Dict[int, StationArr] = {}

        # Optional in-memory base at a recent revision, used to answer the
        # last-8 revisions quickly when the WAL is very long (no compact yet).
        self._mem_base_rev: Optional[int] = None
        self._mem_base: Dict[int, Rec] = {}
        self._mem_groups: Dict[int, Dict[int, Rec]] = {}
        self._mem_idx: Dict[int, StationArr] = {}

        # Committed frames after the persistent snapshot, in revision order.
        self._log: List[_Frame] = []

        # Current committed state.
        self._rev = 0
        self._records: Dict[int, Rec] = {}
        self._by_station: Dict[int, Dict[int, Rec]] = {}
        self._cur_idx: Dict[int, StationArr] = {}
        self._cur_dirty: set = set()

        self._recover()
        self._wal_f = open(self._wal_path, "ab")

    # ------------------------------------------------------------------ open

    def _recover(self) -> None:
        # Remove stale temp files from a compact interrupted mid-rename.
        for tmp in (self._snap_tmp, self._wal_tmp):
            try:
                os.remove(tmp)
            except FileNotFoundError:
                pass
            except OSError:
                pass

        base: Dict[int, Rec] = {}
        snap_rev = 0
        if os.path.exists(self._snap_path):
            snap_rev, base = read_snapshot(self._snap_path)

        frames, valid_len = read_wal(self._wal_path)
        try:
            wal_size = os.path.getsize(self._wal_path)
        except FileNotFoundError:
            wal_size = 0
        if wal_size > valid_len:
            # Torn / corrupt tail from a process killed mid-append: drop it so
            # the next append starts at a frame boundary.
            with open(self._wal_path, "r+b") as fh:
                fh.truncate(valid_len)

        log: List[_Frame] = []
        expected = snap_rev + 1
        for rev, changes in frames:
            if rev <= snap_rev:
                # Old frames left in a WAL whose snapshot was already replaced
                # (crash between the two atomic renames in compact()).
                continue
            if rev != expected:
                break
            log.append(_Frame(rev, changes))
            expected += 1

        # Base groups are the immutable snapshot grouping.  Current groups
        # start as shallow copies of the per-station dicts and are advanced
        # through the replayed frames incrementally, avoiding a second full
        # 300k-record grouping pass on reopen.
        base_groups = build_groups(base)
        records: Dict[int, Rec] = dict(base)
        current_groups: Dict[int, Dict[int, Rec]] = {
            st: dict(group) for st, group in base_groups.items()
        }
        for frame in log:
            for rid, station, ts, torque in frame.changes:
                old = records.get(rid)
                if station is None:
                    records.pop(rid, None)
                    if old is not None:
                        group = current_groups.get(old[0])
                        if group is not None:
                            group.pop(rid, None)
                else:
                    rec: Rec = (station, ts, torque)
                    if old is not None:
                        group = current_groups.get(old[0])
                        if group is not None:
                            group.pop(rid, None)
                    records[rid] = rec
                    group = current_groups.get(station)
                    if group is None:
                        group = {}
                        current_groups[station] = group
                    group[rid] = rec

        self._snap_rev = snap_rev
        self._base = base
        self._base_groups = base_groups
        self._log = log
        self._records = records
        self._by_station = current_groups
        self._rev = log[-1].rev if log else snap_rev

    # ------------------------------------------------------------- lifecycle

    def close(self) -> None:
        with self._mu:
            if self._closed:
                return
            self._closed = True
            try:
                self._wal_f.flush()
                os.fsync(self._wal_f.fileno())
            except OSError:
                pass
            try:
                self._wal_f.close()
            except OSError:
                pass

    def __enter__(self) -> "TorqueLedger":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def _check_open(self) -> None:
        if self._closed:
            raise RuntimeError("torque_ledger store is closed")

    # -------------------------------------------------------------- apply

    def apply(self, changes: Any) -> int:
        """Apply one atomic batch (at most 64 changes).

        Returns the new current revision.  Any validation failure raises
        ``ValueError`` before the production revision is touched.
        """
        self._check_open()
        parsed = parse_changes(changes)
        if len(parsed) > MAX_BATCH:
            raise ValueError(f"batch has {len(parsed)} changes, max {MAX_BATCH}")

        seen = set()
        for rid, *_ in parsed:
            if rid in seen:
                raise ValueError(f"duplicate record id {rid} in same batch")
            seen.add(rid)

        with self._mu:
            self._check_open()
            # Deletion targets must exist in the committed current state.
            for rid, station, _ts, _q in parsed:
                if station is None and rid not in self._records:
                    raise ValueError(f"cannot delete unknown record id {rid}")

            new_rev = self._rev + 1
            frame = _Frame(new_rev, tuple(parsed))
            payload = encode_frame(new_rev, parsed)

            # Durable commit point: the whole frame is appended, flushed and
            # fsynced before any in-memory state or revision advances.
            self._wal_f.write(payload)
            self._wal_f.flush()
            os.fsync(self._wal_f.fileno())

            self._log.append(frame)

            dirty_stations = set()
            for rid, station, ts, torque in parsed:
                old = self._records.get(rid)
                if station is None:
                    if old is not None:
                        old_group = self._by_station.get(old[0])
                        if old_group is not None:
                            old_group.pop(rid, None)
                        dirty_stations.add(old[0])
                    self._records.pop(rid, None)
                else:
                    rec: Rec = (station, ts, torque)
                    if old is not None:
                        old_group = self._by_station.get(old[0])
                        if old_group is not None:
                            old_group.pop(rid, None)
                        dirty_stations.add(old[0])
                    self._records[rid] = rec
                    group = self._by_station.get(station)
                    if group is None:
                        group = {}
                        self._by_station[station] = group
                    group[rid] = rec
                    dirty_stations.add(station)

            self._cur_dirty.update(dirty_stations)
            self._rev = new_rev
            return new_rev

    def current(self) -> int:
        """Return the latest committed revision (0 for a brand-new store)."""
        with self._mu:
            self._check_open()
            return self._rev

    # --------------------------------------------------------------- bill

    @staticmethod
    def _as_int(value: Any, name: str) -> int:
        if isinstance(value, bool) or not isinstance(value, numbers.Integral):
            raise ValueError(f"{name} must be an integer")
        return int(value)

    @classmethod
    def _validate_bill_args(cls, revision: Any, station: Any,
                            start: Any, stop: Any) -> Tuple[int, int, int, int]:
        # A revision that is not an integer can never name a known revision.
        if isinstance(revision, bool) or not isinstance(revision, numbers.Integral):
            raise KeyError(revision)
        revision = int(revision)
        station = cls._as_int(station, "station")
        if not 0 <= station <= _STATION_MAX:
            raise ValueError(f"station {station} out of range [0, {_STATION_MAX}]")
        start = cls._as_int(start, "start")
        stop = cls._as_int(stop, "stop")
        if start > stop:
            raise ValueError(f"interval reversed: start={start} > stop={stop}")
        return revision, station, start, stop

    def _current_arr_locked(self, station: int) -> StationArr:
        arr = self._cur_idx.get(station)
        if arr is None or station in self._cur_dirty:
            arr = StationArr.from_group(self._by_station.get(station))
            self._cur_idx[station] = arr
            self._cur_dirty.discard(station)
        return arr

    def _base_arr_locked(self, groups: Dict[int, Dict[int, Rec]],
                         cache: Dict[int, StationArr], station: int) -> StationArr:
        arr = cache.get(station)
        if arr is None:
            arr = StationArr.from_group(groups.get(station))
            cache[station] = arr
        return arr

    def _ensure_mem_base_locked(self) -> None:
        """Build an in-memory state at revision ``current-8`` when needed."""
        target = max(self._snap_rev, self._rev - KEEP_REVISIONS)
        if self._mem_base_rev == target:
            return
        state: Dict[int, Rec] = dict(self._base)
        for frame in self._log:
            if frame.rev > target:
                break
            for rid, station, ts, torque in frame.changes:
                if station is None:
                    state.pop(rid, None)
                else:
                    state[rid] = (station, ts, torque)
        self._mem_base_rev = target
        self._mem_base = state
        self._mem_groups = build_groups(state)
        self._mem_idx = {}

    def _historical_view_locked(self, revision: int,
                                 station: int) -> _OverlayView:
        """Build the immutable overlay view for a past revision."""
        # Choose the closest available materialised base at or before the
        # target revision.  Small deltas always go through the persistent
        # snapshot; a very long WAL gets a recent in-memory base so that the
        # retained-last-8 queries stay O(64*8) regardless of history length.
        use_mem = (
            self._mem_base_rev is not None
            and revision >= self._mem_base_rev
        )
        if not use_mem and (revision - self._snap_rev) > KEEP_REVISIONS:
            if revision >= self._rev - (KEEP_REVISIONS - 1):
                self._ensure_mem_base_locked()
                if self._mem_base_rev is not None and revision >= self._mem_base_rev:
                    use_mem = True

        if use_mem:
            base_rev = self._mem_base_rev  # type: ignore[assignment]
            groups = self._mem_groups
            cache = self._mem_idx
        else:
            base_rev = self._snap_rev
            groups = self._base_groups
            cache = self._base_idx

        overlay: Dict[int, Optional[Rec]] = {}
        for frame in self._log:
            if frame.rev <= base_rev:
                continue
            if frame.rev > revision:
                break
            for rid, station2, ts, torque in frame.changes:
                if station2 is None:
                    overlay[rid] = None
                else:
                    overlay[rid] = (station2, ts, torque)

        base_arr = self._base_arr_locked(groups, cache, station)
        return _OverlayView(base_arr, overlay, station)

    def bill(self, revision: int, station: int, start: int, stop: int):
        """Return ``(count, torque_sum, min_torque, max_torque)``.

        Counts records of ``station`` at ``revision`` whose millisecond time
        satisfies ``start <= time < stop``.  An empty result is
        ``(0, 0, None, None)``.  Unknown retained revisions raise ``KeyError``.
        """
        self._check_open()
        revision, station, start, stop = self._validate_bill_args(
            revision, station, start, stop)

        current_arr: Optional[StationArr] = None
        with self._mu:
            if revision < self._snap_rev or revision > self._rev:
                raise KeyError(revision)
            if revision == self._rev:
                # StationArr is immutable once published; aggregate outside
                # the lock so scans never serialise apply commits.
                current_arr = self._current_arr_locked(station)
            else:
                view = self._historical_view_locked(revision, station)
                # Snapshot the immutable pieces; aggregation runs outside lock.
                base_arr = view.base_arr
                overlay = view.overlay
                view_station = view.station

        if current_arr is not None:
            return current_arr.bill(start, stop)
        return _OverlayView(base_arr, overlay, view_station).bill(start, stop)
    # ------------------------------------------------------------- compact

    def compact(self) -> int:
        """Reclaim older history while keeping the latest 8 revisions queryable.

        Writes a full snapshot at revision ``floor = max(0, current-7)`` and
        rewrites the WAL with only the following at-most-7 batches.  Revision
        numbers never change.  Returns the new oldest queryable revision.
        """
        self._check_open()
        with self._mu:
            self._check_open()
            current = self._rev
            floor = max(0, current - (KEEP_REVISIONS - 1))

            if floor == self._snap_rev:
                state_at_floor: Dict[int, Rec] = dict(self._base)
            else:
                state_at_floor = dict(self._base)
                for frame in self._log:
                    if frame.rev > floor:
                        break
                    for rid, station, ts, torque in frame.changes:
                        if station is None:
                            state_at_floor.pop(rid, None)
                        else:
                            state_at_floor[rid] = (station, ts, torque)

            # 1) New snapshot first and atomically.  If the process dies after
            #    this rename but before the WAL rename, recovery filters the
            #    old WAL by snapshot revision and still sees everything.
            snap_bytes = encode_snapshot(floor, state_at_floor)
            with open(self._snap_tmp, "wb") as fh:
                fh.write(snap_bytes)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(self._snap_tmp, self._snap_path)
            _fsync_dir(self._dir)

            # 2) New compact WAL with only revisions floor+1..current.
            kept = [frame for frame in self._log if frame.rev > floor]
            with open(self._wal_tmp, "wb") as fh:
                for frame in kept:
                    fh.write(encode_frame(frame.rev, frame.changes))
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(self._wal_tmp, self._wal_path)
            _fsync_dir(self._dir)

            # 3) Swap the long-lived append handle to the new inode.  Open the
            #    replacement first so a failure here never leaves the store
            #    without a usable WAL handle.
            new_wal_f = open(self._wal_path, "ab")
            try:
                self._wal_f.flush()
            except OSError:
                pass
            try:
                self._wal_f.close()
            except OSError:
                pass
            self._wal_f = new_wal_f

            # 4) Publish the compacted retention window in memory.  Current
            #    state and current indexes are unaffected.
            self._snap_rev = floor
            self._base = state_at_floor
            self._base_groups = build_groups(state_at_floor)
            self._base_idx.clear()
            self._mem_base_rev = None
            self._mem_base = {}
            self._mem_groups = {}
            self._mem_idx = {}
            self._log = kept
            return floor

    # ------------------------------------------------------------- extras

    def path(self) -> str:
        return self._dir

    def __repr__(self) -> str:
        return (f"TorqueLedger(path={self._dir!r}, revision={self._rev}, "
                f"records={len(self._records)}, floor={self._snap_rev})")


def open_store(path: os.PathLike | str) -> TorqueLedger:
    """Open (or create) a torque ledger store at ``path``."""
    return TorqueLedger(path)
