"""Compact in-memory per-station indexes.

Each station's records are stored as three aligned ``array`` columns sorted by
``(time, record_id)`` plus an i64 prefix sum of torque.  Range count and sum
are O(log n); min/max scan the matched slice (a station holds roughly
300_000 / 1024 ~= 293 records in the fixed workload, so this is cheap).
"""

from __future__ import annotations

from array import array
from bisect import bisect_left
from typing import Iterable, Optional, Sequence, Tuple

Bill = Tuple[int, int, object, object]  # count, sum, min|None, max|None


class StationArr:
    __slots__ = ("rids", "ts", "torque", "psum", "size")

    def __init__(self, items: Iterable[Tuple[int, int, int]]):
        ordered = sorted(items, key=lambda x: (x[1], x[0]))
        self._build(ordered)

    @classmethod
    def from_group(cls, group: Optional[dict]) -> "StationArr":
        """Build directly from a station group ``{rid: (station, ts, q)}``."""
        self = cls.__new__(cls)
        if group:
            # Sort by (time, rid); rec[1] is the millisecond timestamp.
            ordered = sorted(group.items(), key=lambda kv: (kv[1][1], kv[0]))
            self._build(ordered, group_items=True)
        else:
            self.rids = array("I")
            self.ts = array("I")
            self.torque = array("i")
            self.psum = array("q", [0])
            self.size = 0
        return self

    def _build(self, ordered, group_items: bool = False) -> None:
        if group_items:
            self.rids = array("I", (rid for rid, _rec in ordered))
            self.ts = array("I", (rec[1] for _rid, rec in ordered))
            self.torque = array("i", (rec[2] for _rid, rec in ordered))
            self.size = len(ordered)
        else:
            self.rids = array("I", (rid for rid, _ts, _q in ordered))
            self.ts = array("I", (ts for _rid, ts, _q in ordered))
            self.torque = array("i", (q for _rid, _ts, q in ordered))
            self.size = len(ordered)
        psum = array("q", [0])
        total = 0
        for q in self.torque:
            total += q
            psum.append(total)
        self.psum = psum

    def range_edges(self, start: int, stop: int) -> Tuple[int, int]:
        return bisect_left(self.ts, start), bisect_left(self.ts, stop)

    def bill(self, start: int, stop: int) -> Bill:
        i, j = self.range_edges(start, stop)
        count = j - i
        if count == 0:
            return 0, 0, None, None
        total = self.psum[j] - self.psum[i]
        torq = self.torque
        mn = mx = torq[i]
        for k in range(i + 1, j):
            v = torq[k]
            if v < mn:
                mn = v
            elif v > mx:
                mx = v
        return count, total, mn, mx

    def slice_minmax_excluding(self, i: int, j: int, excluded) -> Tuple[int, int, int, int]:
        """Scan [i, j) skipping rids in ``excluded`` (a set/dict keys).

        Returns (count, sum, min, max); min/max are None when nothing remains.
        """
        rids = self.rids
        torq = self.torque
        count = 0
        total = 0
        mn = None
        mx = None
        for k in range(i, j):
            if rids[k] in excluded:
                continue
            v = torq[k]
            count += 1
            total += v
            if mn is None:
                mn = mx = v
            elif v < mn:
                mn = v
            elif v > mx:
                mx = v
        return count, total, mn, mx  # type: ignore[return-value]


def build_groups(records) -> dict:
    """Group rid -> Rec tuples by station: ``{station: {rid: (ts, q) or rec}}``.

    ``records`` maps rid -> ``(station, ts, torque)``.
    """
    groups: dict = {}
    for rid, rec in records.items():
        station = rec[0]
        group = groups.get(station)
        if group is None:
            group = {}
            groups[station] = group
        group[rid] = rec
    return groups


def station_items(group) -> list:
    """``[(rid, ts, torque), ...]`` from a station group dict."""
    return [(rid, rec[1], rec[2]) for rid, rec in group.items()] if group else []
