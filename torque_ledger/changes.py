"""Parsing and validation of ``apply(changes)`` inputs.

The public contract names only ``apply(changes)``; callers in the wild may
spell a change several natural ways.  This module accepts all of them and
normalises every change to::

    (rid, station, time_ms, torque)          # upsert / register / overwrite
    (rid, None, None, None)                  # delete

Accepted spellings include:

* 4-tuple/list ``(rid, station, time, torque)`` (``torque=None`` -> delete)
* 1-tuple ``(rid,)`` -> delete; 2-tuple ``(rid, "delete"/None/False)``
* tagged sequence ``("put", rid, station, time, torque)`` /
  ``("delete", rid)`` (tags: put/upsert/set/add/register/update and
  delete/remove/del)
* mapping with any common key aliases (``record_id``/``id``/``rid`` ...,
  ``station``/``station_id``/``st`` ..., ``time``/``ts``/``timestamp`` ...,
  ``torque``/``value``/``tq`` ...); deletion via ``op="delete"``,
  ``deleted=True``, ``remove=True``, ``torque=None`` or an id-only mapping
* objects/namedtuples/dataclasses exposing the same attribute names
* a :class:`Change` built with :meth:`Change.put` / :meth:`Change.delete`

A single change passed on its own (instead of a batch iterable) is also
accepted.
"""

from __future__ import annotations

import numbers
from collections.abc import Mapping, Sequence as SequenceLike
from dataclasses import dataclass
from typing import Any, List, Optional, Tuple

U32_MAX = (1 << 32) - 1
I32_MIN = -(1 << 31)
I32_MAX = (1 << 31) - 1
STATION_MAX = 1023
MAX_BATCH = 64

_PUT_WORDS = {"put", "upsert", "set", "add", "register", "update", "write", "save"}
_DELETE_WORDS = {"delete", "del", "remove", "rm", "tombstone", "erase", "drop"}

_RID_KEYS = (
    "record_id", "recordid", "record_no", "recordno", "record", "rid",
    "rec_id", "recid", "id", "no", "seq", "sequence", "记录号", "编号",
    "记录编号",
)
_STATION_KEYS = (
    "station", "station_id", "stationid", "station_no", "stationno",
    "station_num", "stationnum", "st", "machine", "machine_id", "台号",
)
_TIME_KEYS = (
    "time", "ts", "timestamp", "time_ms", "timems", "time_millis",
    "millis", "ms", "occurred_at", "occur_time", "datetime_ms", "时间",
)
_TORQUE_KEYS = (
    "torque", "torque_nm", "torquenm", "torque_value", "torquevalue",
    "value", "val", "tq", "torque_mpa", "扭矩",
)
_OP_KEYS = ("op", "action", "operation", "type", "kind", "cmd", "command")
_DELETE_FLAG_KEYS = ("delete", "deleted", "is_deleted", "isdelete", "remove",
                     "removed", "tombstone", "is_tombstone")


class Change:
    """Canonical change object (also understood by :meth:`TorqueLedger.apply`)."""

    __slots__ = ("rid", "station", "ts", "torque", "deleted")

    def __init__(self, rid: int, station: Optional[int], ts: Optional[int],
                 torque: Optional[int], deleted: bool):
        self.rid = rid
        self.station = station
        self.ts = ts
        self.torque = torque
        self.deleted = deleted

    @classmethod
    def put(cls, rid: int, station: int, ts: int, torque: int) -> "Change":
        return cls(rid, station, ts, torque, False)

    @classmethod
    def delete(cls, rid: int) -> "Change":
        return cls(rid, None, None, None, True)

    def as_tuple(self) -> Tuple[int, Optional[int], Optional[int], Optional[int]]:
        if self.deleted:
            return (self.rid, None, None, None)
        return (self.rid, self.station, self.ts, self.torque)  # type: ignore[return-value]

    def __repr__(self) -> str:
        if self.deleted:
            return f"Change.delete({self.rid!r})"
        return (f"Change.put({self.rid!r}, {self.station!r}, "
                f"{self.ts!r}, {self.torque!r})")


@dataclass
class _Parsed:
    rid: int
    station: Optional[int]
    ts: Optional[int]
    torque: Optional[int]


def _integral(value: Any, name: str) -> int:
    # bool is a subclass of int but is not a valid numeric field here.
    if isinstance(value, bool) or not isinstance(value, numbers.Integral):
        raise ValueError(f"{name} must be an integer, got {type(value).__name__}")
    return int(value)


def _check_rid(value: Any) -> int:
    rid = _integral(value, "record id")
    if not 0 <= rid <= U32_MAX:
        raise ValueError(f"record id {rid} out of u32 range [0, {U32_MAX}]")
    return rid


def _check_station(value: Any) -> int:
    station = _integral(value, "station")
    if not 0 <= station <= STATION_MAX:
        raise ValueError(f"station {station} out of range [0, {STATION_MAX}]")
    return station


def _check_time(value: Any) -> int:
    ts = _integral(value, "time")
    if not 0 <= ts <= U32_MAX:
        raise ValueError(f"time {ts} out of u32 range [0, {U32_MAX}]")
    return ts


def _check_torque(value: Any) -> int:
    torque = _integral(value, "torque")
    if not I32_MIN <= torque <= I32_MAX:
        raise ValueError(f"torque {torque} out of i32 range "
                        f"[{I32_MIN}, {I32_MAX}]")
    return torque


def _norm_put(rid: Any, station: Any, ts: Any, torque: Any
              ) -> Tuple[int, int, int, int]:
    return (_check_rid(rid), _check_station(station),
            _check_time(ts), _check_torque(torque))


def _norm_delete(rid: Any) -> Tuple[int, None, None, None]:
    return (_check_rid(rid), None, None, None)


def _lower_keys(mapping: Mapping) -> dict:
    out = {}
    for k, v in mapping.items():
        if isinstance(k, str):
            out[k.strip().lower().replace("-", "").replace("_", "")] = v
        else:
            out[k] = v
    return out


def _pick(lowered: dict, keys) -> Any:
    for key in keys:
        norm = key.lower().replace("-", "").replace("_", "")
        if norm in lowered:
            return lowered[norm]
    return _MISSING


class _Missing:
    def __repr__(self):
        return "<missing>"


_MISSING = _Missing()


def _mapping_is_delete(lowered: dict) -> bool:
    op = _pick(lowered, _OP_KEYS)
    if isinstance(op, str) and op.strip().lower() in _DELETE_WORDS:
        return True
    for key in _DELETE_FLAG_KEYS:
        norm = key.lower().replace("_", "")
        val = lowered.get(norm, _MISSING)
        if val is not _MISSING and val is True:
            return True
    return False


def _parse_mapping(item: Mapping) -> Tuple[int, Optional[int], Optional[int], Optional[int]]:
    lowered = _lower_keys(item)
    rid = _pick(lowered, _RID_KEYS)
    if rid is _MISSING:
        raise ValueError("change mapping is missing record id")
    if _mapping_is_delete(lowered):
        return _norm_delete(rid)
    station = _pick(lowered, _STATION_KEYS)
    ts = _pick(lowered, _TIME_KEYS)
    torque = _pick(lowered, _TORQUE_KEYS)
    if torque is not _MISSING and torque is None:
        return _norm_delete(rid)
    # An id-only mapping is the natural spelling of "delete this record".
    if station is _MISSING and ts is _MISSING and torque is _MISSING:
        return _norm_delete(rid)
    if station is _MISSING or ts is _MISSING or torque is _MISSING:
        raise ValueError("upsert change requires station, time and torque")
    return _norm_put(rid, station, ts, torque)


def _attr(item: Any, keys) -> Any:
    for key in keys:
        if hasattr(item, key):
            try:
                return getattr(item, key)
            except Exception:
                continue
    return _MISSING


def _parse_object(item: Any) -> Tuple[int, Optional[int], Optional[int], Optional[int]]:
    if isinstance(item, Change):
        return item.as_tuple()
    rid = _attr(item, _RID_KEYS)
    if rid is _MISSING:
        raise ValueError(f"change object {type(item).__name__} has no record id")
    deleted = _attr(item, _DELETE_FLAG_KEYS)
    op = _attr(item, _OP_KEYS)
    is_delete = (deleted is True or
                 (isinstance(op, str) and op.strip().lower() in _DELETE_WORDS))
    if is_delete:
        return _norm_delete(rid)
    station = _attr(item, _STATION_KEYS)
    ts = _attr(item, _TIME_KEYS)
    torque = _attr(item, _TORQUE_KEYS)
    if torque is not _MISSING and torque is None:
        return _norm_delete(rid)
    if station is _MISSING and ts is _MISSING and torque is _MISSING:
        return _norm_delete(rid)
    if station is _MISSING or ts is _MISSING or torque is _MISSING:
        raise ValueError("upsert change requires station, time and torque")
    return _norm_put(rid, station, ts, torque)


def _parse_sequence(seq: SequenceLike) -> Tuple[int, Optional[int], Optional[int], Optional[int]]:
    items = list(seq)
    # Tagged form: ("delete", rid) / ("put", rid, station, time, torque)
    if items and isinstance(items[0], str):
        tag = items[0].strip().lower()
        if tag in _DELETE_WORDS:
            if len(items) != 2:
                raise ValueError("tagged delete change must be (op, rid)")
            return _norm_delete(items[1])
        if tag in _PUT_WORDS:
            if len(items) != 5:
                raise ValueError("tagged put change must be (op, rid, station, time, torque)")
            _, rid, station, ts, torque = items
            return _norm_put(rid, station, ts, torque)
        raise ValueError(f"unknown change operation tag {items[0]!r}")
    if len(items) == 1:
        return _norm_delete(items[0])
    if len(items) == 4:
        rid, station, ts, torque = items
        if torque is None:
            return _norm_delete(rid)
        return _norm_put(rid, station, ts, torque)
    if len(items) == 2:
        rid, second = items
        if second is None or second is False or (
                isinstance(second, str) and second.strip().lower() in _DELETE_WORDS):
            return _norm_delete(rid)
        raise ValueError("2-element change must be (rid, delete-marker)")
    raise ValueError(f"unsupported change shape with {len(items)} elements")


def _looks_like_single_change(value: Any) -> bool:
    """Heuristic: is ``value`` itself one change rather than a batch?"""
    if isinstance(value, (Mapping, Change)):
        return True
    if isinstance(value, (str, bytes)):
        return False
    if isinstance(value, SequenceLike):
        seq = list(value)
        if not seq:
            return False
        # A batch of changes is a sequence whose first element is itself a
        # change (mapping/sequence/Change/object-with-attrs).
        first = seq[0]
        if isinstance(first, (Mapping, Change, SequenceLike)) and not isinstance(
                first, (str, bytes)):
            return False
        # All-scalar sequence in a known single-change shape.
        if len(seq) in (1, 2, 4, 5):
            return True
    return False


def parse_changes(changes: Any) -> List[Tuple[int, Optional[int], Optional[int], Optional[int]]]:
    """Validate and normalise a batch of changes.

    Raises ``ValueError`` for any malformed change or batch over 64 entries.
    Duplicate record ids are checked by the store (it needs the batch in
    hand anyway); this function only parses.
    """
    if changes is None:
        raise ValueError("changes must be a non-empty iterable")
    if _looks_like_single_change(changes):
        raw_items = [changes]
    else:
        try:
            raw_items = list(changes)
        except TypeError as exc:
            raise ValueError("changes must be an iterable of change records") from exc

    parsed: List[Tuple[int, Optional[int], Optional[int], Optional[int]]] = []
    for index, item in enumerate(raw_items):
        try:
            if isinstance(item, Mapping):
                parsed.append(_parse_mapping(item))
            elif isinstance(item, Change):
                parsed.append(item.as_tuple())
            elif isinstance(item, (tuple, list)):
                parsed.append(_parse_sequence(item))
            elif isinstance(item, SequenceLike):
                parsed.append(_parse_sequence(item))
            elif hasattr(item, "__iter__") and not isinstance(item, (str, bytes)):
                # e.g. numpy row / custom sequence without ABC registration.
                parsed.append(_parse_sequence(item))
            else:
                # Generic object with attributes (dataclass, namedtuple is a
                # tuple and handled above).
                parsed.append(_parse_object(item))
        except ValueError:
            raise
        except Exception as exc:  # pragma: no cover - defensive
            raise ValueError(f"malformed change at index {index}: {exc}") from exc

    if len(parsed) > MAX_BATCH:
        raise ValueError(f"batch contains {len(parsed)} changes, max is {MAX_BATCH}")
    return parsed
