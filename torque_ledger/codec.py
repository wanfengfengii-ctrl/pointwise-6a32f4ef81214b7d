"""Binary on-disk codec for torque_ledger.

The on-disk layout is intentionally small and dependency free:

* ``wal.log``   -- append-only sequence of batch frames.  Every frame is one
                  committed revision (one ``apply`` call, at most 64 changes).
                  A frame carries a length prefix and a CRC32 so a torn tail
                  left by a process killed mid-write is detected and ignored.
* ``snapshot.bin`` -- compact materialisation of the full record state at one
                  revision, written by ``compact()``.

All integers are little-endian.  Record domains are enforced by the store
layer; the codec only packs/unpacks.
"""

from __future__ import annotations

import struct
import zlib
from typing import Dict, List, Tuple

WAL_MAGIC = b"TQLG"
SNAP_MAGIC = b"TQSN"

# magic(4) + body_len u32
_WAL_HEADER = struct.Struct("<4sI")
# rev u64 + payload_len u32
_WAL_BODY_HEAD = struct.Struct("<QI")
# One change entry: rid u32, flags u8, station u16, time u32, torque i32.
_CHANGE = struct.Struct("<IBHIi")
_CHANGE_SIZE = _CHANGE.size  # 15
_PAYLOAD_COUNT = struct.Struct("<H")

# snapshot header: magic(4) + revision u64 + record count u32
_SNAP_HEADER = struct.Struct("<4sQI")
# snapshot record: rid u32 + station u16 + time u32 + torque i32
_SNAP_REC = struct.Struct("<IHIi")
_SNAP_REC_SIZE = _SNAP_REC.size  # 14

FLAG_DELETE = 1


def encode_change(rid: int, station, ts, torque) -> bytes:
    """Encode one normalised change.

    A deletion is ``(rid, None, None, None)``; it is stored with the delete
    flag and zero fields.
    """
    if station is None:
        return _CHANGE.pack(rid, FLAG_DELETE, 0, 0, 0)
    flags = 0
    return _CHANGE.pack(rid, flags, station, ts, torque)


def decode_change(buf: bytes, offset: int) -> Tuple[int, int, int, int]:
    rid, flags, station, ts, torque = _CHANGE.unpack_from(buf, offset)
    if flags & FLAG_DELETE:
        return rid, None, None, None
    return rid, station, ts, torque


def encode_payload(changes) -> bytes:
    out = bytearray(_PAYLOAD_COUNT.pack(len(changes)))
    for rid, station, ts, torque in changes:
        out += encode_change(rid, station, ts, torque)
    return bytes(out)


def decode_payload(payload: bytes) -> Tuple[Tuple[int, int, int, int], ...]:
    (count,) = _PAYLOAD_COUNT.unpack_from(payload, 0)
    expected = _PAYLOAD_COUNT.size + count * _CHANGE_SIZE
    if len(payload) != expected:
        raise ValueError("wal payload length mismatch")
    changes = []
    body = payload[_PAYLOAD_COUNT.size:]
    for rid, flags, station, ts, torque in _CHANGE.iter_unpack(body):
        if flags & FLAG_DELETE:
            changes.append((rid, None, None, None))
        else:
            changes.append((rid, station, ts, torque))
    return tuple(changes)


def encode_frame(revision: int, changes) -> bytes:
    payload = encode_payload(changes)
    body = _WAL_BODY_HEAD.pack(revision, len(payload)) + payload
    head = _WAL_HEADER.pack(WAL_MAGIC, len(body))
    prefix = head + body
    crc = zlib.crc32(prefix) & 0xFFFFFFFF
    return prefix + struct.pack("<I", crc)


def read_wal(path: str):
    """Read all complete, intact frames from a WAL file.

    Returns ``(frames, valid_len)`` where ``frames`` is a list of
    ``(revision, changes_tuple)`` and ``valid_len`` is the byte offset just
    past the last intact frame.  Bytes after ``valid_len`` are a torn or
    corrupt tail and may be truncated.
    """
    try:
        with open(path, "rb") as fh:
            data = fh.read()
    except FileNotFoundError:
        return [], 0

    frames: List[Tuple[int, tuple]] = []
    off = 0
    n = len(data)
    while True:
        if n - off < _WAL_HEADER.size:
            break  # truncated header
        magic, body_len = _WAL_HEADER.unpack_from(data, off)
        if magic != WAL_MAGIC:
            break  # not a frame boundary / corrupt
        body_start = off + _WAL_HEADER.size
        crc_off = body_start + body_len
        frame_end = crc_off + 4  # trailing CRC32
        if frame_end > n:
            break  # torn frame body or crc
        (stored_crc,) = struct.unpack_from("<I", data, crc_off)
        actual_crc = zlib.crc32(data[off:crc_off]) & 0xFFFFFFFF
        if stored_crc != actual_crc:
            break  # corrupt frame (e.g. partial write that looked complete)
        revision, payload_len = _WAL_BODY_HEAD.unpack_from(data, body_start)
        payload_off = body_start + _WAL_BODY_HEAD.size
        payload_end = payload_off + payload_len
        if payload_end > crc_off:
            break
        try:
            changes = decode_payload(data[payload_off:payload_end])
        except ValueError:
            break
        frames.append((revision, changes))
        off = frame_end
    return frames, off


def encode_snapshot(revision: int, records: Dict[int, Tuple[int, int, int]]) -> bytes:
    """Encode a full state snapshot.  ``records`` maps rid -> (station, ts, q)."""
    out = bytearray(_SNAP_HEADER.pack(SNAP_MAGIC, revision, len(records)))
    for rid in sorted(records):
        station, ts, torque = records[rid]
        out += _SNAP_REC.pack(rid, station, ts, torque)
    crc = zlib.crc32(bytes(out)) & 0xFFFFFFFF
    out += struct.pack("<I", crc)
    return bytes(out)


def read_snapshot(path: str) -> Tuple[int, Dict[int, Tuple[int, int, int]]]:
    with open(path, "rb") as fh:
        data = fh.read()
    if len(data) < _SNAP_HEADER.size + 4:
        raise ValueError("snapshot is truncated")
    magic, revision, count = _SNAP_HEADER.unpack_from(data, 0)
    if magic != SNAP_MAGIC:
        raise ValueError("bad snapshot magic")
    rec_end = _SNAP_HEADER.size + count * _SNAP_REC_SIZE
    crc_end = rec_end
    if len(data) < crc_end + 4:
        raise ValueError("snapshot record area truncated")
    (stored_crc,) = struct.unpack_from("<I", data, crc_end)
    actual_crc = zlib.crc32(data[:crc_end]) & 0xFFFFFFFF
    if stored_crc != actual_crc:
        raise ValueError("snapshot crc mismatch")
    records: Dict[int, Tuple[int, int, int]] = {}
    rec_bytes = data[_SNAP_HEADER.size:rec_end]
    for rid, station, ts, torque in _SNAP_REC.iter_unpack(rec_bytes):
        records[rid] = (station, ts, torque)
    return revision, records
