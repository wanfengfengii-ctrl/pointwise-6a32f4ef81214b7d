#!/usr/bin/env python3
"""Deterministic crash child for torque_ledger recovery checks.

Opens the store at argv[1], applies ``argv[2]`` batches of 10 deterministic
records each, printing ``ACK <revision>`` after every durable batch.  Then
loops until killed (SIGKILL), simulating a process abort with writes already
answered to the parent.

The parent (tests / demo) reads ACK lines and kills this process; every ACKed
revision is fsynced before the line is printed and must survive reopen.
"""

import os
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from torque_ledger import open_store  # noqa: E402


def main() -> int:
    path = sys.argv[1]
    batches = int(sys.argv[2]) if len(sys.argv) > 2 else 30
    per_batch = 10

    store = open_store(path)
    for i in range(batches):
        changes = []
        for j in range(per_batch):
            rid = i * per_batch + j
            station = rid % 1024
            ts = 1000 + i * 1000 + j
            torque = (rid * 13) % 101 - 50  # deterministic in [-50, 50]
            changes.append((rid, station, ts, torque))
        rev = store.apply(changes)
        # Flush immediately so the parent can observe the acknowledged rev.
        print(f"ACK {rev}", flush=True)
    print("READY", flush=True)
    while True:
        time.sleep(0.2)


if __name__ == "__main__":
    raise SystemExit(main())
