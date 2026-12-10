"""torque_ledger — revisioned torque station shift ledger.

Public entry point::

    from torque_ledger import open_store

    store = open_store("./ledger_data")
    rev = store.apply([(record_id, station, time_ms, torque), ...])
    count, total, tmin, tmax = store.bill(rev, station, start, stop)
    store.compact()
    store.close()

Every successful batch creates exactly one new revision starting from
revision 0 (the empty store).  ``bill`` is an MVCC read against the requested
revision; the latest 8 revisions stay queryable after ``compact()``.
"""

from .changes import Change
from .store import KEEP_REVISIONS, TorqueLedger, open_store

# Convenience alias for callers that prefer the class name ``Store``.
Store = TorqueLedger

__all__ = ["open_store", "TorqueLedger", "Store", "Change", "KEEP_REVISIONS"]
__version__ = "1.0.0"
