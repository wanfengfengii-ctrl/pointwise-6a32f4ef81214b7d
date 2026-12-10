#!/usr/bin/env python3
"""Local verification entry for torque_ledger.

Runs the full stdlib ``unittest`` suite under ``tests/`` (semantics,
validation, MVCC, persistence, compaction, thread overlap, crash recovery and
the 300k-record / 2-second / 24 MiB fixed-load acceptance).  Exits non-zero
if any check fails.  No third-party dependencies are required.
"""

import os
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
os.chdir(ROOT)

loader = unittest.TestLoader()
suite = loader.discover(start_dir=str(ROOT / "tests"), pattern="test_*.py")
runner = unittest.TextTestRunner(verbosity=2)
result = runner.run(suite)

print("\n" + "=" * 72)
print(f"verify summary: run={result.testsRun} "
      f"failures={len(result.failures)} errors={len(result.errors)} "
      f"skipped={len(result.skipped)}")
if result.wasSuccessful():
    print("VERIFY OK")
    sys.exit(0)
print("VERIFY FAILED")
sys.exit(1)
