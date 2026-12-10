"""Root pytest bootstrap: make the ``torque_ledger`` package importable when
pytest is launched from the repository root (the registered verification
entry uses scripts/verify.py + unittest and does not need this file).
"""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
