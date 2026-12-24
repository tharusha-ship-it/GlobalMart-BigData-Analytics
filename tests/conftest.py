"""Let the tests import the scripts from each phase folder."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
for folder in ("phase2_streaming", "phase2_streaming/alert_function",
               "phase3_serving", "phase4_mlops"):
    sys.path.insert(0, str(ROOT / folder))
