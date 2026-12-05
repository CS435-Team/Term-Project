"""Stable software-deliverable entry point."""
import runpy
import sys
from pathlib import Path

target = Path(__file__).resolve().parents[1] / "pipeline/jobs/random_forest.py"
sys.path.insert(0, str(target.parent))
runpy.run_path(str(target), run_name="__main__")
