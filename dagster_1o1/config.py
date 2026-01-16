import os
from pathlib import Path

ROOT_DIR = Path(__file__).parent.parent
TMP_DIR = ROOT_DIR / "tmp"

DYNAMIC_WORKFLOWS_TMP_DIR = TMP_DIR / "dynamic_workflows"
DYNAMIC_WORKFLOWS_SLURM_TMP_DIR = TMP_DIR / "dynamic_workflows_slurm"

os.makedirs(TMP_DIR, exist_ok=True)
os.makedirs(DYNAMIC_WORKFLOWS_TMP_DIR, exist_ok=True)
os.makedirs(DYNAMIC_WORKFLOWS_SLURM_TMP_DIR, exist_ok=True)
