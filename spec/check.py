#!/usr/bin/env python3
"""Check every lifecycle scenario, including the two fixed regressions."""
import json
from pathlib import Path
import shutil
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parent
CHECKER = ROOT / "node_modules/.bin/everystate"
if not CHECKER.exists():
    CHECKER = shutil.which("everystate")
if not CHECKER:
    sys.exit("Install the pinned checker: npm ci --prefix spec --ignore-scripts")
version = subprocess.run([str(CHECKER), "--help"], capture_output=True, text=True, check=True)
if not version.stdout.startswith("everystate 0.4.6 "):
    sys.exit("These scenarios require everystate 0.4.6")

scenarios = [
    ("Admission", "Admission"),
    ("Admission", "AdmissionTwo"),
    ("Lifecycle", "Lifecycle"),
    ("Lifecycle", "Prepared"),
    ("Recovery", "Recovery"),
    ("Recovery", "PreparedRecovery"),
    ("Admission", "AdmissionCapacity"),
    ("Recovery", "RecoveryStart"),
]
for module, config in scenarios:
    started = time.monotonic()
    run = subprocess.run(
        [str(CHECKER), "-workers", "1", "-json", "-config", str(ROOT / f"{config}.cfg"),
         str(ROOT / f"{module}.tla")], capture_output=True, text=True,
    )
    try:
        result = json.loads(run.stdout)
    except json.JSONDecodeError:
        sys.exit(f"{config}: invalid checker output\n{run.stdout}\n{run.stderr}")
    if run.returncode != 0 or result.get("status") != "ok":
        sys.exit(f"{config}: unexpected result (exit {run.returncode})\n{run.stdout}\n{run.stderr}")
    print(f"{config}: passed; {result['generated']:,} generated, "
          f"{result['distinct']:,} distinct, depth {result['depth']}; "
          f"{time.monotonic() - started:.3f}s", flush=True)
