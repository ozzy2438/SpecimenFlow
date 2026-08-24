from __future__ import annotations

import os
import subprocess

from specimenflow.paths import ROOT


def run_dbt(*args: str, check: bool = False) -> subprocess.CompletedProcess:
    env = os.environ.copy()
    env.setdefault("DBT_PROFILES_DIR", str(ROOT / "transform"))
    cmd = ["dbt", *args]
    if "--project-dir" not in args:
        cmd.extend(["--project-dir", str(ROOT / "transform")])
    return subprocess.run(cmd, env=env, check=check, capture_output=False)
