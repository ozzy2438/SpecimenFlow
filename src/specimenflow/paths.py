"""Repo paths shared by CLI, evidence, and dbt."""

from __future__ import annotations

from pathlib import Path

from specimenflow.config import get_settings

ROOT = Path(__file__).resolve().parents[2]


def source_dir(source: str) -> Path:
    if source == "fixtures":
        return ROOT / "tests" / "fixtures" / "mimic" / "hosp"
    if source == "demo":
        settings = get_settings()
        return settings.data_dir / "mimic-iv-demo" / settings.mimic_version / "hosp"
    return Path(source).expanduser().resolve()
