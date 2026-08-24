"""Download public MIMIC-IV Demo v2.2 hospital files. Never commit the extracts."""

from __future__ import annotations

import urllib.request
from pathlib import Path

from specimenflow.config import Settings, get_settings
from specimenflow.logging import get_logger

log = get_logger(__name__)

HOSP_FILES = (
    "labevents.csv.gz",
    "d_labitems.csv.gz",
    "admissions.csv.gz",
    "transfers.csv.gz",
    "services.csv.gz",
    "patients.csv.gz",
)


def download_demo(settings: Settings | None = None, dest: Path | None = None) -> Path:
    cfg = settings or get_settings()
    target = dest or (cfg.data_dir / "mimic-iv-demo" / cfg.mimic_version / "hosp")
    target.mkdir(parents=True, exist_ok=True)
    for name in HOSP_FILES:
        url = f"{cfg.mimic_base_url}/{name}"
        path = target / name
        if path.exists() and path.stat().st_size > 0:
            log.info("download_skip", extra={"file": name, "bytes": path.stat().st_size})
            continue
        log.info("download_start", extra={"url": url})
        req = urllib.request.Request(
            url,
            headers={"User-Agent": "SpecimenFlow/1.0 (research; MIMIC-IV Demo)"},
        )
        with urllib.request.urlopen(req, timeout=120) as resp, path.open("wb") as fh:
            fh.write(resp.read())
        log.info("download_done", extra={"file": name, "bytes": path.stat().st_size})
    return target
