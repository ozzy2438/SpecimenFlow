"""PostgreSQL connection helpers with retry/backoff."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import psycopg
from tenacity import retry, stop_after_attempt, wait_exponential_jitter

from specimenflow.config import Settings, get_settings
from specimenflow.logging import get_logger

log = get_logger(__name__)

DDL_DIR = Path(__file__).resolve().parents[2] / "warehouse" / "ddl"


@retry(stop=stop_after_attempt(6), wait=wait_exponential_jitter(initial=0.5, max=8))
def connect(settings: Settings | None = None) -> psycopg.Connection:
    cfg = settings or get_settings()
    conn = psycopg.connect(cfg.dsn, autocommit=False)
    conn.execute("SET TIME ZONE 'UTC'")
    return conn


@contextmanager
def connection(settings: Settings | None = None) -> Iterator[psycopg.Connection]:
    conn = connect(settings)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def apply_ddl(conn: psycopg.Connection) -> None:
    """Apply warehouse DDL (skip docker-only CREATE DATABASE files)."""
    files = sorted(DDL_DIR.glob("*.sql"))
    if not files:
        raise FileNotFoundError(f"No DDL files in {DDL_DIR}")
    for path in files:
        sql = path.read_text()
        conn.execute(sql)
        log.info("applied_ddl", extra={"path": str(path)})


def ping(conn: psycopg.Connection) -> None:
    conn.execute("SELECT 1")
