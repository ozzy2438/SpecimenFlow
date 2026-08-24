"""Shared warehouse connection for integration tests.

Integration tests own `warehouse_test` so they never TRUNCATE the operator
warehouse that holds demo evidence / Metabase data.
"""

from __future__ import annotations

import os
import uuid

import pytest

from specimenflow.config import get_settings
from specimenflow.db import apply_ddl, connect, ensure_database
from specimenflow.etl.load_raw import load_raw_dir
from specimenflow.logging import configure_logging

FIXTURE_DIR = os.path.join(os.path.dirname(__file__), "fixtures", "mimic", "hosp")
TEST_DB = os.environ.get("SPECIMENFLOW_TEST_DB", "warehouse_test")


@pytest.fixture(scope="session")
def settings():
    configure_logging("INFO")
    os.environ["POSTGRES_DB"] = TEST_DB
    get_settings.cache_clear()
    cfg = get_settings()
    try:
        ensure_database(TEST_DB, cfg)
    except Exception as exc:  # pragma: no cover
        pytest.skip(f"cannot create {TEST_DB}: {exc}")
    get_settings.cache_clear()
    return get_settings()


@pytest.fixture(scope="session")
def db_available(settings):
    try:
        conn = connect(settings)
        conn.close()
    except Exception as exc:  # pragma: no cover
        pytest.skip(f"warehouse not reachable: {exc}")


RESET_SQL = """
TRUNCATE
    ops.event_latency,
    ops.reconciliation,
    ops.quarantine_lab_event,
    ops.load_audit,
    ops.ingest_run,
    ops.pipeline_watermark,
    ops.s3_object_ingest,
    raw.stream_inbox,
    raw.stream_lab_events,
    raw.mimic_labevents,
    raw.mimic_d_labitems,
    raw.mimic_admissions,
    raw.mimic_transfers,
    raw.mimic_services,
    raw.mimic_patients
RESTART IDENTITY CASCADE
"""


@pytest.fixture
def conn(db_available, settings):
    connection = connect(settings)
    apply_ddl(connection)
    connection.execute(RESET_SQL)
    connection.commit()
    yield connection
    connection.close()


@pytest.fixture
def loaded_raw(conn):
    with conn.cursor() as cur:
        cur.execute(
            """
            TRUNCATE
                ops.event_latency,
                ops.quarantine_lab_event,
                ops.reconciliation,
                ops.load_audit,
                ops.pipeline_watermark,
                ops.s3_object_ingest,
                ops.ingest_run,
                raw.stream_inbox,
                raw.stream_lab_events,
                raw.mimic_labevents,
                raw.mimic_d_labitems,
                raw.mimic_admissions,
                raw.mimic_transfers,
                raw.mimic_services,
                raw.mimic_patients
            RESTART IDENTITY CASCADE
            """
        )
    run_id = uuid.uuid4()
    conn.execute(
        """
        INSERT INTO ops.ingest_run (run_id, source_name, source_uri, replay_mode, status)
        VALUES (%s, 'pytest', %s, 'local', 'running')
        """,
        (str(run_id), FIXTURE_DIR),
    )
    from pathlib import Path

    load_raw_dir(conn, Path(FIXTURE_DIR), run_id)
    conn.commit()
    return run_id
