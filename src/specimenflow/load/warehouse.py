from __future__ import annotations

import csv
import gzip
import io
import json
import uuid
from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from specimenflow.config import Settings, get_settings
from specimenflow.ingest.validate import ValidationError, validate_lab_event
from specimenflow.logging import get_logger

log = get_logger("specimenflow.load")

SCHEMA_PATH = Path(__file__).resolve().parents[3] / "warehouse" / "init" / "001_schemas.sql"

LAB_COLUMNS = (
    "labevent_id", "subject_id", "hadm_id", "specimen_id", "itemid", "order_provider_id",
    "charttime", "storetime", "value", "valuenum", "valueuom", "ref_range_lower",
    "ref_range_upper", "flag", "priority", "comments", "source_event_time",
    "replay_event_time", "ingested_at", "warehouse_available_at", "payload_hash",
    "load_batch_id", "source_filename",
)


@retry(
    retry=retry_if_exception_type((psycopg.OperationalError, psycopg.errors.AdminShutdown)),
    wait=wait_exponential(multiplier=0.5, min=1, max=15),
    stop=stop_after_attempt(6),
    reraise=True,
)
def connect(url: str) -> psycopg.Connection:
    return psycopg.connect(url, autocommit=False)


def apply_schema(conn: psycopg.Connection) -> None:
    ddl = SCHEMA_PATH.read_text(encoding="utf-8")
    with conn.cursor() as cur:
        cur.execute(ddl)
    conn.commit()


def start_run(conn: psycopg.Connection, run_type: str, details: dict | None = None) -> uuid.UUID:
    run_id = uuid.uuid4()
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO audit.pipeline_runs (run_id, run_type, details)
            VALUES (%s, %s, %s::jsonb)
            """,
            (str(run_id), run_type, json.dumps(details or {})),
        )
    conn.commit()
    return run_id


def finish_run(conn: psycopg.Connection, run_id: uuid.UUID, status: str, details: dict | None = None) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE audit.pipeline_runs
               SET finished_at = now(),
                   status = %s,
                   details = details || %s::jsonb
             WHERE run_id = %s
            """,
            (status, json.dumps(details or {}), str(run_id)),
        )
    conn.commit()


def _copy_rows(conn: psycopg.Connection, table: str, columns: tuple[str, ...], rows: Iterable[tuple]) -> int:
    buf = io.StringIO()
    writer = csv.writer(buf)
    count = 0
    for row in rows:
        writer.writerow(["\\N" if v is None else v for v in row])
        count += 1
    if count == 0:
        return 0
    buf.seek(0)
    with conn.cursor() as cur:
        with cur.copy(
            sql.SQL("COPY {} ({}) FROM STDIN WITH (FORMAT csv, NULL '\\N')").format(
                sql.SQL(table),
                sql.SQL(", ").join(sql.Identifier(c) for c in columns),
            )
        ) as copy:
            copy.write(buf.read())
    return count


def load_csv_table(
    conn: psycopg.Connection,
    path: Path,
    table: str,
    columns: tuple[str, ...],
    row_builder,
    run_id: uuid.UUID,
    source_name: str,
) -> dict[str, int]:
    batch_id = uuid.uuid4()
    opener = gzip.open if path.name.endswith(".gz") else open
    rows: list[tuple] = []
    with opener(path, "rt", newline="", encoding="utf-8") as handle:
        for raw in csv.DictReader(handle):
            rows.append(row_builder(raw, batch_id))
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO audit.load_batches (load_batch_id, run_id, source_name, rows_read)
            VALUES (%s, %s, %s, %s)
            """,
            (str(batch_id), str(run_id), source_name, len(rows)),
        )
        cur.execute(sql.SQL("CREATE TEMP TABLE _stg (LIKE {} INCLUDING DEFAULTS) ON COMMIT DROP").format(sql.SQL(table)))
    inserted = _copy_rows(conn, "_stg", columns, rows)
    with conn.cursor() as cur:
        cur.execute(
            sql.SQL("INSERT INTO {} SELECT * FROM _stg ON CONFLICT DO NOTHING").format(sql.SQL(table))
        )
        skipped = inserted - cur.rowcount
        cur.execute(
            """
            UPDATE audit.load_batches
               SET rows_inserted = %s,
                   rows_duplicate = %s,
                   finished_at = now()
             WHERE load_batch_id = %s
            """,
            (cur.rowcount, skipped, str(batch_id)),
        )
    conn.commit()
    log.info("loaded_csv", extra={"table": table, "read": len(rows), "inserted": inserted - skipped, "duplicate": skipped})
    return {"read": len(rows), "inserted": inserted - skipped, "duplicate": skipped}


def _ts(value: str | None) -> str | None:
    return value if value else None


def load_dimensions(conn: psycopg.Connection, mimic_dir: Path, run_id: uuid.UUID) -> dict[str, dict[str, int]]:
    hosp = mimic_dir / "hosp"
    results = {}
    results["d_labitems"] = load_csv_table(
        conn, hosp / "d_labitems.csv.gz", "raw.d_labitems",
        ("itemid", "label", "fluid", "category", "load_batch_id"),
        lambda r, b: (int(r["itemid"]), r.get("label"), r.get("fluid"), r.get("category"), str(b)),
        run_id, "d_labitems",
    )
    results["admissions"] = load_csv_table(
        conn, hosp / "admissions.csv.gz", "raw.admissions",
        ("subject_id", "hadm_id", "admittime", "dischtime", "deathtime", "admission_type",
         "admit_provider_id", "admission_location", "discharge_location", "insurance",
         "hospital_expire_flag", "load_batch_id"),
        lambda r, b: (
            int(r["subject_id"]), int(r["hadm_id"]), _ts(r.get("admittime")), _ts(r.get("dischtime")),
            _ts(r.get("deathtime")), r.get("admission_type"), r.get("admit_provider_id"),
            r.get("admission_location"), r.get("discharge_location"), r.get("insurance"),
            int(r["hospital_expire_flag"]) if r.get("hospital_expire_flag") else None, str(b),
        ),
        run_id, "admissions",
    )
    results["services"] = load_csv_table(
        conn, hosp / "services.csv.gz", "raw.services",
        ("subject_id", "hadm_id", "transfertime", "prev_service", "curr_service", "load_batch_id"),
        lambda r, b: (
            int(r["subject_id"]), int(r["hadm_id"]), r["transfertime"], r.get("prev_service") or None,
            r["curr_service"], str(b),
        ),
        run_id, "services",
    )
    results["transfers"] = load_csv_table(
        conn, hosp / "transfers.csv.gz", "raw.transfers",
        ("subject_id", "hadm_id", "transfer_id", "eventtype", "careunit", "intime", "outtime", "load_batch_id"),
        lambda r, b: (
            int(r["subject_id"]), int(r["hadm_id"]) if r.get("hadm_id") else None, int(r["transfer_id"]),
            r.get("eventtype"), r.get("careunit") or None, _ts(r.get("intime")), _ts(r.get("outtime")), str(b),
        ),
        run_id, "transfers",
    )
    micro_path = hosp / "microbiologyevents.csv.gz"
    if micro_path.exists():
        results["microbiology"] = load_csv_table(
            conn, micro_path, "raw.microbiology_events",
            ("microevent_id", "subject_id", "hadm_id", "micro_specimen_id", "charttime",
             "spec_type_desc", "test_name", "org_name", "load_batch_id"),
            lambda r, b: (
                int(r["microevent_id"]), int(r["subject_id"]),
                int(r["hadm_id"]) if r.get("hadm_id") else None,
                int(r["micro_specimen_id"]) if r.get("micro_specimen_id") else None,
                _ts(r.get("charttime")), r.get("spec_type_desc"), r.get("test_name"), r.get("org_name"), str(b),
            ),
            run_id, "microbiologyevents",
        )
    return results


def _lab_tuple(event: dict[str, Any], batch_id: uuid.UUID, source_filename: str) -> tuple:
    now = datetime.now(UTC).isoformat()
    return (
        event["labevent_id"], event["subject_id"], event["hadm_id"], event["specimen_id"],
        event["itemid"], event["order_provider_id"], event["charttime"], event["storetime"],
        event["value"], event["valuenum"], event["valueuom"], event["ref_range_lower"],
        event["ref_range_upper"], event["flag"], event["priority"], event["comments"],
        event["source_event_time"], event.get("replay_event_time"), event["ingested_at"],
        now, event["payload_hash"], str(batch_id), source_filename,
    )


def load_lab_events(
    conn: psycopg.Connection,
    records: Iterable[dict[str, Any]],
    run_id: uuid.UUID,
    source_filename: str,
) -> dict[str, int]:
    batch_id = uuid.uuid4()
    good: list[tuple] = []
    quarantined: list[tuple] = []
    read = 0
    for raw in records:
        read += 1
        try:
            event = validate_lab_event(raw)
            good.append(_lab_tuple(event, batch_id, source_filename))
        except ValidationError as exc:
            quarantined.append(
                (raw.get("labevent_id"), exc.reason, exc.field, json.dumps(raw, default=str), str(batch_id), source_filename)
            )

    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO audit.load_batches (load_batch_id, run_id, source_name, rows_read, rows_quarantined)
            VALUES (%s, %s, 'lab_events', %s, %s)
            """,
            (str(batch_id), str(run_id), read, len(quarantined)),
        )
        if quarantined:
            cur.executemany(
                """
                INSERT INTO quarantine.lab_events
                    (labevent_id, reason, field_name, payload, load_batch_id, source_filename)
                VALUES (%s, %s, %s, %s::jsonb, %s, %s)
                """,
                quarantined,
            )
        cur.execute(
            "CREATE TEMP TABLE _lab_stg (LIKE raw.lab_events INCLUDING DEFAULTS) ON COMMIT DROP"
        )

    inserted = 0
    duplicate = 0
    if good:
        _copy_rows(conn, "_lab_stg", LAB_COLUMNS, good)
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO raw.lab_events
                SELECT * FROM _lab_stg
                ON CONFLICT (labevent_id) DO NOTHING
                """
            )
            inserted = cur.rowcount
            duplicate = len(good) - inserted
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE audit.load_batches
               SET rows_inserted = %s,
                   rows_duplicate = %s,
                   rows_quarantined = %s,
                   finished_at = now()
             WHERE load_batch_id = %s
            """,
            (inserted, duplicate, len(quarantined), str(batch_id)),
        )
        cur.execute(
            """
            INSERT INTO ops.pipeline_watermarks (
                source_name, max_source_event_time, max_replay_event_time,
                max_warehouse_available_at, row_count, updated_at
            )
            SELECT 'lab_events',
                   max(source_event_time),
                   max(replay_event_time),
                   max(warehouse_available_at),
                   count(*),
                   now()
              FROM raw.lab_events
            ON CONFLICT (source_name) DO UPDATE
            SET max_source_event_time = EXCLUDED.max_source_event_time,
                max_replay_event_time = EXCLUDED.max_replay_event_time,
                max_warehouse_available_at = EXCLUDED.max_warehouse_available_at,
                row_count = EXCLUDED.row_count,
                updated_at = now()
            """
        )
    conn.commit()
    result = {
        "read": read,
        "inserted": inserted,
        "duplicate": duplicate,
        "quarantined": len(quarantined),
        "load_batch_id": str(batch_id),
    }
    log.info("loaded_lab_events", extra=result)
    return result


def iter_csv_labevents(path: Path) -> Iterable[dict[str, Any]]:
    opener = gzip.open if path.name.endswith(".gz") else open
    with opener(path, "rt", newline="", encoding="utf-8") as handle:
        yield from csv.DictReader(handle)


def iter_jsonl(path: Path) -> Iterable[dict[str, Any]]:
    opener = gzip.open if path.name.endswith(".gz") else open
    with opener(path, "rt", encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if line:
                yield json.loads(line)


def load_labevents_file(conn: psycopg.Connection, path: Path, run_id: uuid.UUID) -> dict[str, int]:
    if path.name.endswith(".jsonl") or path.name.endswith(".jsonl.gz"):
        records = iter_jsonl(path)
    else:
        records = iter_csv_labevents(path)
    return load_lab_events(conn, records, run_id, path.name)


def load_from_settings(settings: Settings | None = None, lab_source: Path | None = None) -> dict[str, Any]:
    settings = settings or get_settings()
    conn = connect(settings.warehouse_url)
    try:
        apply_schema(conn)
        run_id = start_run(conn, "warehouse_load", {"lab_source": str(lab_source) if lab_source else "default"})
        try:
            dims = load_dimensions(conn, Path(settings.mimic_demo_dir), run_id)
            lab_path = lab_source or (Path(settings.mimic_demo_dir) / "hosp" / "labevents.csv.gz")
            labs = load_labevents_file(conn, lab_path, run_id)
            finish_run(conn, run_id, "success", {"dimensions": dims, "lab_events": labs})
            return {"run_id": str(run_id), "dimensions": dims, "lab_events": labs}
        except Exception as exc:
            finish_run(conn, run_id, "failed", {"error": str(exc)})
            raise
    finally:
        conn.close()
