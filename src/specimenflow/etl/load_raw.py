"""Idempotent CSV loads from MIMIC Demo extracts into raw.* tables."""

from __future__ import annotations

import csv
import gzip
import uuid
from pathlib import Path

import psycopg
from psycopg import sql

from specimenflow.logging import get_logger

log = get_logger(__name__)

TABLES = {
    "labevents.csv.gz": {
        "table": "raw.mimic_labevents",
        "columns": [
            "labevent_id",
            "subject_id",
            "hadm_id",
            "specimen_id",
            "itemid",
            "order_provider_id",
            "charttime",
            "storetime",
            "value",
            "valuenum",
            "valueuom",
            "ref_range_lower",
            "ref_range_upper",
            "flag",
            "priority",
            "comments",
        ],
        "pk": ["labevent_id"],
        "unlogged_temp": "tmp_labevents",
    },
    "d_labitems.csv.gz": {
        "table": "raw.mimic_d_labitems",
        "columns": ["itemid", "label", "fluid", "category", "loinc_code"],
        "pk": ["itemid"],
        "unlogged_temp": "tmp_d_labitems",
    },
    "admissions.csv.gz": {
        "table": "raw.mimic_admissions",
        "columns": [
            "subject_id",
            "hadm_id",
            "admittime",
            "dischtime",
            "deathtime",
            "admission_type",
            "admit_provider_id",
            "admission_location",
            "discharge_location",
            "insurance",
            "language",
            "marital_status",
            "race",
            "edregtime",
            "edouttime",
            "hospital_expire_flag",
        ],
        "pk": ["hadm_id"],
        "unlogged_temp": "tmp_admissions",
    },
    "transfers.csv.gz": {
        "table": "raw.mimic_transfers",
        "columns": [
            "subject_id",
            "hadm_id",
            "transfer_id",
            "eventtype",
            "careunit",
            "intime",
            "outtime",
        ],
        "pk": ["transfer_id"],
        "unlogged_temp": "tmp_transfers",
    },
    "services.csv.gz": {
        "table": "raw.mimic_services",
        "columns": ["subject_id", "hadm_id", "transfertime", "prev_service", "curr_service"],
        "pk": ["hadm_id", "transfertime", "curr_service"],
        "unlogged_temp": "tmp_services",
    },
    "patients.csv.gz": {
        "table": "raw.mimic_patients",
        "columns": [
            "subject_id",
            "gender",
            "anchor_age",
            "anchor_year",
            "anchor_year_group",
            "dod",
        ],
        "pk": ["subject_id"],
        "unlogged_temp": "tmp_patients",
    },
}


def _ident_list(names: list[str]) -> sql.Composed:
    return sql.SQL(", ").join(sql.Identifier(n) for n in names)


def resolve_extract(source_dir: Path, filename: str) -> Path:
    gz = source_dir / filename
    plain = source_dir / filename.removesuffix(".gz")
    if gz.exists():
        return gz
    if plain.exists():
        return plain
    raise FileNotFoundError(f"{gz} or {plain}")


def load_raw_dir(
    conn: psycopg.Connection,
    source_dir: Path,
    run_id: uuid.UUID,
) -> dict[str, int]:
    counts: dict[str, int] = {}
    for filename, spec in TABLES.items():
        path = resolve_extract(source_dir, filename)
        counts[spec["table"]] = _load_one(conn, path, spec, run_id)
    return counts


def _load_one(
    conn: psycopg.Connection,
    path: Path,
    spec: dict,
    run_id: uuid.UUID,
) -> int:
    temp = spec["unlogged_temp"]
    cols = spec["columns"]
    table = spec["table"]
    pk = spec["pk"]
    col_sql = _ident_list(cols)
    pk_sql = _ident_list(pk)
    schema, name = table.split(".")

    with conn.cursor() as cur:
        cur.execute(
            sql.SQL(
                "CREATE TEMP TABLE {} (LIKE {} INCLUDING DEFAULTS INCLUDING IDENTITY) ON COMMIT DROP"
            ).format(
                sql.Identifier(temp),
                sql.SQL("{}.{}").format(sql.Identifier(schema), sql.Identifier(name)),
            )
        )
        # Temp LIKE includes PK and extra metadata columns; drop extras so COPY matches the file.
        cur.execute(
            sql.SQL("ALTER TABLE {} DROP COLUMN IF EXISTS _load_run_id").format(sql.Identifier(temp))
        )
        cur.execute(
            sql.SQL("ALTER TABLE {} DROP COLUMN IF EXISTS _ingested_at").format(sql.Identifier(temp))
        )
        cur.execute(
            sql.SQL("ALTER TABLE {} DROP COLUMN IF EXISTS _source_file").format(sql.Identifier(temp))
        )

        opener = gzip.open if path.name.endswith(".gz") else open
        with opener(path, "rt", newline="", encoding="utf-8") as handle:
            header = next(csv.reader(handle))
            handle.seek(0)
            text = handle.read()
        present = [c for c in cols if c in header]
        if not present:
            raise ValueError(f"{path.name} has no overlapping columns with {table}")
        present_sql = _ident_list(present)
        copy_sql = sql.SQL(
            "COPY {} ({}) FROM STDIN WITH (FORMAT csv, HEADER true, NULL '')"
        ).format(sql.Identifier(temp), present_sql)
        with cur.copy(copy_sql) as copy:
            copy.write(text)

        insert_sql = sql.SQL(
            """
            INSERT INTO {table} ({cols}, _load_run_id, _source_file)
            SELECT {cols}, %s, %s
            FROM {temp}
            ON CONFLICT ({pk}) DO NOTHING
            """
        ).format(
            table=sql.SQL("{}.{}").format(sql.Identifier(schema), sql.Identifier(name)),
            cols=col_sql,
            temp=sql.Identifier(temp),
            pk=pk_sql,
        )
        cur.execute(insert_sql, (str(run_id), path.name))
        inserted = cur.rowcount

        cur.execute(sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(temp)))
        staged = cur.fetchone()[0]
        cur.execute(
            sql.SQL("SELECT count(*) FROM {}.{}").format(sql.Identifier(schema), sql.Identifier(name))
        )
        total = cur.fetchone()[0]

        cur.execute(
            """
            INSERT INTO ops.load_audit (run_id, table_name, action, row_count, details)
            VALUES (%s, %s, 'copy_upsert', %s, %s::jsonb)
            """,
            (
                str(run_id),
                table,
                inserted,
                psycopg.types.json.Json(
                    {
                        "source_file": path.name,
                        "staged_rows": staged,
                        "inserted_rows": inserted,
                        "table_total": total,
                        "skipped_duplicates": staged - inserted,
                    }
                ),
            ),
        )
        log.info(
            "raw_load",
            extra={
                "table": table,
                "staged": staged,
                "inserted": inserted,
                "total": total,
            },
        )
        return inserted
