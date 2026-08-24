"""Run a real replay/load/dbt workload and persist measured evidence. Never invent metrics."""

from __future__ import annotations

import json
import subprocess
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path

from specimenflow.config import get_settings
from specimenflow.db import apply_ddl, connection
from specimenflow.dbt_runner import run_dbt
from specimenflow.etl.load_raw import load_raw_dir
from specimenflow.etl.reconcile import reconcile_labevents
from specimenflow.ingest.download import download_demo
from specimenflow.ingest.land import land_files
from specimenflow.logging import get_logger
from specimenflow.paths import ROOT
from specimenflow.paths import source_dir as _source_dir
from specimenflow.replay.consumer import consume_inbox, mark_marts_available
from specimenflow.replay.producer import replay_labevents

log = get_logger(__name__)

DASHBOARD_QUERIES = {
    "tat_percentiles": """
        SELECT
            percentile_cont(0.50) WITHIN GROUP (ORDER BY tat_minutes) AS p50,
            percentile_cont(0.90) WITHIN GROUP (ORDER BY tat_minutes) AS p90,
            percentile_cont(0.95) WITHIN GROUP (ORDER BY tat_minutes) AS p95,
            count(*) AS n
        FROM analytics_warehouse.fct_lab_event
        WHERE tat_minutes IS NOT NULL
    """,
    "live_ops": """
        SELECT events_in_window, stat_count, routine_count, sla_at_risk_count
        FROM analytics_marts.mart_live_operations
    """,
    "dq_control": """
        SELECT source_labevent_count, fact_labevent_count, critical_dq_in_marts,
               duplicate_business_records, last_reconciliation_explainable
        FROM analytics_marts.mart_data_quality
    """,
    "pipeline_health": """
        SELECT p95_event_to_mart_seconds, freshness_lag_seconds, inbox_backlog
        FROM analytics_marts.mart_pipeline_health
    """,
}


def _scalar(conn, sql: str):
    with conn.cursor() as cur:
        cur.execute(sql)
        row = cur.fetchone()
        return row[0] if row else None


def run_evidence(source: str = "demo") -> Path:
    settings = get_settings()
    source_dir = _source_dir(source)
    if source == "demo" and not (source_dir / "labevents.csv.gz").exists():
        download_demo(settings)
    land_meta = land_files(source_dir, settings)

    t0 = time.perf_counter()
    with connection() as conn:
        apply_ddl(conn)
        run_id = uuid.uuid4()
        conn.execute(
            """
            INSERT INTO ops.ingest_run (run_id, source_name, source_uri, replay_mode, status)
            VALUES (%s, %s, %s, %s, 'running')
            """,
            (str(run_id), f"evidence:{source}", str(source_dir), settings.replay_mode),
        )
        load_raw_dir(conn, source_dir, run_id)
        malformed = {
            "labevent_id": None,
            "specimen_id": 1,
            "itemid": 50868,
            "charttime": "not-a-timestamp",
            "source_event_time": "not-a-timestamp",
            "replay_event_time": datetime.now(UTC).isoformat(),
        }
        replay_labevents(conn, run_id, settings)
        replay_labevents(conn, run_id, settings)  # duplicate replay
        replay_labevents(conn, run_id, settings, extra_payloads=[malformed])
        consume_stats = consume_inbox(conn, run_id)
        consume_inbox(conn, run_id)  # restart/retry of empty backlog
        conn.commit()

    run_dbt("run")
    test_proc = subprocess.run(
        ["dbt", "test", "--project-dir", str(ROOT / "transform")],
        env={**__import__("os").environ, "DBT_PROFILES_DIR": str(ROOT / "transform")},
        check=False,
        capture_output=True,
        text=True,
    )

    with connection() as conn:
        mark_marts_available(conn)
        recon = reconcile_labevents(conn, run_id)
        metrics = _collect_metrics(conn, consume_stats, recon, land_meta)
        query_timings = _time_queries(conn)
        metrics["dashboard_query_timings_ms"] = query_timings
        metrics["dbt_test_exit_code"] = test_proc.returncode
        metrics["dbt_test_stdout_tail"] = (test_proc.stdout or "")[-4000:]
        metrics["dbt_test_stderr_tail"] = (test_proc.stderr or "")[-2000:]
        metrics["wall_clock_seconds"] = round(time.perf_counter() - t0, 3)
        metrics["generated_at"] = datetime.now(UTC).isoformat()
        metrics["run_id"] = str(run_id)
        conn.execute(
            """
            UPDATE ops.ingest_run
            SET finished_at = now(), status = %s, notes = %s
            WHERE run_id = %s
            """,
            ("success" if recon["explainable"] else "failed", json.dumps(metrics, default=str)[:5000], str(run_id)),
        )

    out_dir = ROOT / "evidence"
    out_dir.mkdir(parents=True, exist_ok=True)
    json_path = out_dir / "latest.json"
    md_path = out_dir / "latest.md"
    json_path.write_text(json.dumps(metrics, indent=2, default=str))
    md_path.write_text(_render_markdown(metrics))
    log.info("evidence_written", extra={"path": str(json_path)})
    return json_path


def _collect_metrics(conn, consume_stats, recon, land_meta) -> dict:
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM raw.mimic_labevents")
        source_count = cur.fetchone()[0]
        cur.execute("SELECT count(*) FROM raw.stream_lab_events")
        stream_count = cur.fetchone()[0]
    fact_count = _count_rel(conn, ["warehouse.fct_lab_event", "analytics.fct_lab_event"])
    dq = _fetch_one(
        conn,
        [
            "SELECT * FROM marts.mart_data_quality",
            "SELECT * FROM analytics.mart_data_quality",
        ],
    )
    health = _fetch_one(
        conn,
        [
            "SELECT * FROM marts.mart_pipeline_health",
            "SELECT * FROM analytics.mart_pipeline_health",
        ],
    )
    latency = _fetch_one(
        conn,
        [
            """
            SELECT
                percentile_cont(0.50) WITHIN GROUP (ORDER BY extract(epoch from (warehouse_available_at - replay_event_time))) AS p50_wh,
                percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch from (warehouse_available_at - replay_event_time))) AS p95_wh,
                percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch from (mart_available_at - replay_event_time)))
                    FILTER (WHERE mart_available_at IS NOT NULL) AS p95_mart,
                count(*) AS n
            FROM ops.event_latency
            """
        ],
    )
    return {
        "source_labevent_count": source_count,
        "stream_labevent_count": stream_count,
        "fact_labevent_count": fact_count,
        "consume_stats": consume_stats,
        "reconciliation": recon,
        "landing": land_meta,
        "mart_data_quality": dq,
        "mart_pipeline_health": health,
        "event_latency": latency,
        "duplicate_business_records": dq.get("duplicate_business_records") if dq else None,
        "critical_dq_in_marts": dq.get("critical_dq_in_marts") if dq else None,
        "p95_event_to_dashboard_seconds": latency.get("p95_mart") if latency else None,
        "unexplained_count": recon.get("unexplained_count"),
    }


def _count_rel(conn, candidates: list[str]) -> int | None:
    for rel in candidates:
        try:
            with conn.cursor() as cur:
                cur.execute(f"SELECT count(*) FROM {rel}")
                return cur.fetchone()[0]
        except Exception:
            conn.rollback()
    return None


def _fetch_one(conn, sqls: list[str]) -> dict | None:
    for sql in sqls:
        try:
            with conn.cursor() as cur:
                cur.execute(sql)
                cols = [d.name for d in cur.description]
                row = cur.fetchone()
                if row is None:
                    continue
                return dict(zip(cols, row, strict=True))
        except Exception:
            conn.rollback()
    return None


def _time_queries(conn) -> dict:
    timings = {}
    variants = {
        "tat_percentiles": [
            "SELECT percentile_cont(0.50) WITHIN GROUP (ORDER BY tat_minutes) AS p50, percentile_cont(0.90) WITHIN GROUP (ORDER BY tat_minutes) AS p90, percentile_cont(0.95) WITHIN GROUP (ORDER BY tat_minutes) AS p95, count(*) AS n FROM warehouse.fct_lab_event WHERE tat_minutes IS NOT NULL",
            "SELECT percentile_cont(0.50) WITHIN GROUP (ORDER BY tat_minutes) AS p50, percentile_cont(0.90) WITHIN GROUP (ORDER BY tat_minutes) AS p90, percentile_cont(0.95) WITHIN GROUP (ORDER BY tat_minutes) AS p95, count(*) AS n FROM analytics.fct_lab_event WHERE tat_minutes IS NOT NULL",
        ],
        "live_ops": [
            "SELECT * FROM marts.mart_live_operations",
            "SELECT * FROM analytics.mart_live_operations",
        ],
        "dq_control": [
            "SELECT * FROM marts.mart_data_quality",
            "SELECT * FROM analytics.mart_data_quality",
        ],
        "pipeline_health": [
            "SELECT * FROM marts.mart_pipeline_health",
            "SELECT * FROM analytics.mart_pipeline_health",
        ],
    }
    for name, sqls in variants.items():
        for sql in sqls:
            try:
                t0 = time.perf_counter()
                with conn.cursor() as cur:
                    cur.execute(sql)
                    rows = cur.fetchall()
                timings[name] = {
                    "ms": round((time.perf_counter() - t0) * 1000, 3),
                    "row_count": len(rows),
                    "sql": sql.strip(),
                }
                break
            except Exception as exc:
                conn.rollback()
                timings[name] = {"error": str(exc), "sql": sql.strip()}
    return timings


def _render_markdown(metrics: dict) -> str:
    return f"""# SpecimenFlow evidence

Generated at `{metrics.get("generated_at")}`.

These numbers were measured by `specimenflow evidence`. They are not estimates.

## Control metrics

| Metric | Value | Target |
| --- | --- | --- |
| Duplicate business records | {metrics.get("duplicate_business_records")} | 0 |
| Unexplained source→warehouse rows | {metrics.get("unexplained_count")} | 0 |
| Reconciliation explainable | {metrics.get("reconciliation", {}).get("explainable")} | true |
| Critical DQ rows in marts | {metrics.get("critical_dq_in_marts")} | 0 |
| P95 event → dashboard (seconds) | {metrics.get("p95_event_to_dashboard_seconds")} | < 300 |
| Source labevent count | {metrics.get("source_labevent_count")} | n/a |
| Stream/fact counts | {metrics.get("stream_labevent_count")} / {metrics.get("fact_labevent_count")} | n/a |

## Dashboard query timings

```json
{json.dumps(metrics.get("dashboard_query_timings_ms"), indent=2, default=str)}
```

## Reconciliation details

```json
{json.dumps(metrics.get("reconciliation"), indent=2, default=str)}
```

## dbt test exit code

`{metrics.get("dbt_test_exit_code")}`
"""
