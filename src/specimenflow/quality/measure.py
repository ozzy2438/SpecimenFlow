from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

from specimenflow.logging import get_logger

log = get_logger("specimenflow.measure")


DASHBOARD_SQL = {
    "p95_tat_by_priority": """
        SELECT priority_code,
               percentile_cont(0.50) WITHIN GROUP (ORDER BY tat_minutes) AS p50,
               percentile_cont(0.90) WITHIN GROUP (ORDER BY tat_minutes) AS p90,
               percentile_cont(0.95) WITHIN GROUP (ORDER BY tat_minutes) AS p95,
               count(*) AS n
          FROM marts.mart_lab_turnaround
         WHERE tat_minutes IS NOT NULL
         GROUP BY 1
         ORDER BY 1
    """,
    "live_operations": """
        SELECT stat_count, routine_count, unknown_priority_count,
               sla_breached_count, sla_at_risk_count, in_flight_count,
               test_volume, pipeline_freshness_seconds
          FROM marts.mart_live_operations
         LIMIT 20
    """,
    "data_quality": """
        SELECT metric_name, metric_value, status
          FROM marts.mart_data_quality
         ORDER BY metric_name
    """,
    "pipeline_health": """
        SELECT metric_name, metric_value
          FROM marts.mart_pipeline_health
         ORDER BY metric_name
    """,
}

BEFORE_TAT_SQL = """
SELECT priority,
       percentile_cont(0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM (storetime - charttime)) / 60.0) AS p95
  FROM raw.lab_events
 WHERE charttime IS NOT NULL
   AND storetime IS NOT NULL
   AND storetime >= charttime
 GROUP BY priority
"""

AFTER_TAT_SQL = """
SELECT priority_code,
       p95_tat_minutes
  FROM marts.mart_lab_turnaround_summary
 ORDER BY priority_code
"""


def _fetchall(conn, sql: str) -> tuple[list[str], list[tuple]]:
    with conn.cursor() as cur:
        cur.execute(sql)
        cols = [d.name for d in cur.description]
        rows = cur.fetchall()
    return cols, rows


def measure_dashboard_queries(conn) -> dict[str, Any]:
    results: dict[str, Any] = {}
    for name, sql in DASHBOARD_SQL.items():
        t0 = time.perf_counter()
        try:
            cols, rows = _fetchall(conn, sql)
            ms = (time.perf_counter() - t0) * 1000
            results[name] = {
                "elapsed_ms": round(ms, 2),
                "row_count": len(rows),
                "columns": cols,
                "ok": True,
            }
        except Exception as exc:  # noqa: BLE001 — evidence must record the failure
            results[name] = {"ok": False, "error": str(exc), "elapsed_ms": None}
    return results


def explain_analyze(conn, sql: str) -> str:
    with conn.cursor() as cur:
        cur.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT) " + sql)
        return "\n".join(row[0] for row in cur.fetchall())


def capture_sql_optimisation(conn) -> dict[str, Any]:
    before_plan = explain_analyze(conn, BEFORE_TAT_SQL)
    after_plan = explain_analyze(conn, AFTER_TAT_SQL)
    def _ms(plan: str) -> float | None:
        for line in plan.splitlines():
            if "Execution Time:" in line:
                return float(line.split("Execution Time:")[1].replace("ms", "").strip())
        return None
    before_ms = _ms(before_plan)
    after_ms = _ms(after_plan)
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ops.sql_optimisation_runs (query_name, phase, plan, execution_ms)
            VALUES
              ('p95_tat_by_priority', 'before', %s, %s),
              ('p95_tat_by_priority', 'after', %s, %s)
            """,
            (before_plan, before_ms, after_plan, after_ms),
        )
    conn.commit()
    return {
        "before_ms": before_ms,
        "after_ms": after_ms,
        "before_plan": before_plan,
        "after_plan": after_plan,
    }


def pipeline_kpis(conn) -> dict[str, Any]:
    sql = """
    SELECT
      (SELECT count(*) FROM raw.lab_events) AS warehouse_lab_events,
      (SELECT count(*) FROM (
            SELECT labevent_id FROM raw.lab_events GROUP BY 1 HAVING count(*) > 1
      ) d) AS duplicate_business_records,
      (SELECT count(*) FROM quarantine.lab_events) AS quarantined,
      (SELECT count(*) FROM marts.fct_lab_measurement f
         JOIN quarantine.lab_events q ON q.labevent_id = f.labevent_id) AS critical_dq_in_marts,
      (SELECT COALESCE(max(EXTRACT(EPOCH FROM (warehouse_available_at - replay_event_time))), 0)
         FROM raw.lab_events
        WHERE replay_event_time IS NOT NULL) AS max_event_to_warehouse_seconds,
      (SELECT percentile_cont(0.95) WITHIN GROUP (
            ORDER BY EXTRACT(EPOCH FROM (warehouse_available_at - replay_event_time)))
         FROM raw.lab_events
        WHERE replay_event_time IS NOT NULL) AS p95_event_to_warehouse_seconds
    """
    cols, rows = _fetchall(conn, sql)
    return dict(zip(cols, rows[0], strict=True))


def write_evidence(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")
    log.info("wrote_evidence", extra={"path": str(path)})
