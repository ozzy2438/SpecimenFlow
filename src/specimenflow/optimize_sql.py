"""EXPLAIN ANALYZE before/after for a real dashboard TAT query. Writes evidence files."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

from specimenflow.db import connection
from specimenflow.logging import get_logger

log = get_logger(__name__)
ROOT = Path(__file__).resolve().parents[2]

QUERY = """
SELECT
    t.test_label,
    f.priority_code,
    percentile_cont(0.50) WITHIN GROUP (ORDER BY f.tat_minutes) AS p50_tat_minutes,
    percentile_cont(0.90) WITHIN GROUP (ORDER BY f.tat_minutes) AS p90_tat_minutes,
    percentile_cont(0.95) WITHIN GROUP (ORDER BY f.tat_minutes) AS p95_tat_minutes,
    count(*) AS result_count
FROM warehouse.fct_lab_event f
JOIN warehouse.dim_test t ON t.test_key = f.test_key
WHERE f.tat_minutes IS NOT NULL
GROUP BY t.test_label, f.priority_code
ORDER BY result_count DESC
LIMIT 50
"""

INDEX_SQL = """
CREATE INDEX IF NOT EXISTS fct_lab_event_tat_cover_idx
    ON warehouse.fct_lab_event (priority_code, test_key)
    INCLUDE (tat_minutes)
    WHERE tat_minutes IS NOT NULL
"""

ANALYZE_SQL = "ANALYZE warehouse.fct_lab_event"


def _explain(conn, sql: str) -> str:
    with conn.cursor() as cur:
        cur.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT) " + sql)
        return "\n".join(row[0] for row in cur.fetchall())


def run_optimize() -> Path:
    out_dir = ROOT / "evidence" / "sql"
    out_dir.mkdir(parents=True, exist_ok=True)
    with connection() as conn:
        with conn.cursor() as cur:
            cur.execute("DROP INDEX IF EXISTS warehouse.fct_lab_event_tat_cover_idx")
            cur.execute(ANALYZE_SQL)
        conn.commit()
        before = _explain(conn, QUERY)
        (out_dir / "explain_before.txt").write_text(before)
        with conn.cursor() as cur:
            cur.execute(INDEX_SQL)
            cur.execute(ANALYZE_SQL)
        conn.commit()
        after = _explain(conn, QUERY)
        (out_dir / "explain_after.txt").write_text(after)

    summary = {
        "generated_at": datetime.now(UTC).isoformat(),
        "query": QUERY.strip(),
        "index": INDEX_SQL.strip(),
        "before_path": str(out_dir / "explain_before.txt"),
        "after_path": str(out_dir / "explain_after.txt"),
    }
    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2))
    md = (
        "# SQL optimisation evidence\n\n"
        "Query (dashboard TAT percentiles by test and priority):\n\n```sql\n"
        f"{QUERY.strip()}\n```\n\n"
        "## Before covering index\n\n```\n"
        f"{before}\n```\n\n"
        "## After covering index\n\n```sql\n"
        f"{INDEX_SQL.strip()}\n```\n\n```\n{after}\n```\n"
    )
    (out_dir / "README.md").write_text(md)
    log.info("sql_optimize_written", extra={"dir": str(out_dir)})
    return out_dir / "README.md"
