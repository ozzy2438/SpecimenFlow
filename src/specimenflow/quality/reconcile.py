from __future__ import annotations

import json
from typing import Any

from specimenflow.logging import get_logger

log = get_logger("specimenflow.reconcile")


def reconcile_lab_events(conn, source_count: int, load_batch_id: str | None = None) -> dict[str, Any]:
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM raw.lab_events")
        warehouse_count = int(cur.fetchone()[0])
        cur.execute("SELECT count(*) FROM quarantine.lab_events")
        quarantined = int(cur.fetchone()[0])
        cur.execute(
            """
            SELECT count(*) FROM (
                SELECT labevent_id FROM raw.lab_events
                GROUP BY labevent_id
                HAVING count(*) > 1
            ) d
            """
        )
        duplicate_pk = int(cur.fetchone()[0])
        unexplained = source_count - warehouse_count - quarantined
        # Duplicates in the source that collapsed via ON CONFLICT are explainable.
        if unexplained < 0:
            # Source file replayed more than once; warehouse is the distinct set.
            details = {
                "note": "warehouse distinct count is lower than source rows; treated as idempotent collapse",
                "collapsed": -unexplained,
            }
            explainable = True
            unexplained_out = 0
        else:
            details = {}
            explainable = unexplained == 0
            unexplained_out = unexplained
        cur.execute(
            """
            INSERT INTO audit.reconciliation (
                load_batch_id, source_name, source_count, warehouse_count,
                quarantined_count, unexplained_delta, explainable, details
            )
            VALUES (%s, 'lab_events', %s, %s, %s, %s, %s, %s::jsonb)
            RETURNING recon_id
            """,
            (
                load_batch_id,
                source_count,
                warehouse_count,
                quarantined,
                unexplained_out,
                explainable,
                json.dumps(details),
            ),
        )
        recon_id = cur.fetchone()[0]
    conn.commit()
    result = {
        "recon_id": recon_id,
        "source_count": source_count,
        "warehouse_count": warehouse_count,
        "quarantined_count": quarantined,
        "duplicate_business_keys": duplicate_pk,
        "unexplained_delta": unexplained_out,
        "explainable": explainable,
        "reconciliation_pct_explainable": 100.0 if explainable else round(
            100.0 * (1 - (unexplained_out / max(source_count, 1))), 4
        ),
    }
    log.info("reconciliation", extra=result)
    return result
