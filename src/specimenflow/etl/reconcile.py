"""Source-to-target reconciliation. Unexplained rows are a hard failure."""

from __future__ import annotations

import uuid

import psycopg
from psycopg.types.json import Json

from specimenflow.logging import get_logger

log = get_logger(__name__)


def reconcile_labevents(conn: psycopg.Connection, run_id: uuid.UUID) -> dict:
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM raw.mimic_labevents")
        source_count = cur.fetchone()[0]
        cur.execute("SELECT count(*) FROM raw.stream_lab_events")
        fact_count = cur.fetchone()[0]
        cur.execute(
            """
            SELECT count(DISTINCT labevent_id)
            FROM ops.quarantine_lab_event
            WHERE severity = 'critical'
              AND labevent_id IS NOT NULL
            """
        )
        quarantined = cur.fetchone()[0]
        cur.execute(
            """
            SELECT count(*) FROM raw.mimic_labevents s
            WHERE NOT EXISTS (
                SELECT 1 FROM raw.stream_lab_events f WHERE f.labevent_id = s.labevent_id
            )
            AND NOT EXISTS (
                SELECT 1 FROM ops.quarantine_lab_event q
                WHERE q.labevent_id = s.labevent_id AND q.severity = 'critical'
            )
            """
        )
        not_replayed = cur.fetchone()[0]
        cur.execute(
            """
            SELECT count(*) FROM (
                SELECT labevent_id FROM raw.stream_lab_events
                GROUP BY labevent_id HAVING count(*) > 1
            ) d
            """
        )
        duplicate_facts = cur.fetchone()[0]

        # source = facts + critical quarantine (for replayed universe)
        # After a full replay, not_replayed must be 0. unexplained is facts that
        # are neither in source nor explained as extras (should be 0).
        cur.execute(
            """
            SELECT count(*) FROM raw.stream_lab_events f
            WHERE NOT EXISTS (
                SELECT 1 FROM raw.mimic_labevents s WHERE s.labevent_id = f.labevent_id
            )
            """
        )
        extra_facts = cur.fetchone()[0]

        unexplained = extra_facts + duplicate_facts
        explainable = unexplained == 0
        formula = (
            "raw.mimic_labevents = stream_lab_events + critical_quarantine + not_replayed; "
            "unexplained = extra_facts + duplicate_fact_ids"
        )
        details = {
            "source_count": source_count,
            "stream_count": fact_count,
            "quarantine_critical_distinct": quarantined,
            "not_replayed": not_replayed,
            "extra_facts": extra_facts,
            "duplicate_fact_ids": duplicate_facts,
            "identity": source_count - (fact_count + not_replayed),
        }
        cur.execute(
            """
            INSERT INTO ops.reconciliation (
                run_id, source_name, source_count, raw_count, fact_count,
                quarantine_critical, duplicate_dropped, unexplained_count,
                explainable, formula, details
            )
            VALUES (%s, 'mimic_labevents', %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                str(run_id),
                source_count,
                source_count,
                fact_count,
                quarantined,
                duplicate_facts,
                unexplained,
                explainable,
                formula,
                Json(details),
            ),
        )
        result = {
            "explainable": explainable,
            "unexplained_count": unexplained,
            **details,
        }
        log.info("reconciliation", extra=result)
        if not explainable:
            raise RuntimeError(f"Unexplained warehouse rows: {result}")
        return result
