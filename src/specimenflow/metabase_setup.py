"""Create Metabase admin, warehouse connection, questions, and four dashboards via API."""

from __future__ import annotations

import json
import time
from pathlib import Path

import httpx
from tenacity import retry, stop_after_attempt, wait_exponential_jitter

from specimenflow.config import get_settings
from specimenflow.logging import get_logger

log = get_logger(__name__)
ROOT = Path(__file__).resolve().parents[2]
EXPORT_PATH = ROOT / "analytics" / "metabase" / "dashboards.json"

DASHBOARD_META = {
    "Live Laboratory Operations": "STAT/routine workload, SLA-at-risk, and in-window volume.",
    "Turnaround & Bottleneck Analysis": "P50/P90/P95 TAT and SLA breaches by test.",
    "Data Quality Control Centre": "Rejected records, reconciliation, critical DQ in marts.",
    "Operational Self-Service Analytics": "Pipeline freshness, test volume, TAT mart for analysts.",
}

QUESTIONS = [
    {
        "name": "P50/P90/P95 TAT by priority",
        "dashboard": "Turnaround & Bottleneck Analysis",
        "sql": """
            SELECT priority_code,
                   percentile_cont(0.50) WITHIN GROUP (ORDER BY tat_minutes) AS p50,
                   percentile_cont(0.90) WITHIN GROUP (ORDER BY tat_minutes) AS p90,
                   percentile_cont(0.95) WITHIN GROUP (ORDER BY tat_minutes) AS p95,
                   count(*) AS results
            FROM warehouse.fct_lab_event
            WHERE tat_minutes IS NOT NULL
            GROUP BY 1
            ORDER BY 1
        """,
        "display": "bar",
        "size_x": 12,
        "size_y": 6,
        "col": 0,
        "row": 0,
    },
    {
        "name": "SLA breaches by test",
        "dashboard": "Turnaround & Bottleneck Analysis",
        "sql": """
            SELECT t.test_label, count(*) FILTER (WHERE f.sla_breached) AS sla_breaches,
                   count(*) AS results
            FROM warehouse.fct_lab_event f
            JOIN warehouse.dim_test t ON t.test_key = f.test_key
            GROUP BY 1
            ORDER BY sla_breaches DESC
            LIMIT 20
        """,
        "display": "table",
        "size_x": 24,
        "size_y": 6,
        "col": 0,
        "row": 6,
    },
    {
        "name": "Live laboratory operations",
        "dashboard": "Live Laboratory Operations",
        "sql": "SELECT * FROM marts.mart_live_operations",
        "display": "table",
        "size_x": 24,
        "size_y": 6,
        "col": 0,
        "row": 0,
    },
    {
        "name": "STAT vs ROUTINE workload",
        "dashboard": "Live Laboratory Operations",
        "sql": """
            SELECT priority_code, count(*) AS events,
                   count(distinct specimen_key) AS specimens
            FROM warehouse.fct_lab_event
            WHERE replay_event_time >= now() - interval '60 minutes'
            GROUP BY 1
        """,
        "display": "pie",
        "size_x": 12,
        "size_y": 6,
        "col": 0,
        "row": 6,
    },
    {
        "name": "SLA at risk",
        "dashboard": "Live Laboratory Operations",
        "sql": """
            SELECT sla_at_risk_count, sla_breached_count, events_in_window
            FROM marts.mart_live_operations
        """,
        "display": "scalar",
        "size_x": 12,
        "size_y": 6,
        "col": 12,
        "row": 6,
    },
    {
        "name": "Data quality control centre",
        "dashboard": "Data Quality Control Centre",
        "sql": "SELECT * FROM marts.mart_data_quality",
        "display": "table",
        "size_x": 24,
        "size_y": 6,
        "col": 0,
        "row": 0,
    },
    {
        "name": "Rejected / quarantined records",
        "dashboard": "Data Quality Control Centre",
        "sql": """
            SELECT severity, reason_code, count(*) AS records
            FROM ops.quarantine_lab_event
            GROUP BY 1, 2
            ORDER BY records DESC
        """,
        "display": "bar",
        "size_x": 12,
        "size_y": 6,
        "col": 0,
        "row": 6,
    },
    {
        "name": "Reconciliation status",
        "dashboard": "Data Quality Control Centre",
        "sql": """
            SELECT created_at, source_count, fact_count, unexplained_count, explainable
            FROM ops.reconciliation
            ORDER BY created_at DESC
            LIMIT 20
        """,
        "display": "table",
        "size_x": 12,
        "size_y": 6,
        "col": 12,
        "row": 6,
    },
    {
        "name": "Pipeline freshness",
        "dashboard": "Operational Self-Service Analytics",
        "sql": "SELECT * FROM marts.mart_pipeline_health",
        "display": "table",
        "size_x": 24,
        "size_y": 6,
        "col": 0,
        "row": 0,
    },
    {
        "name": "Test volume by day",
        "dashboard": "Operational Self-Service Analytics",
        "sql": """
            SELECT activity_day, sum(result_count) AS tests
            FROM marts.mart_lab_turnaround
            GROUP BY 1
            ORDER BY 1
        """,
        "display": "line",
        "size_x": 12,
        "size_y": 6,
        "col": 0,
        "row": 6,
    },
    {
        "name": "Self-service TAT mart",
        "dashboard": "Operational Self-Service Analytics",
        "sql": """
            SELECT activity_day, test_label, priority_code, result_count,
                   p50_tat_minutes, p90_tat_minutes, p95_tat_minutes, sla_breach_rate
            FROM marts.mart_lab_turnaround
            ORDER BY activity_day DESC, result_count DESC
            LIMIT 500
        """,
        "display": "table",
        "size_x": 12,
        "size_y": 8,
        "col": 12,
        "row": 6,
    },
]


@retry(stop=stop_after_attempt(20), wait=wait_exponential_jitter(initial=1, max=8))
def _wait_health(base: str) -> None:
    r = httpx.get(f"{base}/api/health", timeout=5)
    r.raise_for_status()
    body = r.json()
    if body.get("status") not in {None, "ok"} and "status" in body:
        if body["status"] != "ok":
            raise RuntimeError(body)


def setup_metabase() -> dict:
    export_dashboard_catalog()
    cfg = get_settings()
    base = cfg.metabase_url.rstrip("/")
    _wait_health(base)
    session = httpx.Client(base_url=base, timeout=30)
    token = _ensure_admin(session, cfg)
    session.headers["X-Metabase-Session"] = token
    db_id = _ensure_database(session, cfg)
    collection_id = _ensure_collection(session, "SpecimenFlow")
    cards = {}
    dashboards = {name: _ensure_dashboard(session, name, collection_id) for name in {
        q["dashboard"] for q in QUESTIONS
    }}
    for spec in QUESTIONS:
        card_id = _ensure_card(session, spec, db_id, collection_id)
        cards[spec["name"]] = card_id
        _add_card_to_dashboard(session, dashboards[spec["dashboard"]], card_id, spec)
    export = {
        "database_id": db_id,
        "collection_id": collection_id,
        "dashboards": dashboards,
        "cards": cards,
        "questions": QUESTIONS,
    }
    EXPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    live_path = EXPORT_PATH.parent / "metabase_live.json"
    live_path.write_text(json.dumps(export, indent=2, default=str))
    export_dashboard_catalog()
    log.info("metabase_ready", extra={"dashboards": dashboards, "live": str(live_path)})
    return export


def _ensure_admin(session: httpx.Client, cfg) -> str:
    props = session.get("/api/session/properties").json()
    setup_token = props.get("setup-token")
    if setup_token:
        payload = {
            "token": setup_token,
            "user": {
                "first_name": "Specimen",
                "last_name": "Flow",
                "email": cfg.metabase_admin_email,
                "password": cfg.metabase_admin_password,
                "site_name": "SpecimenFlow",
            },
            "prefs": {"site_name": "SpecimenFlow", "site_locale": "en", "allow_tracking": False},
        }
        r = session.post("/api/setup", json=payload)
        r.raise_for_status()
        return r.json()["id"]
    r = session.post(
        "/api/session",
        json={"username": cfg.metabase_admin_email, "password": cfg.metabase_admin_password},
    )
    r.raise_for_status()
    return r.json()["id"]


def _ensure_database(session: httpx.Client, cfg) -> int:
    existing = session.get("/api/database").json()
    data = existing.get("data", existing) if isinstance(existing, dict) else existing
    for db in data:
        if db.get("name") == "SpecimenFlow Warehouse":
            return db["id"]
    r = session.post(
        "/api/database",
        json={
            "engine": "postgres",
            "name": "SpecimenFlow Warehouse",
            "details": {
                "host": cfg.metabase_warehouse_host,
                "port": cfg.metabase_warehouse_port,
                "dbname": cfg.postgres_db,
                "user": cfg.postgres_user,
                "password": cfg.postgres_password,
                "ssl": False,
            },
            "is_full_sync": True,
            "auto_run_queries": True,
        },
    )
    r.raise_for_status()
    return r.json()["id"]


def _ensure_collection(session: httpx.Client, name: str) -> int:
    cols = session.get("/api/collection").json()
    for col in cols:
        if col.get("name") == name:
            return col["id"]
    r = session.post("/api/collection", json={"name": name, "color": "#509EE3"})
    r.raise_for_status()
    return r.json()["id"]


def _ensure_dashboard(session: httpx.Client, name: str, collection_id: int) -> int:
    description = DASHBOARD_META.get(name, "")
    r = session.get("/api/dashboard")
    r.raise_for_status()
    for dash in r.json():
        if dash.get("name") == name:
            if description and dash.get("description") != description:
                session.put(
                    f"/api/dashboard/{dash['id']}",
                    json={"name": name, "description": description, "collection_id": collection_id},
                )
            return dash["id"]
    r = session.post(
        "/api/dashboard",
        json={"name": name, "description": description, "collection_id": collection_id},
    )
    r.raise_for_status()
    return r.json()["id"]


def _ensure_card(session: httpx.Client, spec: dict, db_id: int, collection_id: int) -> int:
    r = session.get("/api/card")
    r.raise_for_status()
    for card in r.json():
        if card.get("name") == spec["name"]:
            return card["id"]
    payload = {
        "name": spec["name"],
        "dataset_query": {
            "type": "native",
            "native": {"query": spec["sql"]},
            "database": db_id,
        },
        "display": spec["display"],
        "visualization_settings": {},
        "collection_id": collection_id,
    }
    r = session.post("/api/card", json=payload)
    r.raise_for_status()
    return r.json()["id"]


def _add_card_to_dashboard(session: httpx.Client, dashboard_id: int, card_id: int, spec: dict) -> None:
    dash = session.get(f"/api/dashboard/{dashboard_id}").json()
    dashcards = list(dash.get("dashcards") or dash.get("ordered_cards") or [])
    existing = {d.get("card_id") or (d.get("card") or {}).get("id") for d in dashcards}
    if card_id in existing:
        return
    new_card = {
        "id": -1 * (len(dashcards) + 1),
        "card_id": card_id,
        "row": int(spec.get("row", 0)),
        "col": int(spec.get("col", 0)),
        "size_x": int(spec.get("size_x", 12)),
        "size_y": int(spec.get("size_y", 6)),
        "parameter_mappings": [],
        "visualization_settings": {},
    }
    payload = {
        "name": dash.get("name"),
        "description": dash.get("description") or DASHBOARD_META.get(dash.get("name"), ""),
        "parameters": dash.get("parameters") or [],
        "dashcards": dashcards + [new_card],
        "collection_id": dash.get("collection_id"),
    }
    r = session.put(f"/api/dashboard/{dashboard_id}", json=payload)
    if r.status_code >= 400:
        session.post(
            f"/api/dashboard/{dashboard_id}/cards",
            json={
                "cardId": card_id,
                "sizeX": new_card["size_x"],
                "sizeY": new_card["size_y"],
                "col": new_card["col"],
                "row": new_card["row"],
            },
        )
    time.sleep(0.05)


def export_dashboard_catalog() -> Path:
    """Write reproducible dashboard definitions (SQL + layout). Does not need Metabase running."""
    dashboards: dict[str, dict] = {}
    for spec in QUESTIONS:
        board = dashboards.setdefault(
            spec["dashboard"],
            {
                "name": spec["dashboard"],
                "description": DASHBOARD_META.get(spec["dashboard"], ""),
                "cards": [],
            },
        )
        board["cards"].append(
            {
                "name": spec["name"],
                "display": spec["display"],
                "sql": spec["sql"].strip(),
                "sizeX": spec.get("size_x", 12),
                "sizeY": spec.get("size_y", 6),
                "col": spec.get("col", 0),
                "row": spec.get("row", 0),
            }
        )
    payload = {
        "collection": "SpecimenFlow",
        "version": 1,
        "exported_at": None,
        "dashboards": list(dashboards.values()),
        "questions": [
            {"name": q["name"], "dashboard": q["dashboard"], "display": q["display"], "sql": q["sql"].strip()}
            for q in QUESTIONS
        ],
    }
    from datetime import UTC, datetime

    payload["exported_at"] = datetime.now(UTC).isoformat()
    EXPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    EXPORT_PATH.write_text(json.dumps(payload, indent=2))
    questions_path = EXPORT_PATH.parent / "native_questions.json"
    questions_path.write_text(json.dumps(payload["questions"], indent=2))
    log.info("metabase_catalog_written", extra={"path": str(EXPORT_PATH), "dashboards": list(dashboards)})
    return EXPORT_PATH


def verify_dashboard_sql(conn=None) -> dict:
    """Execute every catalog query against the warehouse. Records timings; does not invent metrics."""
    from specimenflow.db import connection as db_connection

    results = []
    owns = conn is None
    ctx = db_connection() if owns else None
    try:
        used = ctx.__enter__() if ctx else conn
        for spec in QUESTIONS:
            sql = spec["sql"].strip()
            t0 = time.perf_counter()
            entry: dict = {"name": spec["name"], "dashboard": spec["dashboard"], "sql": sql}
            try:
                with used.cursor() as cur:
                    cur.execute(sql)
                    rows = cur.fetchall()
                    cols = [d.name for d in cur.description]
                entry["ok"] = True
                entry["elapsed_ms"] = round((time.perf_counter() - t0) * 1000, 3)
                entry["row_count"] = len(rows)
                entry["columns"] = cols
            except Exception as exc:  # noqa: BLE001
                used.rollback()
                entry["ok"] = False
                entry["error"] = str(exc)
                entry["elapsed_ms"] = None
            results.append(entry)
    finally:
        if ctx is not None:
            ctx.__exit__(None, None, None)
    summary = {
        "ok": all(r.get("ok") for r in results),
        "query_count": len(results),
        "failed": [r["name"] for r in results if not r.get("ok")],
        "queries": results,
    }
    out = EXPORT_PATH.parent / "query_verification.json"
    out.write_text(json.dumps(summary, indent=2, default=str))
    evidence = ROOT / "evidence" / "metabase" / "query_verification.json"
    evidence.parent.mkdir(parents=True, exist_ok=True)
    evidence.write_text(json.dumps(summary, indent=2, default=str))
    return summary

