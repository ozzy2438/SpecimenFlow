"""Command-line entrypoint used by operators, Airflow, Make, and CI."""

from __future__ import annotations

import argparse
import json
import sys
import uuid

from specimenflow.config import get_settings
from specimenflow.db import apply_ddl, connection
from specimenflow.dbt_runner import run_dbt
from specimenflow.etl.load_raw import load_raw_dir
from specimenflow.etl.reconcile import reconcile_labevents
from specimenflow.ingest.download import download_demo
from specimenflow.ingest.land import land_files
from specimenflow.logging import configure_logging, get_logger
from specimenflow.paths import source_dir
from specimenflow.replay.consumer import consume_stream, mark_marts_available
from specimenflow.replay.producer import replay_labevents

log = get_logger("specimenflow.cli")


def cmd_migrate(_args: argparse.Namespace) -> int:
    with connection() as conn:
        apply_ddl(conn)
    log.info("migrate_ok")
    return 0


def _ensure_run(conn, source: str, source_uri: str) -> uuid.UUID:
    run_id = uuid.uuid4()
    settings = get_settings()
    conn.execute(
        """
        INSERT INTO ops.ingest_run (run_id, source_name, source_uri, replay_mode, status)
        VALUES (%s, %s, %s, %s, 'running')
        """,
        (str(run_id), source, source_uri, settings.replay_mode),
    )
    return run_id


def _finish_run(conn, run_id: uuid.UUID, status: str, notes: str | None = None) -> None:
    conn.execute(
        """
        UPDATE ops.ingest_run
           SET finished_at = now(), status = %s, notes = %s
         WHERE run_id = %s
        """,
        (status, notes, str(run_id)),
    )


def cmd_bootstrap(args: argparse.Namespace) -> int:
    settings = get_settings()
    src = source_dir(args.source)
    if args.source == "demo":
        src = download_demo(settings)
    src.mkdir(parents=True, exist_ok=True)
    with connection() as conn:
        apply_ddl(conn)
    land_meta = land_files(src, settings)
    print(json.dumps({"source": str(src), "landed": land_meta}, indent=2, default=str))
    return 0


def cmd_load_raw(args: argparse.Namespace) -> int:
    src = source_dir(args.source)
    if args.source == "demo" and not (src / "labevents.csv.gz").exists() and not (src / "labevents.csv").exists():
        download_demo()
        src = source_dir("demo")
    with connection() as conn:
        apply_ddl(conn)
        run_id = _ensure_run(conn, f"load-raw:{args.source}", str(src))
        counts = load_raw_dir(conn, src, run_id)
        _finish_run(conn, run_id, "success", json.dumps(counts))
    print(json.dumps({"run_id": str(run_id), "counts": counts}, indent=2))
    return 0


def cmd_land(args: argparse.Namespace) -> int:
    src = source_dir(args.source)
    if args.source == "demo" and not list(src.glob("labevents.csv*")):
        src = download_demo()
    meta = land_files(src)
    print(json.dumps(meta, indent=2, default=str))
    return 0


def cmd_replay(_args: argparse.Namespace) -> int:
    with connection() as conn:
        apply_ddl(conn)
        run_id = _ensure_run(conn, "replay", get_settings().replay_mode)
        emitted = replay_labevents(conn, run_id)
        _finish_run(conn, run_id, "success", json.dumps({"emitted": emitted}))
    print(json.dumps({"run_id": str(run_id), "emitted": emitted}))
    return 0


def cmd_consume(_args: argparse.Namespace) -> int:
    with connection() as conn:
        apply_ddl(conn)
        run_id = _ensure_run(conn, "consume", "inbox")
        stats = consume_stream(conn, run_id)
        _finish_run(conn, run_id, "success", json.dumps(stats, default=str))
    print(json.dumps({"run_id": str(run_id), **stats}))
    return 0


def cmd_reconcile(_args: argparse.Namespace) -> int:
    with connection() as conn:
        run_id = _ensure_run(conn, "reconcile", "warehouse")
        result = reconcile_labevents(conn, run_id)
        _finish_run(conn, run_id, "success" if result["explainable"] else "failed")
    print(json.dumps(result, indent=2, default=str))
    return 0


def cmd_run_all(args: argparse.Namespace) -> int:
    settings = get_settings()
    src = source_dir(args.source)
    if args.source == "demo" and not list(src.glob("labevents.csv*")):
        src = download_demo(settings)
    with connection() as conn:
        apply_ddl(conn)
        run_id = _ensure_run(conn, f"run-all:{args.source}", str(src))
        try:
            land_files(src, settings)
            counts = load_raw_dir(conn, src, run_id)
            emitted = replay_labevents(conn, run_id, settings)
            stats = consume_stream(conn, run_id, settings)
            conn.commit()
        except Exception as exc:
            _finish_run(conn, run_id, "failed", str(exc))
            raise
    dbt_run = run_dbt("run")
    if dbt_run.returncode != 0:
        return dbt_run.returncode
    dbt_test = run_dbt("test")
    with connection() as conn:
        mark_marts_available(conn)
        recon = reconcile_labevents(conn, run_id)
        _finish_run(
            conn,
            run_id,
            "success" if recon["explainable"] and dbt_test.returncode == 0 else "partial",
            json.dumps({"raw": counts, "emitted": emitted, "consume": stats, "recon": recon}, default=str),
        )
    print(
        json.dumps(
            {
                "run_id": str(run_id),
                "raw": counts,
                "emitted": emitted,
                "consume": stats,
                "reconciliation": recon,
                "dbt_test_exit": dbt_test.returncode,
            },
            indent=2,
            default=str,
        )
    )
    return 0 if recon["explainable"] and dbt_test.returncode == 0 else 1


def cmd_evidence(args: argparse.Namespace) -> int:
    from specimenflow.evidence import run_evidence

    path = run_evidence(args.source)
    print(path)
    return 0


def cmd_optimize_sql(_args: argparse.Namespace) -> int:
    from specimenflow.optimize_sql import run_optimize

    print(run_optimize())
    return 0


def cmd_setup_metabase(args: argparse.Namespace) -> int:
    from specimenflow.metabase_setup import export_dashboard_catalog, setup_metabase

    catalog = export_dashboard_catalog()
    if getattr(args, "catalog_only", False):
        print(json.dumps({"catalog": str(catalog)}))
        return 0
    print(json.dumps(setup_metabase(), indent=2, default=str))
    return 0


def cmd_verify_dashboards(_args: argparse.Namespace) -> int:
    from specimenflow.metabase_setup import export_dashboard_catalog, verify_dashboard_sql

    export_dashboard_catalog()
    summary = verify_dashboard_sql()
    print(json.dumps(summary, indent=2, default=str))
    return 0 if summary.get("ok") else 1


def cmd_dbt(args: argparse.Namespace) -> int:
    extra = list(args.args or [])
    return run_dbt(args.dbt_command, *extra).returncode


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="specimenflow")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("migrate").set_defaults(func=cmd_migrate)

    boot = sub.add_parser("bootstrap")
    boot.add_argument("--source", default="demo", choices=["demo", "fixtures"])
    boot.set_defaults(func=cmd_bootstrap)

    land = sub.add_parser("land")
    land.add_argument("--source", default="demo")
    land.set_defaults(func=cmd_land)

    load = sub.add_parser("load-raw")
    load.add_argument("--source", default="demo")
    load.set_defaults(func=cmd_load_raw)

    sub.add_parser("replay").set_defaults(func=cmd_replay)
    sub.add_parser("consume").set_defaults(func=cmd_consume)
    sub.add_parser("reconcile").set_defaults(func=cmd_reconcile)

    run_all = sub.add_parser("run-all")
    run_all.add_argument("--source", default="demo")
    run_all.set_defaults(func=cmd_run_all)

    evidence = sub.add_parser("evidence")
    evidence.add_argument("--source", default="demo")
    evidence.set_defaults(func=cmd_evidence)

    sub.add_parser("optimize-sql").set_defaults(func=cmd_optimize_sql)
    mb = sub.add_parser("setup-metabase")
    mb.add_argument("--catalog-only", action="store_true")
    mb.set_defaults(func=cmd_setup_metabase)

    sub.add_parser("verify-dashboards").set_defaults(func=cmd_verify_dashboards)

    dbt = sub.add_parser("dbt")
    dbt.add_argument("dbt_command")
    dbt.add_argument("args", nargs=argparse.REMAINDER)
    dbt.set_defaults(func=cmd_dbt)
    return parser


def main(argv: list[str] | None = None) -> int:
    settings = get_settings()
    configure_logging(settings.log_level)
    args = build_parser().parse_args(argv)
    try:
        return args.func(args)
    except Exception as exc:  # noqa: BLE001
        log.exception("cli_failed", extra={"error": str(exc)})
        return 1


if __name__ == "__main__":
    sys.exit(main())
