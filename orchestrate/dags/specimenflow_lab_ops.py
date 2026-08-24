"""SpecimenFlow laboratory operations DAG.

Tasks call the same Python package used by `specimenflow run-all`, so Airflow is
orchestration only — not a second implementation.
"""

from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

sys.path.insert(0, os.environ.get("PYTHONPATH", "/opt/airflow/src"))

default_args = {
    "owner": "specimenflow",
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
}


def _migrate():
    from argparse import Namespace

    from specimenflow.cli import cmd_migrate

    rc = cmd_migrate(Namespace())
    if rc:
        raise RuntimeError("migrate failed")


def _load():
    from argparse import Namespace

    from specimenflow.cli import cmd_load_raw

    rc = cmd_load_raw(Namespace(source=os.environ.get("MIMIC_SOURCE", "demo")))
    if rc:
        raise RuntimeError("load-raw failed")


def _replay():
    from argparse import Namespace

    from specimenflow.cli import cmd_replay

    rc = cmd_replay(Namespace())
    if rc:
        raise RuntimeError("replay failed")


def _consume():
    from argparse import Namespace

    from specimenflow.cli import cmd_consume

    rc = cmd_consume(Namespace())
    if rc:
        raise RuntimeError("consume failed")


def _mark_marts():
    from specimenflow.db import connection
    from specimenflow.replay.consumer import mark_marts_available

    with connection() as conn:
        mark_marts_available(conn)


def _reconcile():
    from argparse import Namespace

    from specimenflow.cli import cmd_reconcile

    rc = cmd_reconcile(Namespace())
    if rc:
        raise RuntimeError("reconcile failed")


with DAG(
    dag_id="specimenflow_lab_ops",
    description="MIMIC-IV Demo lab events → warehouse marts",
    start_date=datetime(2026, 8, 1),
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["specimenflow", "lab", "mimic"],
) as dag:
    migrate = PythonOperator(task_id="migrate", python_callable=_migrate)
    load_raw = PythonOperator(task_id="load_raw", python_callable=_load)
    replay = PythonOperator(task_id="replay_lab_events", python_callable=_replay)
    consume = PythonOperator(task_id="consume_stream", python_callable=_consume)
    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="dbt run --project-dir /opt/airflow/transform --profiles-dir /opt/airflow/transform",
        retries=2,
    )
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="dbt test --project-dir /opt/airflow/transform --profiles-dir /opt/airflow/transform",
        retries=1,
    )
    mark_marts = PythonOperator(task_id="mark_marts_available", python_callable=_mark_marts)
    reconcile = PythonOperator(task_id="reconcile", python_callable=_reconcile)

    migrate >> load_raw >> replay >> consume >> dbt_run >> mark_marts >> dbt_test >> reconcile
