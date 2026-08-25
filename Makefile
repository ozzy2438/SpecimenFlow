PYTHON ?= python3.12
export DBT_PROFILES_DIR := $(CURDIR)/transform
export PYTHONPATH := $(CURDIR)/src
COMPOSE := docker compose

.PHONY: help venv install up down logs bootstrap lint test dbt-build evidence catalog sql-opt docker-build terraform-init

help:
	@echo "SpecimenFlow targets: venv install up down bootstrap test evidence docker-build"

venv:
	$(PYTHON) -m venv .venv
	.venv/bin/pip install -U pip
	.venv/bin/pip install -e ".[dev,transform,aws]"

install: venv

up:
	$(COMPOSE) up -d postgres
	@echo "Waiting for Postgres..."
	@$(COMPOSE) exec -T postgres pg_isready -U specimenflow -d warehouse || sleep 3

up-full:
	$(COMPOSE) up -d postgres metabase
	$(COMPOSE) up airflow-init
	$(COMPOSE) up -d airflow-webserver airflow-scheduler metabase

down:
	$(COMPOSE) down

logs:
	$(COMPOSE) logs -f postgres

bootstrap: up
	.venv/bin/specimenflow bootstrap --source demo
	.venv/bin/specimenflow run-all --source demo
	.venv/bin/specimenflow evidence --source demo

lint:
	.venv/bin/ruff check src tests orchestrate scripts analytics
	.venv/bin/ruff format --check src tests orchestrate scripts analytics

test:
	.venv/bin/pytest tests -m "not integration"
	.venv/bin/pytest tests -m integration

dbt-build:
	.venv/bin/dbt deps --project-dir transform
	.venv/bin/dbt seed --project-dir transform
	.venv/bin/dbt run --project-dir transform
	.venv/bin/dbt test --project-dir transform

evidence:
	.venv/bin/specimenflow evidence --source demo

catalog:
	.venv/bin/specimenflow setup-metabase --catalog-only
	.venv/bin/specimenflow verify-dashboards

sql-opt:
	.venv/bin/specimenflow optimize-sql

docker-build:
	docker build -t specimenflow-pipeline:local .

terraform-init:
	docker run --rm -v $(CURDIR)/infra/terraform:/workspace -w /workspace hashicorp/terraform:1.15.9 init
