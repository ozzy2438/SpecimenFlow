# Production readiness

This is a demo-sized estate with production-standard controls. It is ready for a laboratory operations team to take over and point at a private warehouse. It is not a 24×7 multi-AZ clinical production deployment.

## What is in place

| Area | Status |
| --- | --- |
| Idempotent loads | `ON CONFLICT DO NOTHING` / upsert on `labevent_id` |
| Duplicate input | Fixture + evidence replay the file twice; business key count stays unique |
| Late events | Same upsert; `source_event_time` unchanged |
| Malformed records | Critical quarantine; excluded from facts/marts |
| Missing relationships | Null `hadm_id` allowed; unknown location/service hashed to `UNKNOWN` |
| Retry / backoff | Tenacity on DB, S3, Kinesis; Airflow 3× exponential |
| Restart | Inbox `processed_at` + SKIP LOCKED; duplicate `labevent_id` is first-write-wins (`ON CONFLICT DO NOTHING`) |
| Structured logs | JSON to stdout; secrets not in log fields |
| Secrets | `.env` / Secrets Manager; nothing committed |
| Least privilege IAM | Lambda and pipeline roles scoped in Terraform |
| dbt tests | unique/not_null, accepted_values, critical-DQ-not-in-facts |
| Pytest | unit + integration against Postgres |
| CI | ruff, pytest, dbt, Docker image builds. Integration tests use `warehouse_test` so they cannot wipe operator data. |
| SQL optimisation | `EXPLAIN ANALYZE` before/after covering index under `evidence/sql/` |
| Dashboards | Four Metabase boards live at http://localhost:3000; 11/11 catalog SQL and 11/11 Metabase API queries against 107,727 demo events |

## What is explicitly out of scope

- Spark, Kubernetes, LLM/ML features, extra AWS services
- Full MIMIC-IV v3.1 (credentialed)
- Multi-AZ RDS, NAT Gateways, private API ingress
- Customer-managed KMS CMKs (AWS-managed keys used where encryption is on)

## Residual risk

- Compose Airflow uses a **local-only** Fernet key. Rotate before any shared environment.
- Default warehouse password is for local Docker. Replace via env / Secrets Manager.
- Root AWS user should not be the long-term operator; assume the pipeline role.
- RDS, if enabled, is a single `db.t4g.micro` with a 1-day backup window.

## Go-live checklist for a real lab

1. Move Terraform state to a locked S3 backend.
2. Turn on RDS (or another private Postgres) on a private subnet with SSM/bastion, not `0.0.0.0/0`.
3. Replace the Airflow Fernet key and Metabase admin password.
4. Point Metabase at the private warehouse; disable tracking.
5. Keep raw landing immutable; do not grant `s3:DeleteObject` on `raw/`.
6. Re-run `specimenflow evidence` in that environment and attach `evidence/latest.md`.

## Measured gates (2026-08-24 demo run)

Source: `evidence/latest.md` — MIMIC-IV Demo v2.2, 107,727 lab events, duplicate replay, consumer restart.

| Gate | Target | Measured |
| --- | --- | --- |
| Duplicate business records | 0 | 0 |
| Reconciliation explainable | true | true |
| Unexplained rows | 0 | 0 |
| Critical DQ in marts | 0 | 0 |
| P95 event → dashboard | < 300 s | 239.6 s |
| Dashboard TAT query | < 3 s | 26.2 ms |
| Live / DQ / health queries | < 3 s | 0.7 / 0.4 / 0.3 ms |
| Unexplained loss after retry | 0 | 0 |

