# Metabase evidence

Four dashboards were created in a running Metabase (`metabase/metabase:v0.51.2`) against the local warehouse (MIMIC-IV Demo v2.2, 107,727 lab events).

- UI: http://localhost:3000 — `admin@specimenflow.local` / `SpecimenFlowAdmin1`
- Catalog: `analytics/metabase/dashboards.json`
- Warehouse SQL: `query_verification.json` (11/11 ok on 2026-08-25 re-run; TAT query 783 ms, test-volume 556 ms, all under 3 s)
- Live Metabase API: four SpecimenFlow dashboards present (`live_dashboards.json`) plus Metabase's sample "E-commerce insights" board. `live_api_queries.json` (11/11 card queries on 2026-08-24).

If `docker compose pull` fails with a locked macOS keychain, use `scripts/docker_engine_pull.sh` (Engine API, no credsStore).
