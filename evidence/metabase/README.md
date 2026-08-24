# Metabase evidence

Four dashboards were created in a running Metabase (`metabase/metabase:v0.51.2`) against the local warehouse (MIMIC-IV Demo v2.2, 107,727 lab events).

- UI: http://localhost:3000 — `admin@specimenflow.local` / `SpecimenFlowAdmin1`
- Catalog: `analytics/metabase/dashboards.json`
- Warehouse SQL: `query_verification.json` (11/11 ok on the full demo)
- Live Metabase API: `live_api_queries.json` (11/11 card queries returned rows, no errors)

If `docker compose pull` fails with a locked macOS keychain, use `scripts/docker_engine_pull.sh` (Engine API, no credsStore).
