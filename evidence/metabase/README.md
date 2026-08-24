Dashboard SQL catalog was exported by `specimenflow setup-metabase --catalog-only` and every catalog query was executed against the warehouse (`specimenflow verify-dashboards`). See `query_verification.json` (11/11 queries ok). Those timings are fixture-sized; full-demo dashboard timings remain in `evidence/latest.json`.

Live Metabase UI: Docker image pull may fail in this environment if the macOS keychain cannot be unlocked. Recreate the four boards with `docker compose up -d metabase` then `specimenflow setup-metabase` when Docker Hub auth works.

Browser screenshots were not captured in this session.
