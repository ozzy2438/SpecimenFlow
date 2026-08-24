# SpecimenFlow evidence

Generated at `2026-08-24T08:23:25.037651+00:00`.

These numbers were measured by `specimenflow evidence`. They are not estimates.

## Control metrics

| Metric | Value | Target |
| --- | --- | --- |
| Duplicate business records | 0 | 0 |
| Unexplained source→warehouse rows | 0 | 0 |
| Reconciliation explainable | True | true |
| Critical DQ rows in marts | 0 | 0 |
| P95 event → dashboard (seconds) | 239.60718450000002 | < 300 |
| Source labevent count | 107727 | n/a |
| Stream/fact counts | 107727 / 107727 | n/a |

## Dashboard query timings

```json
{
  "tat_percentiles": {
    "ms": 26.176,
    "row_count": 1,
    "sql": "SELECT percentile_cont(0.50) WITHIN GROUP (ORDER BY tat_minutes) AS p50, percentile_cont(0.90) WITHIN GROUP (ORDER BY tat_minutes) AS p90, percentile_cont(0.95) WITHIN GROUP (ORDER BY tat_minutes) AS p95, count(*) AS n FROM warehouse.fct_lab_event WHERE tat_minutes IS NOT NULL"
  },
  "live_ops": {
    "ms": 0.715,
    "row_count": 1,
    "sql": "SELECT * FROM marts.mart_live_operations"
  },
  "dq_control": {
    "ms": 0.35,
    "row_count": 1,
    "sql": "SELECT * FROM marts.mart_data_quality"
  },
  "pipeline_health": {
    "ms": 0.321,
    "row_count": 1,
    "sql": "SELECT * FROM marts.mart_pipeline_health"
  }
}
```

## Reconciliation details

```json
{
  "explainable": true,
  "unexplained_count": 0,
  "source_count": 107727,
  "stream_count": 107727,
  "quarantine_critical_distinct": 0,
  "not_replayed": 0,
  "extra_facts": 0,
  "duplicate_fact_ids": 0,
  "identity": 0
}
```

## dbt test exit code

`0`
