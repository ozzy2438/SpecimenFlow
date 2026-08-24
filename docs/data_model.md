# Data model

Grain: one laboratory measurement (`labevent_id`) from MIMIC-IV Demo `hosp.labevents`.

## Source tables (raw)

| Table | Grain | Notes |
| --- | --- | --- |
| `raw.mimic_labevents` | `labevent_id` | Idempotent COPY from the gzip extract |
| `raw.mimic_d_labitems` | `itemid` | Test dictionary |
| `raw.mimic_admissions` | `hadm_id` | Encounters |
| `raw.mimic_transfers` | `transfer_id` | Care unit / location |
| `raw.mimic_services` | `(hadm_id, transfertime, curr_service)` | Service |
| `raw.mimic_patients` | `subject_id` | Loaded, not required on lab marts |
| `raw.stream_inbox` | `inbox_id` | Local equivalent of a Kinesis iterator |
| `raw.stream_lab_events` | `labevent_id` | Typed stream landing with clocks |
| `ops.s3_object_ingest` | `s3_key` | Idempotent load of Lambda JSONL objects |

## Dimensions (`warehouse.*`)

- `dim_encounter` — hospital admission
- `dim_specimen` — `specimen_id` with first/last result times
- `dim_test` — `itemid`, label, fluid, category
- `dim_location` — care unit (`md5(careunit)`)
- `dim_service` — hospital service
- `dim_priority` — STAT / ROUTINE / UNKNOWN plus SLA minutes

## Fact

`warehouse.fct_lab_event` — one row per `labevent_id` after **critical** quarantine is excluded. Includes TAT minutes (`storetime - charttime`), SLA flags, and all four clocks.

Missing admissions (null `hadm_id`) are allowed: many MIMIC labs are not linked to an inpatient encounter. Missing test dictionary rows are left-joined (test_key still populated from `itemid`).

## Marts (`marts.*`)

| Mart | Grain | Used by |
| --- | --- | --- |
| `mart_lab_turnaround` | day × test × priority × location | TAT & bottleneck dashboard |
| `mart_live_operations` | 1-row snapshot of the replay window | Live operations |
| `mart_data_quality` | 1-row control metrics | DQ control centre |
| `mart_pipeline_health` | 1-row freshness / lag / backlog | Operational analytics |

## Ops

`ops.ingest_run`, `ops.load_audit`, `ops.quarantine_lab_event`, `ops.reconciliation`, `ops.event_latency`, `ops.pipeline_watermark`.

SLA defaults: STAT 60 minutes, ROUTINE 240 minutes.
