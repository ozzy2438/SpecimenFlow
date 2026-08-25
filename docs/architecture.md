# Architecture

SpecimenFlow is a laboratory operations data platform. Clinical timestamps from MIMIC-IV Demo are never rewritten. Replay only adds operational clocks.

![SpecimenFlow architecture](architecture.svg)

```mermaid
flowchart LR
  subgraph source [Public source]
    MIMIC["MIMIC-IV Demo v2.2<br/>labevents + dictionaries"]
  end

  subgraph land [Immutable landing]
    Disk["data/raw/"]
    S3raw["S3 raw/"]
  end

  subgraph replay [Near-real-time replay]
    Kinesis["Kinesis lab-events"]
    Lambda["Lambda ingest"]
    Inbox["raw.stream_inbox"]
    S3stream["S3 stream/ + quarantine/"]
  end

  subgraph warehouse [PostgreSQL warehouse]
    Raw["raw.mimic_*"]
    Stream["raw.stream_lab_events"]
    Quarantine["ops.quarantine_lab_event"]
    Latency["ops.event_latency"]
    Dbt["dbt dims / fct / marts"]
  end

  subgraph serve [Serving]
    MB["Metabase dashboards"]
    CW["CloudWatch"]
  end

  MIMIC --> Disk
  MIMIC --> S3raw
  Disk --> Raw
  S3raw --> Raw
  Raw --> Kinesis
  Raw --> Inbox
  Kinesis --> Lambda
  Lambda --> S3stream
  Inbox --> Stream
  S3stream --> Stream
  Stream --> Quarantine
  Stream --> Latency
  Stream --> Dbt
  Dbt --> MB
  Lambda --> CW
```

## Clocks

| Column | Meaning | Mutated by replay? |
| --- | --- | --- |
| `source_event_time` | MIMIC `charttime` | No |
| `charttime` / `storetime` | Clinical result times | No |
| `replay_event_time` | When the event was emitted onto the stream/inbox | Yes (platform clock) |
| `ingested_at` | When the consumer accepted the payload | Yes |
| `warehouse_available_at` | When the typed row landed in `raw.stream_lab_events` | Yes |
| `mart_available_at` | When dbt marts were built for that event | Yes |

## AWS vs local

| Concern | Local (Docker Compose) | AWS `ap-southeast-2` |
| --- | --- | --- |
| Raw landing | `data/raw/` | S3 bucket (versioned, encrypted, no public access) |
| Replay transport | `raw.stream_inbox` then `specimenflow consume` | Kinesis (1 shard) → Lambda → S3 `stream/lab-events/` → `specimenflow consume` |
| Warehouse | Postgres 16 in Compose | Same image locally. Optional `db.t4g.micro` RDS (`enable_rds=true`) |
| Orchestration | Airflow LocalExecutor | Same DAGs; they call the Python package |
| Serving | Metabase | Same; points at the warehouse |
| Secrets | `.env` (not committed) | Secrets Manager |
| Images | local tags | ECR repository |
| Monitoring | warehouse `ops.*` marts | CloudWatch metrics + alarms |

RDS is **off by default**. A public `db.t4g.micro` in ap-southeast-2 is a small demo footprint (~USD 12–15/month plus storage) but still an always-on charge. The Compose warehouse is what evidence runs use. Terraform can point the secret at RDS later without rewriting the pipeline.

NAT Gateways, extra VPC interface endpoints, Spark, Kubernetes, and extra AWS services are intentionally absent.

## Least privilege

- Lambda role: Kinesis read, `s3:PutObject` on `stream/*` and `quarantine/*`, CloudWatch metrics in namespace `SpecimenFlow`, log streams.
- Pipeline role: S3 get/put (no delete on raw), Kinesis put, Secrets Manager get.
- Raw bucket policy denies non-TLS. Versioning is on so landing is append-only in practice.

## Failure behaviour

See the README production table. Airflow retries three times with exponential backoff. The inbox consumer uses `FOR UPDATE SKIP LOCKED` so two workers cannot double-process the same payload.
