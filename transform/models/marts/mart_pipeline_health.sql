{{ config(materialized='table') }}

select
    now() as snapshot_at,
    (select max(replay_event_time) from {{ ref('fct_lab_event') }}) as last_replay_event_time,
    (select max(ingested_at) from {{ ref('fct_lab_event') }}) as last_ingested_at,
    (select max(warehouse_available_at) from {{ ref('fct_lab_event') }}) as last_warehouse_available_at,
    (select watermark_ts from {{ source('ops', 'pipeline_watermark') }} where watermark_name = 'marts_built_at')
        as last_mart_build_at,
    extract(epoch from (
        now() - coalesce(
            (select max(warehouse_available_at) from {{ ref('fct_lab_event') }}),
            now()
        )
    )) as freshness_lag_seconds,
    (
        select percentile_cont(0.95) within group (
            order by extract(epoch from (warehouse_available_at - replay_event_time))
        )
        from {{ source('ops', 'event_latency') }}
        where warehouse_available_at >= replay_event_time
    ) as p95_event_to_warehouse_seconds,
    (
        select percentile_cont(0.95) within group (
            order by extract(epoch from (mart_available_at - replay_event_time))
        )
        from {{ source('ops', 'event_latency') }}
        where mart_available_at is not null
          and mart_available_at >= replay_event_time
    ) as p95_event_to_mart_seconds,
    (select count(*) from {{ source('mimic_raw', 'stream_inbox') }} where processed_at is null)
        as inbox_backlog,
    (select count(*) from {{ source('ops', 'ingest_run') }} where status = 'failed') as failed_runs,
    (select max(started_at) from {{ source('ops', 'ingest_run') }} where status = 'success')
        as last_success_run_at
