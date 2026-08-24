{{ config(materialized='table') }}

with live as (
    select *
    from {{ ref('fct_lab_event') }}
    where replay_event_time >= now() - make_interval(mins => {{ var('live_window_minutes') }})
)

select
    now() as snapshot_at,
    count(*) as events_in_window,
    count(*) filter (where priority_code = 'STAT') as stat_count,
    count(*) filter (where priority_code = 'ROUTINE') as routine_count,
    count(*) filter (where sla_at_risk) as sla_at_risk_count,
    count(*) filter (where sla_breached) as sla_breached_count,
    count(distinct specimen_key) as specimen_count,
    count(distinct test_key) as test_count,
    avg(tat_minutes) as avg_tat_minutes,
    percentile_cont(0.95) within group (order by extract(epoch from (warehouse_available_at - replay_event_time)))
        as p95_warehouse_latency_seconds,
    min(replay_event_time) as first_replay_at,
    max(warehouse_available_at) as last_available_at
from live
