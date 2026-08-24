{{ config(
    materialized='table',
    indexes=[{'columns': ['activity_day', 'test_key', 'priority_code', 'location_key']}]
) }}

select
    date_trunc('day', f.source_event_time)::date as activity_day,
    f.test_key,
    t.test_label,
    t.fluid,
    t.category,
    f.priority_code,
    f.location_key,
    loc.location_name,
    f.service_key,
    svc.service_code,
    count(*) as result_count,
    count(*) filter (where f.tat_minutes is not null) as resulted_count,
    avg(f.tat_minutes) as avg_tat_minutes,
    percentile_cont(0.50) within group (order by f.tat_minutes) as p50_tat_minutes,
    percentile_cont(0.90) within group (order by f.tat_minutes) as p90_tat_minutes,
    percentile_cont(0.95) within group (order by f.tat_minutes) as p95_tat_minutes,
    count(*) filter (where f.sla_breached) as sla_breach_count,
    avg(case when f.sla_breached then 1.0 else 0.0 end) as sla_breach_rate
from {{ ref('fct_lab_event') }} f
left join {{ ref('dim_test') }} t on t.test_key = f.test_key
left join {{ ref('dim_location') }} loc on loc.location_key = f.location_key
left join {{ ref('dim_service') }} svc on svc.service_key = f.service_key
group by 1, 2, 3, 4, 5, 6, 7, 8, 9, 10
