{{ config(
    materialized='table',
    indexes=[
        {'columns': ['labevent_id'], 'unique': True},
        {'columns': ['source_event_time']},
        {'columns': ['replay_event_time']},
        {'columns': ['test_key', 'priority_code']},
        {'columns': ['specimen_key']}
    ],
    post_hook=[
        "create index if not exists fct_lab_event_tat_cover_idx on {{ this }} (priority_code, test_key) include (tat_minutes) where tat_minutes is not null"
    ]
) }}

with events as (
    select * from {{ ref('stg_lab_events') }}
),
critical_ids as (
    select distinct labevent_id
    from {{ source('ops', 'quarantine_lab_event') }}
    where severity = 'critical'
      and labevent_id is not null
),
location_at_event as (
    select
        e.labevent_id,
        t.careunit,
        row_number() over (
            partition by e.labevent_id
            order by t.intime desc
        ) as rn
    from events e
    left join {{ ref('stg_transfers') }} t
        on t.hadm_id = e.hadm_id
       and e.charttime >= t.intime
       and (t.outtime is null or e.charttime < t.outtime)
),
service_at_event as (
    select
        e.labevent_id,
        s.curr_service,
        row_number() over (
            partition by e.labevent_id
            order by s.transfertime desc
        ) as rn
    from events e
    left join {{ ref('stg_services') }} s
        on s.hadm_id = e.hadm_id
       and s.transfertime <= e.charttime
)

select
    e.labevent_id,
    e.subject_id,
    e.hadm_id as encounter_key,
    e.specimen_id as specimen_key,
    e.itemid as test_key,
    md5(coalesce(l.careunit, 'UNKNOWN')) as location_key,
    md5(coalesce(sv.curr_service, 'UNKNOWN')) as service_key,
    e.priority_code,
    e.charttime,
    e.storetime,
    e.source_event_time,
    e.replay_event_time,
    e.ingested_at,
    e.warehouse_available_at,
    e.valuenum,
    e.value,
    e.valueuom,
    e.flag,
    e.tat_minutes,
    p.sla_minutes,
    case
        when e.tat_minutes is not null and e.tat_minutes > p.sla_minutes then true
        else false
    end as sla_breached,
    case
        when e.storetime is null
         and extract(epoch from (now() - e.replay_event_time)) / 60.0
             > 0.8 * p.sla_minutes
        then true
        else false
    end as sla_at_risk
from events e
inner join {{ ref('dim_priority') }} p
    on p.priority_code = e.priority_code
left join location_at_event l
    on l.labevent_id = e.labevent_id and l.rn = 1
left join service_at_event sv
    on sv.labevent_id = e.labevent_id and sv.rn = 1
where not exists (
    select 1 from critical_ids c where c.labevent_id = e.labevent_id
)
