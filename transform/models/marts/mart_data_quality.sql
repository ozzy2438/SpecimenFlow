{{ config(materialized='table') }}

select
    now() as snapshot_at,
    (select count(*) from {{ source('mimic_raw', 'mimic_labevents') }}) as source_labevent_count,
    (select count(*) from {{ source('mimic_raw', 'stream_lab_events') }}) as stream_labevent_count,
    (select count(*) from {{ ref('fct_lab_event') }}) as fact_labevent_count,
    (select count(*) from {{ source('ops', 'quarantine_lab_event') }} where severity = 'critical')
        as critical_quarantine_rows,
    (select count(distinct labevent_id) from {{ source('ops', 'quarantine_lab_event') }}
        where severity = 'critical' and labevent_id is not null) as critical_quarantine_events,
    (select count(*) from {{ source('ops', 'quarantine_lab_event') }} where severity = 'warning')
        as warning_quarantine_rows,
    (
        select count(*) from {{ ref('fct_lab_event') }} f
        where exists (
            select 1
            from {{ source('ops', 'quarantine_lab_event') }} q
            where q.labevent_id = f.labevent_id
              and q.severity = 'critical'
        )
    ) as critical_dq_in_marts,
    (select explainable from {{ source('ops', 'reconciliation') }} order by created_at desc limit 1)
        as last_reconciliation_explainable,
    (select unexplained_count from {{ source('ops', 'reconciliation') }} order by created_at desc limit 1)
        as last_unexplained_count,
    (
        select count(*) from (
            select labevent_id from {{ ref('fct_lab_event') }} group by 1 having count(*) > 1
        ) d
    ) as duplicate_business_records
