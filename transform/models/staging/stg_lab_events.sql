{{ config(schema='staging') }}

with src as (
    select
        labevent_id,
        subject_id,
        hadm_id,
        specimen_id,
        itemid,
        order_provider_id,
        charttime,
        storetime,
        value,
        valuenum,
        valueuom,
        ref_range_lower,
        ref_range_upper,
        flag,
        upper(nullif(btrim(priority), '')) as priority_raw,
        comments,
        source_event_time,
        replay_event_time,
        ingested_at,
        warehouse_available_at,
        payload_hash
    from {{ source('mimic_raw', 'stream_lab_events') }}
)

select
    labevent_id,
    subject_id,
    hadm_id,
    specimen_id,
    itemid,
    order_provider_id,
    charttime,
    storetime,
    value,
    valuenum,
    valueuom,
    ref_range_lower,
    ref_range_upper,
    flag,
    case
        when priority_raw in ('STAT', 'S', 'ST') then 'STAT'
        when priority_raw in ('ROUTINE', 'R', 'RO') then 'ROUTINE'
        when priority_raw is null then 'UNKNOWN'
        else 'UNKNOWN'
    end as priority_code,
    comments,
    source_event_time,
    replay_event_time,
    ingested_at,
    warehouse_available_at,
    payload_hash,
    case
        when storetime is not null and charttime is not null
            then extract(epoch from (storetime - charttime)) / 60.0
    end as tat_minutes
from src
