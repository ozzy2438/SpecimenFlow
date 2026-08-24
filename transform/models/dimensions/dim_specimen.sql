{{ config(
    materialized='table',
    indexes=[{'columns': ['specimen_key'], 'unique': True}]
) }}

select
    e.specimen_id as specimen_key,
    e.specimen_id,
    min(e.subject_id) as subject_id,
    min(e.hadm_id) as hadm_id,
    min(e.charttime) as first_charttime,
    max(e.storetime) as last_storetime,
    count(*) as measurement_count
from {{ ref('stg_lab_events') }} e
group by 1, 2
