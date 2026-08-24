{{ config(
    materialized='table',
    indexes=[{'columns': ['encounter_key'], 'unique': True}]
) }}

select
    hadm_id as encounter_key,
    subject_id,
    hadm_id,
    admittime,
    dischtime,
    deathtime,
    admission_type,
    admission_location,
    discharge_location,
    insurance,
    hospital_expire_flag
from {{ ref('stg_admissions') }}
