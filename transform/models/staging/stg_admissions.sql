select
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
from {{ source('mimic_raw', 'mimic_admissions') }}
