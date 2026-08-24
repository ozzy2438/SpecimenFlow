select
    subject_id,
    hadm_id,
    transfer_id,
    eventtype,
    coalesce(nullif(btrim(careunit), ''), 'UNKNOWN') as careunit,
    intime,
    outtime
from {{ source('mimic_raw', 'mimic_transfers') }}
