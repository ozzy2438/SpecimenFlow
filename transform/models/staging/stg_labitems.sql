select
    itemid,
    label as test_label,
    fluid,
    category,
    loinc_code
from {{ source('mimic_raw', 'mimic_d_labitems') }}
