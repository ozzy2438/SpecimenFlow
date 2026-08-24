{{ config(
    materialized='table',
    indexes=[{'columns': ['test_key'], 'unique': True}]
) }}

select
    itemid as test_key,
    itemid,
    test_label,
    fluid,
    category,
    loinc_code
from {{ ref('stg_labitems') }}
