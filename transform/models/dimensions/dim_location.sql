{{ config(
    materialized='table',
    indexes=[{'columns': ['location_key'], 'unique': True}]
) }}

with units as (
    select distinct careunit as location_name
    from {{ ref('stg_transfers') }}
    union
    select 'UNKNOWN'
)

select
    md5(location_name) as location_key,
    location_name
from units
