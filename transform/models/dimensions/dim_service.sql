{{ config(
    materialized='table',
    indexes=[{'columns': ['service_key'], 'unique': True}]
) }}

with services as (
    select distinct curr_service as service_code
    from {{ ref('stg_services') }}
    where curr_service is not null
    union
    select 'UNKNOWN'
)

select
    md5(service_code) as service_key,
    service_code
from services
