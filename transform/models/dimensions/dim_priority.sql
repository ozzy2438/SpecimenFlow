{{ config(materialized='table') }}

select *
from (
    values
        ('STAT', 'STAT', {{ var('stat_sla_minutes') }}),
        ('ROUTINE', 'ROUTINE', {{ var('routine_sla_minutes') }}),
        ('UNKNOWN', 'UNKNOWN', {{ var('routine_sla_minutes') }})
) as p(priority_code, priority_name, sla_minutes)
