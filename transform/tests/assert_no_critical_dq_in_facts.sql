-- Critical quarantined labevent_ids must never appear in the fact used by marts.
select f.labevent_id
from {{ ref('fct_lab_event') }} f
join {{ source('ops', 'quarantine_lab_event') }} q
  on q.labevent_id = f.labevent_id
where q.severity = 'critical'
