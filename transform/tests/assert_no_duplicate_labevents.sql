-- Duplicate business grain on the fact is a pipeline defect.
select labevent_id
from {{ ref('fct_lab_event') }}
group by 1
having count(*) > 1
