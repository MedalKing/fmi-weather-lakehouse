-- A station can't have more distinct hours in a month than the month has.
select fmisid, year, month, hours_present, hours_expected
from {{ source('fmi_gold', 'gold_dq') }}
where hours_present > hours_expected
