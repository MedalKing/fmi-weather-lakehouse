-- A day's lowest temperature can't be above its highest: both come from the same hours
-- (18-18 UTC) of the same station.
select fmisid, date, tmin_c, tmax_c
from {{ source('fmi_gold', 'gold_daily') }}
where tmin_c > tmax_c
