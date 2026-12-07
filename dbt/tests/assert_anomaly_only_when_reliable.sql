-- An anomaly only for a reliable month with enough reference months, and always then.

select fmisid, month_start, tavg_reliable, reference_years, tavg_anomaly_c
from {{ ref('station_month_anomaly') }}
where (tavg_anomaly_c is not null)
   != (tavg_reliable and reference_years >= {{ var('anomaly_min_reference_years') }})
