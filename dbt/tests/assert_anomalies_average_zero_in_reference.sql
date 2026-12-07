-- Within the reference years, a station's anomalies for one calendar month are its
-- reliable months minus their own mean, so they average to zero (up to the rounding of
-- the monthly means to 0.01 °C). Fails for any station and calendar month where they don't.

select
    fmisid,
    month,
    avg(tavg_anomaly_c) as mean_anomaly_c
from {{ ref('station_month_anomaly') }}
where in_reference_period
  and tavg_anomaly_c is not null
group by fmisid, month
having abs(avg(tavg_anomaly_c)) > 0.01
