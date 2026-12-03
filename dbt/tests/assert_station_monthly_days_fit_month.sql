-- A month can't have more station-days than calendar days, a silent month has none, and
-- the monthly means and extremes must keep the order of the daily values.
select
    fmisid, month_start, is_silent, days_in_month, days_in_data, minmax_days, precip_days,
    tmin_mean_c, tmax_mean_c, tmin_lowest_c, tmax_highest_c
from {{ ref('station_monthly') }}
where days_in_data > days_in_month
   or minmax_days > days_in_data
   or precip_days > days_in_data
   or (is_silent and days_in_data > 0)
   or tmin_mean_c > tmax_mean_c
   or tmin_lowest_c > tmax_highest_c
