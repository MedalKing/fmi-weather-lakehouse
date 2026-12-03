-- A month can't have more station-days than calendar days, and the monthly means must
-- keep the order of the daily values.
select fmisid, month_start, days_in_data, days_in_month, tmin_mean_c, tmax_mean_c
from {{ ref('station_monthly') }}
where days_in_data > days_in_month
   or minmax_days > days_in_data
   or tmin_mean_c > tmax_mean_c
   or tmin_lowest_c > tmax_highest_c
