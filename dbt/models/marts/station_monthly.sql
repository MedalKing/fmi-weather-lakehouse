-- One row per station and month: the month's temperatures and precipitation from the
-- well-covered days in gold_daily, next to the month's coverage and flags from gold_dq.
-- Every station-month in gold_dq has a row, silent months included. A silent month gets
-- no days: gold_daily's windows run a few hours past midnight UTC, so the neighbouring
-- months' hours can put a day without its own data on its first or last day.

with days as (

    select
        fmisid,
        make_date(year, month, 1) as month_start,
        count(*) as days_in_data,
        count_if(minmax_well_covered) as minmax_days,
        avg(case when minmax_well_covered then tmax_c end) as tmax_mean_c,
        avg(case when minmax_well_covered then tmin_c end) as tmin_mean_c,
        max(case when minmax_well_covered then tmax_c end) as tmax_highest_c,
        min(case when minmax_well_covered then tmin_c end) as tmin_lowest_c,
        count_if(tavg_well_covered) as tavg_days,
        avg(case when tavg_well_covered then tavg_c end) as tavg_mean_c,
        count_if(precip_well_covered) as precip_days,
        sum(case when precip_well_covered then precip_mm end) as precip_sum_mm
    from {{ ref('stg_fmi__daily') }}
    group by 1, 2

)

select
    dq.fmisid,
    dq.month_start,
    dq.year,
    dq.month,
    dq.station_name,
    dq.municipality,
    dq.in_station_list,
    day(last_day(dq.month_start)) as days_in_month,
    coalesce(days.days_in_data, 0) as days_in_data,
    coalesce(days.minmax_days, 0) as minmax_days,
    round(days.tmax_mean_c, 2) as tmax_mean_c,
    round(days.tmin_mean_c, 2) as tmin_mean_c,
    days.tmax_highest_c,
    days.tmin_lowest_c,
    coalesce(days.tavg_days, 0) as tavg_days,
    round(days.tavg_mean_c, 2) as tavg_mean_c,
    coalesce(days.precip_days, 0) as precip_days,
    -- A monthly total only when every day of the month has a well-covered total.
    case
        when days.precip_days = day(last_day(dq.month_start)) then round(days.precip_sum_mm, 1)
    end as precip_total_mm,
    dq.hours_expected,
    dq.hours_present,
    dq.hours_flagged,
    dq.coverage_pct,
    dq.flagged_pct,
    dq.is_silent
from {{ ref('stg_fmi__dq') }} as dq
left join days
    on days.fmisid = dq.fmisid
    and days.month_start = dq.month_start
    and not dq.is_silent
