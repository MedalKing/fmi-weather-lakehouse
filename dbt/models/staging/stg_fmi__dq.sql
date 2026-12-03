-- One row per station and month, from the station's first month in silver to its last.

select
    fmisid,
    year,
    month,
    make_date(year, month, 1) as month_start,
    station_name,
    region as municipality,  -- FMI's "region" is the municipality
    in_station_list,
    hours_expected,
    hours_present,
    coverage_pct,
    temp_hours,
    precip_hours,
    hours_flagged,
    flagged_pct,
    hours_present = 0 as is_silent
from {{ source('fmi_gold', 'gold_dq') }}
