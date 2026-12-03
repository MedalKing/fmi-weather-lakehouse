-- One row per station and day. Adds whether each daily value rests on enough hours:
-- 20 of 24, the same limit as gold_features (fmi_lakehouse.transforms.gold.features).

select
    fmisid,
    date,
    year,
    month(date) as month,
    station_name,
    latitude,
    longitude,
    in_station_list,
    tmax_c,
    tmin_c,
    tavg_c,
    precip_mm,
    minmax_hours,
    tavg_hours,
    precip_hours,
    coverage_pct,
    minmax_hours >= 20 and tmax_c is not null and tmin_c is not null as minmax_well_covered,
    tavg_hours >= 20 and tavg_c is not null as tavg_well_covered,
    precip_hours >= 20 and precip_mm is not null as precip_well_covered
from {{ source('fmi_gold', 'gold_daily') }}
