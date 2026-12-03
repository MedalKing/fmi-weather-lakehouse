-- One row per scored station. Adds a latitude band: FMI's "region" is the municipality
-- (115 values for 196 stations), too fine to compare error by. Stations outside the
-- station list have no coordinates and go in "unknown".

select
    fmisid,
    station_name,
    region as municipality,
    latitude,
    longitude,
    case
        when latitude is null then 'unknown'
        when latitude < 62 then '<62N'
        when latitude < 64 then '62-64N'
        when latitude < 66 then '64-66N'
        when latitude < 68 then '66-68N'
        else '>=68N'
    end as latitude_band,
    uses_precip,
    train_days,
    test_days,
    rmse_persistence_c,
    rmse_linear_c,
    skill,
    rmse_linear_c < rmse_persistence_c as linear_better
from {{ source('fmi_gold', 'gold_baselines') }}
