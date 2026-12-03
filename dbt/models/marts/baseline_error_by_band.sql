-- Next-day maximum-temperature error by latitude band: how persistence ("same as today")
-- and the per-station linear model compare from the south coast to Lapland.

select
    latitude_band,
    case latitude_band
        when '<62N' then 1
        when '62-64N' then 2
        when '64-66N' then 3
        when '66-68N' then 4
        when '>=68N' then 5
        else 6
    end as band_order,
    count(*) as stations,
    round(median(rmse_persistence_c), 2) as median_rmse_persistence_c,
    round(median(rmse_linear_c), 2) as median_rmse_linear_c,
    round(median(skill), 3) as median_skill,
    min(skill) as min_skill,
    max(skill) as max_skill,
    count_if(linear_better) as stations_linear_better
from {{ ref('stg_fmi__baselines') }}
group by latitude_band
