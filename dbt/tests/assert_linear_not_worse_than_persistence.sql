-- Warns, doesn't fail: the linear model beating persistence is a finding about the data
-- (true at every scored station so far), not a rule. A station where it stops holding is
-- worth a look, not a broken build.
{{ config(severity='warn') }}

select fmisid, station_name, rmse_persistence_c, rmse_linear_c
from {{ ref('stg_fmi__baselines') }}
where rmse_linear_c > rmse_persistence_c
