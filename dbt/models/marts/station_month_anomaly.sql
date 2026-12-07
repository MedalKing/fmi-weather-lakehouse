-- One row per station and month: the month's mean temperature next to that station's own
-- mean for the same calendar month over the reference years (2016-2025 by default), the
-- difference (the anomaly), and the month's coverage and flagged share. The extract for
-- the Tableau dashboard (scripts/export_dashboard_extract.py).
--
-- A month counts only if at least 20 of its days have a well-covered mean temperature
-- (20 of 24 hours, as in stg_fmi__daily), and an anomaly needs at least 5 such months in
-- the reference years. Ten years is a short reference, not a 30-year climate normal: the
-- anomalies say how a month compares with this station's recent decade.

{%- set first_year = var('anomaly_reference_first_year') %}
{%- set last_year = var('anomaly_reference_last_year') %}
{%- set min_days = var('anomaly_min_days') %}
{%- set min_years = var('anomaly_min_reference_years') %}

with months as (

    select
        *,
        tavg_days >= {{ min_days }} and tavg_mean_c is not null as tavg_reliable
    from {{ ref('station_monthly') }}

),

reference as (

    select
        fmisid,
        month,
        avg(tavg_mean_c) as reference_tavg_c,
        count(*) as reference_years
    from months
    where tavg_reliable
      and year between {{ first_year }} and {{ last_year }}
    group by fmisid, month

),

-- Coordinates and latitude band per station; null (band "unknown") outside the station list.
stations as (

    select
        fmisid,
        max(latitude) as latitude,
        max(longitude) as longitude
    from {{ ref('stg_fmi__daily') }}
    group by fmisid

)

select
    months.fmisid,
    months.station_name,
    months.municipality,
    stations.latitude,
    stations.longitude,
    case
        when stations.latitude is null then 'unknown'
        when stations.latitude < 62 then '<62N'
        when stations.latitude < 64 then '62-64N'
        when stations.latitude < 66 then '64-66N'
        when stations.latitude < 68 then '66-68N'
        else '>=68N'
    end as latitude_band,
    months.month_start,
    months.year,
    months.month,
    months.year between {{ first_year }} and {{ last_year }} as in_reference_period,
    months.days_in_month,
    months.tavg_days,
    months.tavg_reliable,
    months.tavg_mean_c,
    round(reference.reference_tavg_c, 2) as reference_tavg_c,
    coalesce(reference.reference_years, 0) as reference_years,
    case
        when months.tavg_reliable and reference.reference_years >= {{ min_years }}
            then round(months.tavg_mean_c - reference.reference_tavg_c, 2)
    end as tavg_anomaly_c,
    -- Hours as well as percentages, so a dashboard can weight shares over many months.
    months.hours_expected,
    months.hours_present,
    months.hours_flagged,
    months.coverage_pct,
    months.flagged_pct,
    months.is_silent
from months
left join reference
    on reference.fmisid = months.fmisid
    and reference.month = months.month
left join stations
    on stations.fmisid = months.fmisid
