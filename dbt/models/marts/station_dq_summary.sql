-- One row per station over its whole period in the data: how much of it arrived and how
-- much of that was flagged. Months before a station's first or after its last aren't
-- counted, as in gold_dq.

select
    fmisid,
    max_by(station_name, month_start) as station_name,
    max_by(municipality, month_start) as municipality,
    max_by(in_station_list, month_start) as in_station_list,
    min(month_start) as first_month,
    max(month_start) as last_month,
    count(*) as months,
    count_if(is_silent) as silent_months,
    count_if(coverage_pct < 90) as months_below_90pct,
    sum(hours_expected) as hours_expected,
    sum(hours_present) as hours_present,
    round(100 * sum(hours_present) / sum(hours_expected), 1) as coverage_pct,
    sum(hours_flagged) as hours_flagged,
    round(100 * sum(hours_flagged) / nullif(sum(hours_present), 0), 2) as flagged_pct
from {{ ref('stg_fmi__dq') }}
group by fmisid
