-- Every log line with a timestamp must be counted exactly once in the per-minute counts,
-- and the gap-filled minute totals must add up to the same number.
-- Returns a row when any of the three totals disagree.
with totals as (
    select
        (select count(*) from {{ ref('base_log_lines') }} where ts is not null) as n_log_lines,
        (select coalesce(sum(n_lines), 0) from {{ ref('template_minute_counts') }}) as n_counted,
        (select coalesce(sum(n_lines), 0) from {{ ref('minute_totals') }}) as n_minute_totals
)

select *
from totals
where n_counted <> n_log_lines
   or n_minute_totals <> n_log_lines
