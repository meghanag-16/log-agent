-- Every log line with a timestamp must be counted exactly once in the per-minute counts,
-- and the gap-filled minute totals must add up to the same number, per dataset.
-- Returns the datasets where the three totals disagree.
with lines as (
    select dataset, count(*) as n
    from {{ ref('base_log_lines') }}
    where ts is not null
    group by dataset
),

counted as (
    select dataset, sum(n_lines) as n from {{ ref('template_minute_counts') }} group by dataset
),

totals as (
    select dataset, sum(n_lines) as n from {{ ref('minute_totals') }} group by dataset
)

select l.dataset, l.n as n_log_lines, c.n as n_counted, t.n as n_minute_totals
from lines as l
left join counted as c on c.dataset = l.dataset
left join totals as t on t.dataset = l.dataset
where c.n is distinct from l.n or t.n is distinct from l.n
