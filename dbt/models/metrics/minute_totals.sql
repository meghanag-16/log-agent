-- Metrics from the logs: for every minute between a dataset's first and last line
-- (gaps filled with 0), the number of lines, error lines, distinct templates and templates
-- seen for the first time. Gaps are filled so that a window of N rows is always N minutes.
with per_minute as (
    select
        dataset,
        minute,
        sum(n_lines) as n_lines,
        sum(n_error_lines) as n_error_lines,
        count(*) as n_templates
    from {{ ref('template_minute_counts') }}
    group by dataset, minute
),

first_seen as (
    select dataset, first_minute as minute, count(*) as n_new_templates
    from (
        select dataset, template_id, min(minute) as first_minute
        from {{ ref('template_minute_counts') }}
        group by dataset, template_id
    ) as t
    group by dataset, first_minute
),

bounds as (
    select dataset, min(minute) as lo, max(minute) as hi
    from per_minute
    group by dataset
)

select
    b.dataset,
    m.minute,
    coalesce(p.n_lines, 0)::bigint as n_lines,
    coalesce(p.n_error_lines, 0)::bigint as n_error_lines,
    coalesce(p.n_templates, 0)::bigint as n_templates,
    coalesce(n.n_new_templates, 0)::bigint as n_new_templates
from bounds as b
cross join lateral generate_series(b.lo, b.hi, interval '1 minute') as m (minute)
left join per_minute as p
    on p.dataset = b.dataset and p.minute = m.minute
left join first_seen as n
    on n.dataset = b.dataset and n.minute = m.minute
