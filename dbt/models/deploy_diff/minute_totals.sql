-- One row for every minute between the first and the last log line, including minutes
-- with no lines (filled with 0), with the number of lines and of error lines.
-- Gaps are filled so that a window of N rows is always exactly N minutes, which lets the
-- candidate-time search use plain ROWS window frames.
with per_minute as (
    select
        c.minute,
        sum(c.n_lines) as n_lines,
        coalesce(sum(c.n_lines) filter (where f.is_error), 0) as n_error_lines
    from {{ ref('template_minute_counts') }} as c
    inner join {{ ref('template_error_flags') }} as f
        on f.template_id = c.template_id
    group by c.minute
),

bounds as (
    select min(minute) as lo, max(minute) as hi
    from per_minute
)

select
    m.minute,
    coalesce(p.n_lines, 0)::bigint as n_lines,
    coalesce(p.n_error_lines, 0)::bigint as n_error_lines
from bounds as b
cross join lateral generate_series(b.lo, b.hi, interval '1 minute') as m (minute)
left join per_minute as p
    on p.minute = m.minute
