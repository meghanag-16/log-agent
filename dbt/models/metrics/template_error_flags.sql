-- Marks which templates count as errors: those with at least half of their lines being
-- errors (see template_levels). BGL writes some messages at INFO and at FATAL, for example
-- "program interrupt" 3,662 times at INFO and 5 times at FATAL, so one bad line does not
-- make a template an error.
with counted as (
    select
        dataset,
        template_id,
        min(component) as component,
        sum(n_lines) filter (where error_by_level) as n_by_level,
        sum(n_lines) filter (where error_by_text) as n_by_text,
        sum(n_lines) filter (where error_by_level or error_by_text) as n_error_lines
    from {{ ref('template_levels') }}
    group by dataset, template_id
)

select
    t.*,
    c.component,
    coalesce(c.n_error_lines, 0)::bigint as n_error_lines,
    coalesce(2 * c.n_by_level >= t.n_lines, false) as level_is_error,
    coalesce(2 * c.n_by_text >= t.n_lines, false) as text_is_error,
    coalesce(2 * c.n_error_lines >= t.n_lines, false) as is_error
from {{ ref('log_templates') }} as t
left join counted as c on c.dataset = t.dataset and c.template_id = t.template_id
