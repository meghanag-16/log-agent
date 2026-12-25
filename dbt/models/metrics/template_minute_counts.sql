-- Lines, error lines and FATAL lines per template per minute and dataset. Incidents and
-- every window comparison are read from this table, which is much smaller than the log.
{{ config(indexes=[{'columns': ['dataset', 'minute']}]) }}

with per_level as (
    select dataset, date_trunc('minute', ts) as minute, template_id, level, count(*) as n_lines
    from {{ ref('base_log_lines') }}
    where ts is not null
    group by 1, 2, 3, 4
)

select
    p.dataset,
    p.minute,
    p.template_id,
    sum(p.n_lines)::bigint as n_lines,
    coalesce(sum(p.n_lines) filter (where l.error_by_level or l.error_by_text), 0)::bigint
        as n_error_lines,
    coalesce(sum(p.n_lines) filter (where p.level = 'FATAL'), 0)::bigint as n_fatal_lines
from per_level as p
left join {{ ref('template_levels') }} as l
    on l.dataset = p.dataset and l.template_id = p.template_id
    and coalesce(l.level, '') = coalesce(p.level, '')
group by 1, 2, 3
