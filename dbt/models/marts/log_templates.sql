-- Templates of each dataset with how often they occur and at which log levels.
select
    t.dataset,
    t.template_id,
    t.template,
    coalesce(sum(p.n_lines), 0)::bigint as n_lines,
    array_agg(p.level order by p.level) filter (where p.level is not null) as levels,
    min(p.first_ts) as first_ts,
    max(p.last_ts) as last_ts
from {{ source('raw', 'templates') }} as t
left join {{ ref('template_levels') }} as p
    on p.dataset = t.dataset and p.template_id = t.template_id
where {{ in_scope('t.dataset') }}
group by t.dataset, t.template_id, t.template
