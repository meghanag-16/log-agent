-- Templates with how often they occur and at which log levels.
select
    t.template_id,
    t.template,
    count(l.line_no) as n_lines,
    array_agg(distinct l.level) filter (where l.level is not null) as levels,
    min(l.ts) as first_ts,
    max(l.ts) as last_ts
from {{ source('raw', 'templates') }} as t
left join {{ ref('base_log_lines') }} as l
    on l.template_id = t.template_id
group by t.template_id, t.template
