-- Lines per template and log level, and whether they count as errors, with the rule of
-- src/emberwatch/logs/errors.py: ERROR and FATAL lines are errors; a DEBUG or INFO line is one
-- only when its text reports a thrown exception; any other line is one when its text says
-- that something failed. The rule runs once per template and level, not once per line.
{% set thrown = "t.template ~ '" ~ var('thrown_pattern') ~ "'" %}
{% set failed = "regexp_replace(t.template, '" ~ var('harmless_pattern') ~ "', ' ', 'g') ~ '"
    ~ var('failure_pattern') ~ "'" %}

with per_level as (
    select dataset, template_id, level, count(*) as n_lines, min(ts) as first_ts, max(ts) as last_ts,
        min(component) as component
    from {{ ref('base_log_lines') }}
    group by dataset, template_id, level
)

select
    p.*,
    coalesce(p.level in ('{{ var("error_levels") | join("', '") }}'), false) as error_by_level,
    case
        when {{ thrown }} then true
        when p.level in ('{{ var("info_levels") | join("', '") }}') then false
        else {{ failed }}
    end as error_by_text
from per_level as p
inner join {{ source('raw', 'templates') }} as t
    on t.dataset = p.dataset and t.template_id = p.template_id
