-- Parameters of every log line, derived from the FINAL Drain3 template.
-- raw_logs.params holds the values at the variable positions of the template as it was
-- when the line was parsed. Drain3 later makes some templates more general (a literal
-- token becomes <*>), so about 0.25% of the stored arrays lag their template. This view
-- re-derives them on demand: token i of the original message is a parameter when token
-- i of the final template is <*> or a masking placeholder such as <IP>, the same rule
-- as variable_positions() in the Python parser.
--
-- The values are NOT masked (they are the original IPs, block IDs and paths), so this
-- view is for operators only. The agent and its MCP tools never read it, and the
-- SELECT-only reader role is denied it again after every rebuild (post-hook).
{{ config(materialized='view', post_hook="{{ revoke_from_reader() }}") }}

with lines as (
    select
        l.source,
        l.line_no,
        l.template_id,
        l.params as stored_params,
        regexp_split_to_array(trim(l.content), '\s+') as tokens,
        string_to_array(t.template, ' ') as template_tokens
    from {{ source('raw', 'raw_logs') }} as l
    inner join {{ source('raw', 'templates') }} as t
        on t.template_id = l.template_id
),

derived as (
    select
        source,
        line_no,
        template_id,
        stored_params,
        array(
            select msg.token
            from unnest(template_tokens) with ordinality as tpl (token, pos)
            inner join unnest(tokens) with ordinality as msg (token, pos)
                on msg.pos = tpl.pos
            where tpl.token = '<*>' or (strpos(tpl.token, '<') > 0 and strpos(tpl.token, '>') > 0)
            order by tpl.pos
        ) as params
    from lines
)

select
    source,
    line_no,
    template_id,
    params,
    params is distinct from stored_params as params_changed
from derived
