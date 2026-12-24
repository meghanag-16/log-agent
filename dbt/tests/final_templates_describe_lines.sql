-- The params view assumes that a line's tokens line up with its FINAL template: same
-- number of tokens, and every literal (non-variable) template token equal to the masked
-- line's token at that position. Drain3 only ever turns literal tokens into <*>, so this
-- must hold for every line. Checked on a fixed 1% sample (line_no divisible by 100) to
-- keep the full build fast. Returns the lines that break it.
with sample as (
    select
        l.dataset,
        l.source,
        l.line_no,
        {{ tokens('l.content_masked') }} as tokens,
        string_to_array(t.template, ' ') as template_tokens
    from {{ source('raw', 'raw_logs') }} as l
    inner join {{ source('raw', 'templates') }} as t
        on t.dataset = l.dataset and t.template_id = l.template_id
    where l.line_no % 100 = 0 and {{ in_scope('l.dataset') }}
)

select dataset, source, line_no
from sample
where cardinality(tokens) <> cardinality(template_tokens)
   or exists (
        select 1
        from unnest(template_tokens) with ordinality as tpl (token, pos)
        where tpl.token <> '<*>'
          and not (strpos(tpl.token, '<') > 0 and strpos(tpl.token, '>') > 0)
          and tpl.token is distinct from tokens[tpl.pos]
    )
