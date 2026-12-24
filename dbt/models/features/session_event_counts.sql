-- Event-count vector per session, in long form: one row per (session, template) with how
-- many of the session's lines have that template. Long form because the number of
-- templates is not fixed (Drain3 can find new ones); the detection code builds the matrix.
select
    s.dataset,
    s.session_id,
    l.template_id,
    count(*) as n_events
from {{ ref('base_line_sessions') }} as s
inner join {{ ref('base_log_lines') }} as l
    on l.dataset = s.dataset and l.source = s.source and l.line_no = s.line_no
group by s.dataset, s.session_id, l.template_id
