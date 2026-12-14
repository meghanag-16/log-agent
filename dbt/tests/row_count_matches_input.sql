-- Every line read must be stored exactly once: for each source, the number of rows,
-- the highest line number and the checkpoint must all be equal. Returns failing sources.
select
    c.source,
    c.last_line_no,
    count(l.line_no) as n_rows,
    max(l.line_no) as max_line_no
from {{ source('raw', 'ingest_checkpoints') }} as c
left join {{ source('raw', 'raw_logs') }} as l
    on l.source = c.source
group by c.source, c.last_line_no
having count(l.line_no) <> c.last_line_no
    or coalesce(max(l.line_no), 0) <> c.last_line_no
