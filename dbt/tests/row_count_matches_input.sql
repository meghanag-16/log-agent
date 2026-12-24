-- Every line read must be stored once: no file may have a row past its checkpoint, and
-- the rows of a file can be fewer than its last line number only by its blank lines
-- (which are not stored). Returns files with rows past the checkpoint or none at all.
select
    c.dataset,
    c.source,
    c.last_line_no,
    count(l.line_no) as n_rows,
    max(l.line_no) as max_line_no
from {{ source('raw', 'ingest_checkpoints') }} as c
left join {{ source('raw', 'raw_logs') }} as l
    on l.dataset = c.dataset and l.source = c.source
where {{ in_scope('c.dataset') }}
group by c.dataset, c.source, c.last_line_no
having count(l.line_no) = 0
    or max(l.line_no) > c.last_line_no
