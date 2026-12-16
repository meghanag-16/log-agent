-- Event-count vector per HDFS block, in long form: one row per (block, template) with
-- how many of the block's lines have that template. Long form is used because the number
-- of templates is not fixed (Drain3 can find new ones), so one column per template would
-- need generated SQL. The detection code turns these rows into a matrix.
select
    b.block_id,
    l.template_id,
    count(*) as n_events
from {{ ref('base_line_blocks') }} as b
inner join {{ ref('base_log_lines') }} as l
    on l.source = b.source and l.line_no = b.line_no
group by b.block_id, l.template_id
