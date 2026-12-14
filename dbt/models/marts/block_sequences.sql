-- One row per HDFS block: its ordered list of template ids and its label.
-- This is the per-block sequence the anomaly detectors are trained on.
with events as (
    select
        b.block_id,
        l.source,
        l.line_no,
        l.ts,
        l.template_id
    from {{ ref('base_line_blocks') }} as b
    inner join {{ ref('base_log_lines') }} as l
        on l.source = b.source and l.line_no = b.line_no
)

select
    e.block_id,
    array_agg(e.template_id order by e.source, e.line_no) as template_ids,
    count(*) as n_events,
    min(e.ts) as first_ts,
    max(e.ts) as last_ts,
    lab.label,
    lab.is_anomaly
from events as e
left join {{ source('raw', 'block_labels') }} as lab
    on lab.block_id = e.block_id
group by e.block_id, lab.label, lab.is_anomaly
