-- One row per session (HDFS block): its
-- ordered list of template ids and its label. This is what session detectors train on.
with events as (
    select
        s.dataset,
        s.session_id,
        l.source,
        l.line_no,
        l.ts,
        l.template_id
    from {{ ref('base_line_sessions') }} as s
    inner join {{ ref('base_log_lines') }} as l
        on l.dataset = s.dataset and l.source = s.source and l.line_no = s.line_no
)

select
    e.dataset,
    e.session_id,
    array_agg(e.template_id order by e.source, e.line_no) as template_ids,
    count(*) as n_events,
    min(e.ts) as first_ts,
    max(e.ts) as last_ts,
    lab.label,
    lab.is_anomaly
from events as e
left join {{ source('raw', 'session_labels') }} as lab
    on lab.dataset = e.dataset and lab.session_id = e.session_id
group by e.dataset, e.session_id, lab.label, lab.is_anomaly
