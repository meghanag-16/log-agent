-- Log lines without the raw content and parameters: only masked text leaves this layer.
-- label is the per-line label of BGL ('-' = normal), NULL for HDFS_v1.
select
    dataset,
    source,
    line_no,
    ts,
    level,
    component,
    label,
    content_masked,
    template_id
from {{ source('raw', 'raw_logs') }}
where {{ in_scope() }}
