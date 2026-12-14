-- Log lines without the raw content and parameters: only masked text leaves this layer.
select
    source,
    line_no,
    ts,
    level,
    component,
    content_masked,
    template_id
from {{ source('raw', 'raw_logs') }}
