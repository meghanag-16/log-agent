select dataset, source, line_no, session_id
from {{ source('raw', 'log_line_sessions') }}
where {{ in_scope() }}
