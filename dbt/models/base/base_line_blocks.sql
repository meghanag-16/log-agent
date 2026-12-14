select source, line_no, block_id
from {{ source('raw', 'log_line_blocks') }}
