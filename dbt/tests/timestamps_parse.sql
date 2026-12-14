-- Every line must have a parsed timestamp. Returns the lines whose header did not parse.
select source, line_no, content_masked
from {{ source('raw', 'raw_logs') }}
where ts is null
