-- Masked text must not contain IPv4 addresses, block IDs or emails.
select source, line_no
from {{ ref('base_log_lines') }}
where content_masked ~ '(^|[^0-9.])([0-9]{1,3}\.){3}[0-9]{1,3}([^0-9.]|$)'
   or content_masked ~ 'blk_-?[0-9]+'
   or content_masked ~ '[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}'
