-- Masked text must not contain IPv4 addresses, block IDs or emails. Each part of an IPv4
-- address is 0-255 without leading zeros, so four-part version numbers (7.2.1.303) are
-- not addresses.
{%- set octet = '(25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])' %}
select dataset, source, line_no
from {{ ref('base_log_lines') }}
where content_masked ~ '(^|[^0-9.])({{ octet }}\.){3}{{ octet }}([^0-9.]|$)'
   or content_masked ~ 'blk_-?[0-9]+'
   or content_masked ~ '[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}'
