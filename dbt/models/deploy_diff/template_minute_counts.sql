-- Lines per template per minute. This is the only model that scans every log line for the
-- deploy-diff; every window comparison afterwards reads this much smaller table
-- (at most one row per minute and template), so a diff over any two windows stays fast.
{{ config(indexes=[{'columns': ['minute']}]) }}

select
    date_trunc('minute', ts) as minute,
    template_id,
    count(*) as n_lines
from {{ ref('base_log_lines') }}
where ts is not null
group by 1, 2
