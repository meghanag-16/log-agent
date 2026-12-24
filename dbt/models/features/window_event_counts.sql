-- Event-count vector per fixed time window, for BGL, which has no sessions, and as a second view
-- on HDFS_v1. Window length: the dbt variable window_minutes.
{{ config(indexes=[{'columns': ['dataset', 'window_start']}]) }}

select
    dataset,
    date_bin(
        interval '{{ var("window_minutes") }} minutes', ts, timestamp '2000-01-01'
    ) as window_start,
    template_id,
    count(*) as n_events
from {{ ref('base_log_lines') }}
where ts is not null
group by 1, 2, 3
