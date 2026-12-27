-- One row per time window that has log lines. BGL has a label on every line, and a
-- window is anomalous when any of its lines carries an alert label (the usual rule for
-- this dataset). HDFS_v1 has labels per block, so is_anomaly is NULL there.
-- emberwatch/pipeline/windows.py cuts the same windows for logs that are not stored.
select
    dataset,
    date_bin(
        interval '{{ var("window_minutes") }} minutes', ts, timestamp '2000-01-01'
    ) as window_start,
    count(*) as n_lines,
    count(*) filter (where label is not null and label <> '-') as n_alert_lines,
    case
        when count(label) > 0 then count(*) filter (where label is not null and label <> '-') > 0
    end as is_anomaly
from {{ ref('base_log_lines') }}
where ts is not null
group by 1, 2
