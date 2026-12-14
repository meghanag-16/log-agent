-- Every block in anomaly_label.csv must have at least one log line.
{{ config(severity=var('label_coverage_severity')) }}
select lab.block_id
from {{ source('raw', 'block_labels') }} as lab
left join {{ ref('block_sequences') }} as s
    on s.block_id = lab.block_id
where s.block_id is null
