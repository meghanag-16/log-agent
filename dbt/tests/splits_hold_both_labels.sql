-- Both splits should have normal and anomalous sessions in train and in test, otherwise
-- a model cannot be trained or scored. Returns the (dataset, split, part) triples that lack one.
-- Only a warning: small samples can legitimately miss a class, and the training command
-- itself stops with an error when the training part has a single class.
{{ config(severity='warn') }}
with parts as (
    select dataset, 'split_time' as split_name, split_time as part, is_anomaly
    from {{ ref('session_splits') }}
    union all
    select dataset, 'split_random', split_random, is_anomaly from {{ ref('session_splits') }}
)

select dataset, split_name, part
from parts
group by dataset, split_name, part
having count(*) filter (where is_anomaly) = 0
    or count(*) filter (where not is_anomaly) = 0
