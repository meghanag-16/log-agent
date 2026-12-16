-- Fixed train/test assignment for every labelled block, saved as a table so that every
-- training run uses exactly the same blocks.
--
-- split_time:   blocks ordered by their first log line; the oldest share goes to train.
--               This is the headline split: models learn only from the past.
-- split_random: stratified by label and ordered by md5(block_id), so it is random-like
--               but identical on every machine and every run. Used as the ablation.
{% set train_fraction = var('detection_train_fraction') %}

with labelled as (
    select block_id, first_ts, is_anomaly
    from {{ ref('block_sequences') }}
    where label is not null
),

ranked as (
    select
        block_id,
        first_ts,
        is_anomaly,
        row_number() over (order by first_ts, block_id) as time_rank,
        count(*) over () as n_all,
        row_number() over (partition by is_anomaly order by md5(block_id), block_id) as label_rank,
        count(*) over (partition by is_anomaly) as n_label
    from labelled
)

select
    block_id,
    first_ts,
    is_anomaly,
    case when time_rank <= floor(n_all * {{ train_fraction }}) then 'train' else 'test' end
        as split_time,
    case when label_rank <= floor(n_label * {{ train_fraction }}) then 'train' else 'test' end
        as split_random
from ranked
