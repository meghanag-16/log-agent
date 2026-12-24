-- In the chronological split, no training session may start after the first test session
-- of the same dataset. Returns the datasets where that happens.
select
    dataset,
    max(first_ts) filter (where split_time = 'train') as newest_train,
    min(first_ts) filter (where split_time = 'test') as oldest_test
from {{ ref('session_splits') }}
group by dataset
having max(first_ts) filter (where split_time = 'train')
     > min(first_ts) filter (where split_time = 'test')
