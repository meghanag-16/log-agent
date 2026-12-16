-- In the chronological split, no training block may start after the first test block.
-- Returns a row when the newest training block is newer than the oldest test block.
select
    max(first_ts) filter (where split_time = 'train') as newest_train,
    min(first_ts) filter (where split_time = 'test') as oldest_test
from {{ ref('block_splits') }}
having max(first_ts) filter (where split_time = 'train')
     > min(first_ts) filter (where split_time = 'test')
