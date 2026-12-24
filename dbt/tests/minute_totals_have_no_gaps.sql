-- minute_totals must hold one row per minute from each dataset's first to its last minute,
-- because window searches count rows as minutes. Returns the datasets with missing minutes.
select
    dataset,
    count(*) as n_rows,
    extract(epoch from max(minute) - min(minute)) / 60 + 1 as n_expected
from {{ ref('minute_totals') }}
group by dataset
having count(*) <> extract(epoch from max(minute) - min(minute)) / 60 + 1
