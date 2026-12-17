-- minute_totals must hold one row per minute from the first to the last minute, because the
-- candidate-time search counts rows as minutes. Returns a row when minutes are missing.
select
    count(*) as n_rows,
    extract(epoch from max(minute) - min(minute)) / 60 + 1 as n_expected
from {{ ref('minute_totals') }}
having count(*) > 0
   and count(*) <> extract(epoch from max(minute) - min(minute)) / 60 + 1
