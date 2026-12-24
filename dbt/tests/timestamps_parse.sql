-- Lines without a timestamp are left out of windows and metrics. Continuation lines
-- (stack traces, wrapped messages) take the time of the line before them, so only the
-- first lines of a file can lack one; more than max_untimed_share of a dataset
-- means its timestamp format is not understood.
-- Returns those datasets.
select
    dataset,
    count(*) as n_lines,
    count(*) filter (where ts is null) as n_untimed
from {{ source('raw', 'raw_logs') }}
where {{ in_scope() }}
group by dataset
having count(*) filter (where ts is null) > count(*) * {{ var('max_untimed_share') }}
