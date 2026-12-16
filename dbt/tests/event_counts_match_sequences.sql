-- The event-count vector of a block must add up to the number of events in its sequence.
-- Returns blocks where the two disagree.
select s.block_id, s.n_events, c.total
from {{ ref('block_sequences') }} as s
left join (
    select block_id, sum(n_events) as total
    from {{ ref('block_event_counts') }}
    group by block_id
) as c
    on c.block_id = s.block_id
where c.total is distinct from s.n_events
