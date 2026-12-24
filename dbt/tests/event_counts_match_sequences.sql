-- The event-count vector of a session must add up to the number of events in its sequence.
-- Returns sessions where the two disagree.
select s.dataset, s.session_id, s.n_events, c.total
from {{ ref('session_sequences') }} as s
left join (
    select dataset, session_id, sum(n_events) as total
    from {{ ref('session_event_counts') }}
    group by dataset, session_id
) as c
    on c.dataset = s.dataset and c.session_id = s.session_id
where c.total is distinct from s.n_events
