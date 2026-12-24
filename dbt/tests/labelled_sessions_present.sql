-- Every labelled session must have at least one log line (a partial load can break this;
-- run with --vars '{label_coverage_severity: warn}' then).
{{ config(severity=var('label_coverage_severity')) }}
select lab.dataset, lab.session_id
from {{ source('raw', 'session_labels') }} as lab
left join {{ ref('session_sequences') }} as s
    on s.dataset = lab.dataset and s.session_id = lab.session_id
where s.session_id is null and {{ in_scope('lab.dataset') }}
