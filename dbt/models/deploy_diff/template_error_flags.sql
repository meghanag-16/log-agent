-- Marks which templates count as errors for the deploy-diff.
-- HDFS_v1 has only INFO and WARN lines, and many failures (for example "writeBlock ...
-- received exception", "Exception in receiveBlock") are logged at INFO. So a template is
-- an error when its lines carry an error level OR its text matches the keyword pattern
-- in the dbt variable error_template_pattern (case-insensitive).
{% set pattern = var('error_template_pattern') %}

select
    template_id,
    template,
    levels,
    n_lines,
    first_ts,
    last_ts,
    coalesce(levels && array['WARN', 'ERROR', 'FATAL']::text[], false) as level_is_error,
    template ~* '{{ pattern }}' as text_is_error,
    coalesce(levels && array['WARN', 'ERROR', 'FATAL']::text[], false)
        or template ~* '{{ pattern }}' as is_error
from {{ ref('log_templates') }}
