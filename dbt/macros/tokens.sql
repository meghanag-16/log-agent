{#- The tokens of a message exactly as Python's str.split() (and so Drain3) cuts them:
    on any run of whitespace, leading and trailing whitespace ignored, an empty message
    has no tokens. Postgres trim() strips only spaces and its \s depends on the locale,
    which made a line starting with a tab look one token longer than its template. -#}
{% macro tokens(column) -%}
{%- set ws = "[\\s\\u001c-\\u001f\\u0085\\u00a0\\u1680\\u2000-\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000]" -%}
case
    when {{ column }} ~ '^{{ ws }}*$' then array[]::text[]
    else regexp_split_to_array(
        regexp_replace({{ column }}, '^{{ ws }}+|{{ ws }}+$', '', 'g'), '{{ ws }}+'
    )
end
{%- endmacro %}
