{#- Keeps the rows of the datasets the models are built for (dbt variable datasets). -#}
{% macro in_scope(column='dataset') -%}
{{ column }} in ('{{ var("datasets") | join("', '") }}')
{%- endmacro %}
