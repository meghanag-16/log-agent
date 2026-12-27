{#
  Revoke every privilege on this relation from the SELECT-only reader role (see
  `emberwatch guard reader-role`). Used as a post-hook on models that hold unmasked
  values: the reader's default privileges would otherwise grant SELECT again each time
  dbt rebuilds them. Does nothing when the role has not been created.
#}
{% macro revoke_from_reader() %}
do $$
begin
    if exists (select 1 from pg_roles where rolname = '{{ env_var("READONLY_USER", "emberwatch_reader") }}') then
        execute format('revoke all on %s from %I', '{{ this }}', '{{ env_var("READONLY_USER", "emberwatch_reader") }}');
    end if;
end
$$
{% endmacro %}
