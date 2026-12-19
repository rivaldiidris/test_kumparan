{#
  Use the custom +schema value as the literal schema name, instead of dbt's
  default behaviour of prefixing it with the target schema
  (e.g. "kumparan_raw_bronze"). This gives us exactly:
    bronze -> kumparan_raw
    silver -> kumparan_dwh
    gold   -> kumparan_analytics
  Models without a +schema fall back to the profile's default schema.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- set default_schema = target.schema -%}
    {%- if custom_schema_name is none -%}
        {{ default_schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
