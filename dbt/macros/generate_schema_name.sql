{#- Use the layer name (silver, gold, snapshots) as the schema, instead of dbt's default
    "<target schema>_<layer>". Models without a layer go to the target schema. -#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
