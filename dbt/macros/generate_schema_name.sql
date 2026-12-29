{#
    Schema naming per environment (upper case, as Snowflake stores unquoted identifiers):
    - prod: the custom schema as is            -> STAGING, INTERMEDIATE, MARTS
    - dev / ci: prefixed by the target schema  -> DBT_DEV_STAGING, PR_42_MARTS
    so that developers and each pull request get isolated schemas.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema | upper }}
    {%- elif target.name == 'prod' -%}
        {{ custom_schema_name | trim | upper }}
    {%- else -%}
        {{ (target.schema ~ '_' ~ custom_schema_name | trim) | upper }}
    {%- endif -%}
{%- endmacro %}
