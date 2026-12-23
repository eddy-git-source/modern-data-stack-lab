{#
    RAW may hold several versions of a source row (incremental loads, overlap window).
    Keep the latest one per key: highest source updated_at, then latest load.
    See docs/adr/0006-raw-layer-contract.md.
#}
{% macro latest_raw_version(key_columns, updated_column='updated_at') -%}
    qualify row_number() over (
        partition by {{ key_columns | join(', ') }}
        order by {{ updated_column }} desc, _loaded_at desc
    ) = 1
{%- endmacro %}
