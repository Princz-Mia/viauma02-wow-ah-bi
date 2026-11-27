{#-
    SCD2 lookup of the item version valid at `ts_column`:
        select {{ item_key('di') }} ... from facts f {{ join_item_version('di', 'f.item_id', 'f.ts') }}
    Item ids without a fetched version map to the Unknown member of dim_item.
-#}
{% macro join_item_version(alias, item_id_column, ts_column) -%}
    left join {{ ref('dim_item') }} {{ alias }}
        on {{ alias }}.item_id = {{ item_id_column }}
       and {{ ts_column }} >= {{ alias }}.valid_from
       and {{ ts_column }} < {{ alias }}.valid_to
{%- endmacro %}

{% macro item_key(alias) -%}
    coalesce({{ alias }}.item_key, '{{ var("unknown_item_key", "unknown") }}')
{%- endmacro %}

{% macro date_key(ts_column) -%}
    to_char(({{ ts_column }}) at time zone 'UTC', 'YYYYMMDD')::int
{%- endmacro %}
