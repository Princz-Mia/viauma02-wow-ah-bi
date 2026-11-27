{#- Blizzard prices are integer copper; 1 gold = 100 silver = 10,000 copper. -#}
{% macro copper_to_gold(column) -%}
    ({{ column }})::numeric / {{ var('copper_per_gold') }}
{%- endmacro %}
