{#-
    Item variant: the same item id with different bonus ids is a different product (item level, sockets,
    tertiary stats); battle pets differ by species, quality and level band (1-24 / 25). Player-dependent
    `modifiers` are not part of the key. Bonus ids are sorted, because the API does not guarantee their order.
-#}
{% macro sorted_bonus_ids(bonus_lists_json) -%}
    case
        when {{ bonus_lists_json }} is not null then (
            select array_agg(b::integer order by b::integer)
            from jsonb_array_elements_text(({{ bonus_lists_json }})::jsonb) as b
        )
    end
{%- endmacro %}

{% macro item_variant_key(item_id, bonus_ids, pet_species_id, pet_quality_id, pet_level) -%}
    md5(concat_ws(
        '|',
        {{ item_id }},
        coalesce(array_to_string({{ bonus_ids }}, ','), ''),
        coalesce(({{ pet_species_id }})::text, ''),
        coalesce(({{ pet_quality_id }})::text, ''),
        case when {{ pet_level }} is null then '' when {{ pet_level }} >= 25 then '25' else 'lt25' end
    ))
{%- endmacro %}
