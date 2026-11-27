{#-
    SCD Type 2 history of item attributes. A change in any checked column (e.g. a renamed item, a new vendor
    price or item level after a patch) closes the current version and opens a new one.
-#}
{% snapshot snap_items %}
{{
    config(
        unique_key='item_id',
        strategy='check',
        check_cols=['item_name', 'quality', 'item_level', 'required_level', 'item_class_id', 'item_subclass_id',
                    'inventory_type', 'binding', 'vendor_sell_price_gold', 'vendor_buy_price_gold', 'icon_url'],
        invalidate_hard_deletes=False,
    )
}}
select * from {{ ref('stg_blizzard__items') }} where found
{% endsnapshot %}
