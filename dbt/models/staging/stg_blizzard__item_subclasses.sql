select
    item_class_id,
    item_class_name,
    item_subclass_id,
    item_subclass_name,
    fetched_at
from {{ source('raw', 'item_subclasses') }}
