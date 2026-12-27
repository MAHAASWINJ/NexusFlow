-- Units available per item and location as last reported. Null means the item's stock is not tracked.
with variant as (
    select distinct on (v ->> 'inventory_item_id')
        v ->> 'inventory_item_id' as inventory_item_id, e.product_id, v ->> 'sku' as sku, v ->> 'title' as variant_title
    from {{ ref('stg_shopify_events') }} e
    cross join lateral jsonb_array_elements(e.attributes -> 'variants') v
    where e.event_type = 'product_updated' and jsonb_typeof(e.attributes -> 'variants') = 'array'
    order by v ->> 'inventory_item_id', e.event_ts desc
),
newest as (
    select distinct on (attributes ->> 'inventory_item_id', attributes ->> 'location_id')
        attributes ->> 'inventory_item_id' as inventory_item_id,
        attributes ->> 'location_id' as location_id,
        (attributes ->> 'available')::int as available,
        event_ts as updated_at
    from {{ ref('stg_shopify_events') }}
    where event_type = 'inventory_updated'
    order by attributes ->> 'inventory_item_id', attributes ->> 'location_id', event_ts desc, kafka_ts desc
)
select n.*, v.product_id, p.title as product_title, v.variant_title, v.sku
from newest n
left join variant v using (inventory_item_id)
left join {{ ref('mart_shopify_products') }} p on p.product_id = v.product_id
