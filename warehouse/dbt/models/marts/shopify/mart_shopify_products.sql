-- The catalogue as last reported, with units and sales from order lines (before order-level discounts).
with newest as (
    select distinct on (product_id) product_id, attributes, event_ts
    from {{ ref('stg_shopify_events') }}
    where event_type = 'product_updated'
    order by product_id, event_ts desc, kafka_ts desc
),
title as (
    select product_id, max(attributes ->> 'title') as title
    from {{ ref('stg_shopify_events') }} where event_type = 'product_updated' group by 1
),
sold as (
    select product_id, sum(quantity) as units_sold, sum(amount) as line_sales, count(distinct order_id) as orders
    from {{ ref('stg_shopify_events') }} where event_type = 'order_item' group by 1
)
select
    product_id,
    title.title,
    newest.attributes ->> 'status' as status,
    newest.attributes ->> 'vendor' as vendor,
    newest.attributes ->> 'product_type' as product_type,
    coalesce(jsonb_array_length(newest.attributes -> 'variants'), 0) as variants,
    newest.event_ts as updated_at,
    coalesce(sold.units_sold, 0) as units_sold,
    coalesce(sold.line_sales, 0) as line_sales,
    coalesce(sold.orders, 0) as orders
from newest
left join title using (product_id)
left join sold using (product_id)
