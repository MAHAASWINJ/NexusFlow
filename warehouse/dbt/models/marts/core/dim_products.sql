select
    product_id,
    min(event_ts) as first_seen_ts,
    count(*) filter (where event_type = 'product_view') as views,
    count(*) filter (where event_type = 'add_to_cart') as cart_additions,
    coalesce(sum(quantity) filter (where event_type = 'add_to_cart'), 0) as units_added,
    count(distinct customer_id) as unique_customers
from {{ ref('stg_events') }}
where product_id is not null
group by product_id
