-- One row per session with funnel flags.
select
    session_id,
    min(customer_id) as customer_id,
    min(event_ts) as started_ts,
    max(event_ts) as ended_ts,
    (min(event_ts) at time zone 'UTC')::date as session_date,
    count(*) as events,
    count(*) filter (where event_type = 'product_view') as views,
    count(*) filter (where event_type = 'product_search') as searches,
    count(*) filter (where event_type = 'add_to_cart') as cart_additions,
    bool_or(event_type = 'product_view') as reached_view,
    bool_or(event_type = 'add_to_cart') as reached_cart,
    bool_or(event_type = 'checkout_started') as reached_checkout,
    bool_or(event_type = 'order_created') as reached_order,
    bool_or(event_type = 'payment_completed') as reached_payment,
    min(device_type) as device_type,
    min(country) as country
from {{ ref('stg_events') }}
where session_id is not null
group by session_id
