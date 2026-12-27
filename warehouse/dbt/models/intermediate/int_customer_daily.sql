-- Daily activity per customer: the base for point-in-time features.
select
    customer_id,
    event_date as activity_date,
    count(*) as events,
    count(distinct session_id) as sessions,
    count(*) filter (where event_type = 'product_view') as views,
    count(*) filter (where event_type = 'product_search') as searches,
    count(*) filter (where event_type = 'add_to_cart') as cart_additions,
    count(*) filter (where event_type = 'remove_from_cart') as cart_removals,
    count(*) filter (where event_type = 'checkout_started') as checkouts,
    count(*) filter (where event_type = 'payment_completed') as purchases,
    count(*) filter (where event_type = 'payment_failed') as failed_payments,
    coalesce(sum(amount_usd) filter (where event_type = 'payment_completed'), 0) as spend_usd
from {{ ref('stg_events') }}
where customer_id is not null
group by customer_id, event_date
