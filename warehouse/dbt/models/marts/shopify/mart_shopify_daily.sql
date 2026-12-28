-- Store activity per day (UTC, event time) and currency. Test orders, the only kind a development store has, are
-- separate rows, so they are never reported as revenue.
select
    source,
    (event_ts at time zone 'UTC')::date as date_day,
    currency,
    is_test,
    count(*) filter (where event_type = 'order_created') as orders,
    count(*) filter (where event_type = 'payment_completed') as payments,
    count(*) filter (where event_type = 'payment_failed') as payments_failed,
    count(*) filter (where event_type = 'refund_issued') as refund_count,
    coalesce(sum(quantity) filter (where event_type = 'order_item'), 0) as units,
    coalesce(sum(amount) filter (where event_type = 'payment_completed'), 0) as gross_revenue,
    coalesce(sum(amount) filter (where event_type = 'refund_issued'), 0) as refunds,
    coalesce(sum(amount) filter (where event_type = 'payment_completed'), 0)
        - coalesce(sum(amount) filter (where event_type = 'refund_issued'), 0) as net_revenue
from {{ ref('stg_shopify_events') }}
where currency is not null and event_type <> 'order_updated'
group by 1, 2, 3, 4
