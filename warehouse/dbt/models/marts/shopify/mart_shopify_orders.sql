-- One row per order: as created, its newest status, and the money that moved. Webhooks can arrive in any order,
-- so "newest" is Shopify's own update time.
with created as (
    select * from {{ ref('stg_shopify_events') }} where event_type = 'order_created'
),
status as (
    select distinct on (order_id)
        order_id, customer_id, country, currency, is_test, event_ts as updated_at,
        attributes ->> 'name' as order_name,
        attributes ->> 'financial_status' as financial_status,
        attributes ->> 'fulfillment_status' as fulfillment_status,
        (attributes ->> 'total')::numeric(14, 2) as current_total,
        (attributes ->> 'cancelled_at')::timestamptz as cancelled_at
    from {{ ref('stg_shopify_events') }}
    where event_type = 'order_updated'
    order by order_id, event_ts desc, kafka_ts desc
),
money as (
    select
        order_id,
        coalesce(sum(amount) filter (where event_type = 'payment_completed'), 0) as paid,
        coalesce(sum(amount) filter (where event_type = 'refund_issued'), 0) as refunded,
        count(*) filter (where event_type = 'payment_failed') as failed_payments,
        coalesce(sum(quantity) filter (where event_type = 'order_item'), 0) as units
    from {{ ref('stg_shopify_events') }}
    where order_id is not null
    group by order_id
)
select
    order_id,
    split_part(order_id, ':', 1) as source,
    coalesce(s.order_name, c.attributes ->> 'name') as order_name,
    c.event_ts as created_at,
    s.updated_at,
    coalesce(s.customer_id, c.customer_id) as customer_id,
    coalesce(s.country, c.country) as country,
    coalesce(s.currency, c.currency) as currency,
    c.amount as original_total,
    coalesce(s.current_total, c.amount) as current_total,
    s.financial_status,
    s.fulfillment_status,
    s.cancelled_at,
    coalesce(m.paid, 0) as paid,
    coalesce(m.refunded, 0) as refunded,
    coalesce(m.failed_payments, 0) as failed_payments,
    coalesce(m.units, 0) as units,
    coalesce(s.is_test, c.is_test) as is_test
from created c
full join status s using (order_id)
left join money m using (order_id)
