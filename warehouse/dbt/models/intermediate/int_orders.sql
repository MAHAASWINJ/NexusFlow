-- Order lifecycle: one row per order_id with creation, payment attempts and post-payment outcomes.
with ev as (
    select * from {{ ref('stg_events') }} where order_id is not null
),
agg as (
    select
        order_id,
        min(customer_id) as customer_id,
        min(session_id) as session_id,
        min(event_ts) filter (where event_type = 'order_created') as created_ts,
        max(amount_usd) filter (where event_type = 'order_created') as order_amount_usd,
        min(event_ts) filter (where event_type = 'payment_completed') as paid_ts,
        max(amount_usd) filter (where event_type = 'payment_completed') as paid_amount_usd,
        count(*) filter (where event_type = 'payment_failed') as failed_attempts,
        max(payment_method) filter (where event_type = 'payment_completed') as payment_method,
        min(event_ts) filter (where event_type = 'order_cancelled') as cancelled_ts,
        min(event_ts) filter (where event_type = 'refund_issued') as refunded_ts,
        max(amount_usd) filter (where event_type = 'refund_issued') as refund_amount_usd,
        min(country) as country,
        min(device_type) as device_type,
        min(currency) as currency
    from ev
    group by order_id
)
select
    *,
    (created_ts at time zone 'UTC')::date as order_date,
    case
        when refunded_ts is not null then 'refunded'
        when cancelled_ts is not null then 'cancelled'
        when paid_ts is not null then 'paid'
        when failed_attempts > 0 then 'payment_failed'
        else 'pending'
    end as status
from agg
