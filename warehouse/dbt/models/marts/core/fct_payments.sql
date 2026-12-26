-- One row per payment attempt (completed or failed).
select
    event_id as payment_event_id, order_id, customer_id, session_id, event_ts, event_date, event_hour,
    event_type = 'payment_completed' as succeeded, payment_method, failure_reason, amount_usd, currency,
    country, device_type
from {{ ref('stg_events') }}
where event_type in ('payment_completed', 'payment_failed')
