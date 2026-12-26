-- Point-in-time features for fraud detection: one row per completed payment.
--
-- History features use only the customer's events strictly before the payment and outside the
-- payment's own session (the session is what is being judged). Post-payment signals such as refunds
-- are deliberately excluded: they arrive after the decision and would leak the label.
with pay as (
    select payment_event_id, order_id, customer_id, session_id, event_ts, event_hour, amount_usd,
           payment_method, country, device_type
    from {{ ref('fct_payments') }}
    where succeeded
),
attempts as (
    select order_id, count(*) filter (where not succeeded) as failed_attempts_this_order
    from {{ ref('fct_payments') }}
    group by order_id
),
prior as (
    select
        p.payment_event_id,
        count(e.event_id) as prior_events,
        count(e.event_id) filter (where e.country = p.country) as prior_events_same_country,
        count(e.event_id) filter (where e.device_type = p.device_type) as prior_events_same_device,
        count(e.event_id) filter (where e.event_type = 'payment_completed') as prior_purchases,
        avg(e.amount_usd) filter (where e.event_type = 'payment_completed') as prior_avg_purchase_usd,
        count(e.event_id) filter (where e.event_type = 'payment_completed'
                                  and e.payment_method = p.payment_method) as prior_purchases_same_method,
        count(e.event_id) filter (where e.event_type = 'payment_failed'
                                  and e.event_ts > p.event_ts - interval '24 hours') as failed_payments_24h,
        min(e.event_ts) as first_seen_ts
    from pay p
    left join {{ ref('stg_events') }} e
        on e.customer_id = p.customer_id
        and e.event_ts < p.event_ts
        and e.session_id is distinct from p.session_id
    group by p.payment_event_id
),
sess as (
    select session_id, started_ts, views, cart_additions
    from {{ ref('int_sessions') }}
)
select
    p.payment_event_id,
    p.order_id,
    p.customer_id,
    p.event_ts as transaction_ts,
    p.amount_usd,
    p.event_hour,
    p.payment_method,
    p.country,
    p.device_type,
    coalesce(a.failed_attempts_this_order, 0) as failed_attempts_this_order,
    pr.prior_events,
    pr.prior_purchases,
    round(coalesce(pr.prior_events_same_country::numeric / nullif(pr.prior_events, 0), -1), 4)
        as share_prior_events_same_country,
    round(coalesce(pr.prior_events_same_device::numeric / nullif(pr.prior_events, 0), -1), 4)
        as share_prior_events_same_device,
    (pr.prior_purchases_same_method > 0)::int as payment_method_seen_before,
    round(coalesce(p.amount_usd / nullif(pr.prior_avg_purchase_usd, 0), -1), 4) as amount_to_prior_avg,
    pr.failed_payments_24h,
    coalesce(extract(epoch from (p.event_ts - pr.first_seen_ts)) / 86400.0, 0) as account_age_days,
    extract(epoch from (p.event_ts - s.started_ts)) as session_seconds_to_payment,
    s.views as session_views,
    s.cart_additions as session_cart_additions,
    l.is_fraud::int as label_is_fraud,
    l.label_ts
from pay p
left join attempts a using (order_id)
left join prior pr using (payment_event_id)
left join sess s using (session_id)
left join {{ ref('stg_fraud_labels') }} l using (order_id)
