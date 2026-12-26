with o as (select * from {{ ref('fct_orders') }}),
s as (
    select session_date, count(*) as sessions, count(*) filter (where reached_payment) as converted
    from {{ ref('int_sessions') }} group by session_date
),
paid as (
    select (paid_ts at time zone 'UTC')::date as d, count(*) as orders_paid, sum(paid_amount_usd) as gross_revenue_usd,
           count(distinct customer_id) as paying_customers
    from o where paid_ts is not null group by 1
),
refunds as (
    select (refunded_ts at time zone 'UTC')::date as d, sum(refund_amount_usd) as refunds_usd
    from o where refunded_ts is not null group by 1
),
created as (select order_date as d, count(*) as orders_created from o group by 1),
fails as (
    select event_date as d, count(*) filter (where not succeeded) as failed_payments, count(*) as payment_attempts
    from {{ ref('fct_payments') }} group by 1
)
select
    dd.date_day,
    coalesce(s.sessions, 0) as sessions,
    coalesce(c.orders_created, 0) as orders_created,
    coalesce(p.orders_paid, 0) as orders_paid,
    round(coalesce(p.gross_revenue_usd, 0), 2) as gross_revenue_usd,
    round(coalesce(r.refunds_usd, 0), 2) as refunds_usd,
    round(coalesce(p.gross_revenue_usd, 0) - coalesce(r.refunds_usd, 0), 2) as net_revenue_usd,
    round(p.gross_revenue_usd / nullif(p.orders_paid, 0), 2) as avg_order_value_usd,
    coalesce(p.paying_customers, 0) as paying_customers,
    round(s.converted::numeric / nullif(s.sessions, 0), 4) as session_conversion_rate,
    round(f.failed_payments::numeric / nullif(f.payment_attempts, 0), 4) as payment_failure_rate
from {{ ref('dim_date') }} dd
left join s on s.session_date = dd.date_day
left join created c on c.d = dd.date_day
left join paid p on p.d = dd.date_day
left join refunds r on r.d = dd.date_day
left join fails f on f.d = dd.date_day
