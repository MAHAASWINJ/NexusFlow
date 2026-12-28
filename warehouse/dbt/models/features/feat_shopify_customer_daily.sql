-- Point-in-time customer features from the connected Shopify store.
--
-- One row per customer and day D, from the first order until 90 days after the newest one. Features use orders and
-- payments up to the end of D only (valid as of feature_ts = D + 1 day 00:00 UTC). The label (another order in the
-- following 30 days) is set only when that window has passed. Test orders and guests (no customer) are left out.
-- Amounts are in the shop's currency, so they are not comparable between shops.
with events as (
    select *, (event_ts at time zone 'UTC')::date as day
    from {{ ref('stg_shopify_events') }}
    where customer_id is not null and not is_test and event_ts <= now()
),
daily as (
    select
        customer_id, day,
        count(distinct order_id) filter (where event_type = 'order_created') as orders,
        coalesce(sum(amount) filter (where event_type = 'payment_completed'), 0) as paid,
        coalesce(sum(amount) filter (where event_type = 'refund_issued'), 0) as refunded,
        count(*) filter (where event_type = 'payment_failed') as failed_payments
    from events
    group by customer_id, day
),
bounds as (
    select customer_id, min(day) as first_day, max(day) as last_day
    from daily where orders > 0 group by customer_id
),
today as (select (now() at time zone 'UTC')::date as day),
grid as (
    select b.customer_id, b.first_day, d::date as snapshot_date
    from bounds b
    cross join today t
    cross join lateral generate_series(b.first_day, least(b.last_day + 90, t.day - 1), interval '1 day') as d
),
filled as (
    select
        g.customer_id, g.first_day, g.snapshot_date,
        coalesce(d.orders, 0) as orders, coalesce(d.paid, 0) as paid,
        coalesce(d.refunded, 0) as refunded, coalesce(d.failed_payments, 0) as failed_payments
    from grid g
    left join daily d on d.customer_id = g.customer_id and d.day = g.snapshot_date
),
windowed as (
    -- One row per day, so ROWS frames are exact day windows.
    select
        customer_id, snapshot_date,
        sum(orders) over w30 as orders_30d,
        sum(orders) over upto as orders_to_date,
        sum(paid) over w30 as paid_30d,
        sum(paid) over upto as paid_to_date,
        sum(refunded) over upto as refunded_to_date,
        sum(failed_payments) over w30 as failed_payments_30d,
        snapshot_date - max(case when orders > 0 then snapshot_date end) over upto as days_since_last_order,
        snapshot_date - first_day + 1 as tenure_days
    from filled
    window upto as (partition by customer_id order by snapshot_date rows unbounded preceding),
           w30 as (partition by customer_id order by snapshot_date rows between 29 preceding and current row)
)
select
    w.customer_id,
    w.snapshot_date,
    (w.snapshot_date + 1)::timestamp at time zone 'UTC' as feature_ts,
    orders_30d::bigint as orders_30d, orders_to_date::bigint as orders_to_date,
    paid_30d::double precision as paid_30d, paid_to_date::double precision as paid_to_date,
    refunded_to_date::double precision as refunded_to_date, failed_payments_30d::bigint as failed_payments_30d,
    days_since_last_order::bigint as days_since_last_order, tenure_days::bigint as tenure_days,
    case when w.snapshot_date + 30 < t.day then exists (
        select 1 from daily n
        where n.customer_id = w.customer_id and n.orders > 0
          and n.day between w.snapshot_date + 1 and w.snapshot_date + 30
    )::int end as label_order_next_30d
from windowed w
cross join today t
