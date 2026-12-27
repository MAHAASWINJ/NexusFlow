-- Point-in-time customer history profile for fraud scoring (Feast `customer_profile` feature view).
--
-- One row per customer and day D, describing everything known up to the end of D, valid from
-- feature_ts = D + 1 day 00:00 UTC. The account-takeover model joins it as of the transaction time and compares
-- the transaction (country, device, payment method, amount) with this history.
--
-- History is summed from per-day aggregates, never by joining snapshots to single events: with two years of
-- history that join would produce hundreds of millions of rows.
with ev as (select * from {{ ref('stg_events') }} where customer_id is not null),
days as (select customer_id, snapshot_date from {{ ref('feat_customer_daily') }}),
daily_attr as (
    select customer_id, event_date, 'country' as attr, country as val, count(*) as n
    from ev where country is not null group by 1, 2, 3, 4
    union all
    select customer_id, event_date, 'device', device_type, count(*)
    from ev where device_type is not null group by 1, 2, 3, 4
    union all
    select customer_id, event_date, 'method', payment_method, count(*)
    from ev where event_type = 'payment_completed' and payment_method is not null group by 1, 2, 3, 4
),
attr_to_date as (
    select d.customer_id, d.snapshot_date, a.attr, a.val, sum(a.n) as n
    from days d
    join daily_attr a on a.customer_id = d.customer_id and a.event_date <= d.snapshot_date
    group by 1, 2, 3, 4
),
top_attr as (
    select customer_id, snapshot_date, attr, val,
           row_number() over (partition by customer_id, snapshot_date, attr order by n desc, val) as rn
    from attr_to_date
),
pivot as (
    select customer_id, snapshot_date,
           max(val) filter (where attr = 'country') as home_country,
           max(val) filter (where attr = 'device') as usual_device,
           max(val) filter (where attr = 'method') as usual_payment_method,
           max(countries) as countries_to_date
    from (select t.*, count(*) filter (where attr = 'country')
                          over (partition by customer_id, snapshot_date) as countries from top_attr t) t
    where rn = 1
    group by 1, 2
),
daily as (
    select customer_id, event_date,
           count(*) as events,
           count(*) filter (where event_type = 'payment_completed') as purchases,
           sum(amount_usd) filter (where event_type = 'payment_completed') as spend_usd,
           max(amount_usd) filter (where event_type = 'payment_completed') as max_usd,
           count(*) filter (where event_type = 'payment_failed') as failed
    from ev group by 1, 2
),
history as (
    select d.customer_id, d.snapshot_date,
           sum(a.events)::bigint as events_to_date,
           sum(a.purchases)::bigint as purchases_to_date,
           sum(a.spend_usd) / nullif(sum(a.purchases), 0) as avg_purchase_usd,
           max(a.max_usd) as max_purchase_usd,
           coalesce(sum(a.failed) filter (where a.event_date > d.snapshot_date - 7), 0)::bigint as failed_payments_7d,
           min(a.event_date) as first_seen_date
    from days d
    join daily a on a.customer_id = d.customer_id and a.event_date <= d.snapshot_date
    group by 1, 2
)
select
    h.customer_id,
    h.snapshot_date,
    (h.snapshot_date + 1)::timestamp at time zone 'UTC' as feature_ts,
    h.events_to_date,
    h.purchases_to_date,
    round(coalesce(h.avg_purchase_usd, 0), 2) as avg_purchase_usd,
    round(coalesce(h.max_purchase_usd, 0), 2) as max_purchase_usd,
    h.failed_payments_7d,
    coalesce(p.countries_to_date, 0) as countries_to_date,
    h.snapshot_date - h.first_seen_date + 1 as tenure_days,
    p.home_country,
    p.usual_device,
    coalesce(p.usual_payment_method, 'none') as usual_payment_method
from history h
left join pivot p using (customer_id, snapshot_date)
