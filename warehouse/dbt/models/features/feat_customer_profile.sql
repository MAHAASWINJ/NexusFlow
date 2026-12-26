-- Point-in-time customer history profile for fraud scoring (Feast `customer_profile` feature view).
--
-- One row per customer and day D, describing everything known up to the end of D, valid from
-- feature_ts = D + 1 day 00:00 UTC. The fraud model joins it as of the transaction time and compares the
-- transaction (country, device, payment method, amount) with this history.
with ev as (select * from {{ ref('stg_events') }}),
days as (select customer_id, snapshot_date from {{ ref('feat_customer_daily') }}),
daily_attr as (
    -- daily counts per attribute value; "to date" counts are cumulative sums of these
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
           max(val) filter (where attr = 'method') as usual_payment_method
    from top_attr where rn = 1
    group by 1, 2
),
history as (
    select d.customer_id, d.snapshot_date,
           count(e.event_id) as events_to_date,
           count(e.event_id) filter (where e.event_type = 'payment_completed') as purchases_to_date,
           avg(e.amount_usd) filter (where e.event_type = 'payment_completed') as avg_purchase_usd,
           max(e.amount_usd) filter (where e.event_type = 'payment_completed') as max_purchase_usd,
           count(e.event_id) filter (where e.event_type = 'payment_failed'
                                     and e.event_date > d.snapshot_date - 7) as failed_payments_7d,
           count(distinct e.country) as countries_to_date,
           min(e.event_date) as first_seen_date
    from days d
    join ev e on e.customer_id = d.customer_id and e.event_date <= d.snapshot_date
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
    h.countries_to_date,
    h.snapshot_date - h.first_seen_date + 1 as tenure_days,
    p.home_country,
    p.usual_device,
    coalesce(p.usual_payment_method, 'none') as usual_payment_method
from history h
left join pivot p using (customer_id, snapshot_date)
