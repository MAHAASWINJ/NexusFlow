-- One row per identified customer (guest orders have no customer_id). home_country / usual_device are the most frequent values seen.
with ev as (select * from {{ ref('stg_events') }} where customer_id is not null),
country_rank as (
    select customer_id, country,
           row_number() over (partition by customer_id order by count(*) desc, country) as rn
    from ev where country is not null group by customer_id, country
),
device_rank as (
    select customer_id, device_type,
           row_number() over (partition by customer_id order by count(*) desc, device_type) as rn
    from ev where device_type is not null group by customer_id, device_type
),
orders as (
    select customer_id, count(*) filter (where paid_ts is not null) as paid_orders,
           coalesce(sum(paid_amount_usd), 0) as lifetime_spend_usd, max(paid_ts) as last_purchase_ts
    from {{ ref('int_orders') }} where customer_id is not null group by customer_id
)
select
    ev.customer_id,
    min(ev.event_ts) as first_seen_ts,
    max(ev.event_ts) as last_seen_ts,
    count(distinct ev.session_id) as sessions,
    max(c.country) as home_country,
    max(d.device_type) as usual_device,
    coalesce(max(o.paid_orders), 0) as paid_orders,
    coalesce(max(o.lifetime_spend_usd), 0) as lifetime_spend_usd,
    max(o.last_purchase_ts) as last_purchase_ts
from ev
left join country_rank c on c.customer_id = ev.customer_id and c.rn = 1
left join device_rank d on d.customer_id = ev.customer_id and d.rn = 1
left join orders o on o.customer_id = ev.customer_id
group by ev.customer_id
