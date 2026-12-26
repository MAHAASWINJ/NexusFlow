-- Point-in-time customer features for purchase prediction.
--
-- One row per customer and snapshot day D. Features use activity up to the end of D only, so they are
-- valid as of feature_ts = D + 1 day 00:00 UTC. The label (purchase in the following 7 days, D+1..D+7)
-- is set only when that window is complete in the data; otherwise it is null and the row is
-- usable for scoring but not for training.
with daily as (select * from {{ ref('int_customer_daily') }}),
bounds as (select max(activity_date) as max_day from daily),
first_seen as (select customer_id, min(activity_date) as first_day from daily group by customer_id),
grid as (
    select f.customer_id, d::date as snapshot_date, f.first_day
    from first_seen f
    cross join bounds b
    cross join lateral generate_series(f.first_day, b.max_day, interval '1 day') as d
),
filled as (
    select
        g.customer_id, g.snapshot_date, g.first_day,
        coalesce(d.events, 0) as events,
        coalesce(d.sessions, 0) as sessions,
        coalesce(d.views, 0) as views,
        coalesce(d.searches, 0) as searches,
        coalesce(d.cart_additions, 0) as cart_additions,
        coalesce(d.cart_removals, 0) as cart_removals,
        coalesce(d.checkouts, 0) as checkouts,
        coalesce(d.purchases, 0) as purchases,
        coalesce(d.failed_payments, 0) as failed_payments,
        coalesce(d.spend_usd, 0) as spend_usd
    from grid g
    left join daily d on d.customer_id = g.customer_id and d.activity_date = g.snapshot_date
),
windowed as (
    -- The grid is dense (one row per day), so ROWS frames are exact day windows.
    select
        customer_id,
        snapshot_date,
        sessions as sessions_1d,
        views as views_1d,
        cart_additions as cart_additions_1d,
        sum(sessions) over w7 as sessions_7d,
        sum(views) over w7 as views_7d,
        sum(searches) over w7 as searches_7d,
        sum(cart_additions) over w7 as cart_additions_7d,
        sum(cart_removals) over w7 as cart_removals_7d,
        sum(checkouts) over w7 as checkouts_7d,
        sum(purchases) over w7 as purchases_7d,
        sum(sessions) over w30 as sessions_30d,
        sum(views) over w30 as views_30d,
        sum(purchases) over w30 as purchases_30d,
        sum(failed_payments) over w30 as failed_payments_30d,
        sum(spend_usd) over w30 as spend_30d_usd,
        sum(events) over w30 as events_30d,
        sum(purchases) over wall as purchases_to_date,
        max(case when purchases > 0 then snapshot_date end) over wall as last_purchase_date,
        snapshot_date - first_day + 1 as tenure_days,
        sum(purchases) over (partition by customer_id order by snapshot_date
                             rows between 1 following and 7 following) as purchases_next_7d
    from filled
    window w7 as (partition by customer_id order by snapshot_date rows between 6 preceding and current row),
           w30 as (partition by customer_id order by snapshot_date rows between 29 preceding and current row),
           wall as (partition by customer_id order by snapshot_date rows between unbounded preceding and current row)
)
select
    customer_id,
    snapshot_date,
    (snapshot_date + 1)::timestamp at time zone 'UTC' as feature_ts,
    sessions_1d, views_1d, cart_additions_1d,
    sessions_7d, views_7d, searches_7d, cart_additions_7d, cart_removals_7d, checkouts_7d, purchases_7d,
    sessions_30d, views_30d, purchases_30d, failed_payments_30d, round(spend_30d_usd, 2) as spend_30d_usd,
    purchases_to_date,
    coalesce(snapshot_date - last_purchase_date, 999) as days_since_last_purchase,
    tenure_days,
    round(cart_additions_7d::numeric / nullif(views_7d, 0), 4) as cart_rate_7d,
    case when snapshot_date + 7 <= (select max_day from bounds) then (purchases_next_7d > 0)::int end
        as label_purchase_next_7d
from windowed
where events_30d > 0  -- customers inactive for 30 days are not scored
