-- units_sold and sales_usd come from order lines (order_item events). Sources without order lines leave them at
-- 0; there, purchases are attributed to units added to cart in sessions that paid.
with paid_sessions as (select session_id from {{ ref('int_sessions') }} where reached_payment)
select
    e.event_date,
    e.product_id,
    count(*) filter (where e.event_type = 'product_view') as views,
    count(distinct e.customer_id) filter (where e.event_type = 'product_view') as unique_viewers,
    count(*) filter (where e.event_type = 'add_to_cart') as cart_additions,
    coalesce(sum(e.quantity) filter (where e.event_type = 'add_to_cart' and ps.session_id is not null), 0)
        as units_in_paid_sessions,
    coalesce(sum(e.quantity) filter (where e.event_type = 'order_item'), 0) as units_sold,
    coalesce(sum(e.amount_usd) filter (where e.event_type = 'order_item'), 0) as sales_usd,
    count(distinct e.order_id) filter (where e.event_type = 'order_item') as orders,
    round(count(*) filter (where e.event_type = 'add_to_cart')::numeric
          / nullif(count(*) filter (where e.event_type = 'product_view'), 0), 4) as view_to_cart_rate
from {{ ref('stg_events') }} e
left join paid_sessions ps using (session_id)
where e.product_id is not null
group by e.event_date, e.product_id
