select
    order_date,
    count(*) filter (where paid_ts is not null) as paid_orders,
    count(*) filter (where is_labelled) as labelled_orders,
    count(*) filter (where is_fraud) as fraud_orders,
    round(count(*) filter (where is_fraud)::numeric / nullif(count(*) filter (where is_labelled), 0), 4) as fraud_rate,
    round(coalesce(sum(paid_amount_usd) filter (where is_fraud), 0), 2) as fraud_amount_usd
from {{ ref('fct_orders') }}
where order_date is not null
group by order_date
