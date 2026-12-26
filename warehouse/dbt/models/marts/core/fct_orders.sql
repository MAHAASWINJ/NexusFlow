-- Orders with their fraud label (null until the delayed label arrives).
select
    o.*,
    l.is_fraud,
    l.label_ts,
    l.order_id is not null as is_labelled,
    extract(epoch from (o.paid_ts - o.created_ts)) as seconds_to_pay
from {{ ref('int_orders') }} o
left join {{ ref('stg_fraud_labels') }} l using (order_id)
