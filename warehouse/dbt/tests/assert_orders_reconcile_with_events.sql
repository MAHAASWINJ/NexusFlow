-- Every completed payment in the warehouse must appear as a paid order (or a later status) in fct_orders.
select p.order_id
from {{ ref('fct_payments') }} p
left join {{ ref('fct_orders') }} o using (order_id)
where p.succeeded and (o.order_id is null or o.paid_ts is null)
