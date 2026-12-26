-- Leakage guard: a customer's purchases_to_date at snapshot D must equal the purchases with event time
-- before feature_ts (end of D). Any row returned is a feature that saw the future.
select f.customer_id, f.snapshot_date, f.purchases_to_date, count(e.event_id) as purchases_before_feature_ts
from {{ ref('feat_customer_daily') }} f
left join {{ ref('stg_events') }} e
    on e.customer_id = f.customer_id
    and e.event_type = 'payment_completed'
    and e.event_ts < f.feature_ts
group by f.customer_id, f.snapshot_date, f.purchases_to_date
having f.purchases_to_date <> count(e.event_id)
