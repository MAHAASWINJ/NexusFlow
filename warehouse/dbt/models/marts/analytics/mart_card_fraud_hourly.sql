-- Card transactions and confirmed fraud per hour (the source covers two days, so hours are the useful grain).
select
    t.event_hour_ts,
    count(*) as transactions,
    count(l.order_id) as labelled,
    count(*) filter (where l.is_fraud) as frauds,
    round(count(*) filter (where l.is_fraud)::numeric / nullif(count(l.order_id), 0), 6) as fraud_rate,
    round(sum(t.amount_usd), 2) as amount_usd,
    round(coalesce(sum(t.amount_usd) filter (where l.is_fraud), 0), 2) as fraud_amount_usd
from {{ ref('stg_card_transactions') }} t
left join {{ ref('stg_fraud_labels') }} l on l.order_id = t.transaction_id
group by t.event_hour_ts
