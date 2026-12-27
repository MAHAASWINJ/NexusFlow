-- Inputs and label of the card-fraud model: one row per card transaction. Everything here is known when the
-- transaction is authorized, except the label, which is null until it arrives.
select
    t.transaction_id,
    t.transaction_ts,
    t.amount,
    t.amount_usd,
    {% for i in range(1, 29) %}t.v{{ i }},
    {% endfor %}l.is_fraud::int as label_is_fraud,
    l.label_ts
from {{ ref('stg_card_transactions') }} t
left join {{ ref('stg_fraud_labels') }} l on l.order_id = t.transaction_id
