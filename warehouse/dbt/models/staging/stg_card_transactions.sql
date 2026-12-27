-- Card transactions from the processor feed (event contract v3). v1..v28 are the publisher's PCA components.
select
    event_id,
    order_id as transaction_id,
    event_ts as transaction_ts,
    (event_ts at time zone 'UTC')::date as event_date,
    date_trunc('hour', event_ts) as event_hour_ts,
    kafka_ts,
    amount::numeric(12, 2) as amount,
    currency,
    amount_usd::numeric(12, 2) as amount_usd,
    {% for i in range(1, 29) %}(attributes ->> 'v{{ i }}')::double precision as v{{ i }},
    {% endfor %}loaded_at
from {{ source('raw', 'events') }}
where event_type = 'card_transaction'
