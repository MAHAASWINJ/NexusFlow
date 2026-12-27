-- Every event of the connected Shopify store, from webhooks (live) and the Admin API (batch). An event that
-- arrived both ways has one id and is stored once. Amounts are in the shop's currency.
select
    event_id, event_type, event_ts, kafka_ts, loaded_at,
    order_id, customer_id, product_id, amount, currency, quantity, payment_method, failure_reason, country,
    attributes, data_mode,
    coalesce((attributes ->> 'test')::boolean, false) as is_test
from {{ source('raw', 'events') }}
where source = 'shopify'
