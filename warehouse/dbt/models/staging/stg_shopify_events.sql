-- Every event of the connected shops (Shopify, WooCommerce), from webhooks (live) and their APIs (batch). The models
-- were built for Shopify and keep its name; `source` tells the shops apart. An event that
-- arrived both ways has one id and is stored once. Amounts are in the shop's currency.
select
    source, event_id, event_type, event_ts, kafka_ts, loaded_at,
    order_id, customer_id, product_id, amount, currency, quantity, payment_method, failure_reason, country,
    attributes, data_mode,
    coalesce((attributes ->> 'test')::boolean, false) as is_test
from {{ source('raw', 'events') }}
where source in ('shopify', 'woocommerce')
