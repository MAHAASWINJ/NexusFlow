-- One row per validated shop event, typed and with UTC dates. Card-processor transactions and wiki edits
-- are separate sources with no link to shop customers or orders: see stg_card_transactions, stg_page_edits.
select
    event_id,
    event_type,
    event_ts,
    (event_ts at time zone 'UTC')::date as event_date,
    extract(hour from event_ts at time zone 'UTC')::int as event_hour,
    ingestion_ts,
    kafka_ts,
    customer_id,
    session_id,
    product_id,
    order_id,
    amount::numeric(12, 2) as amount,
    currency,
    amount_usd::numeric(12, 2) as amount_usd,
    quantity,
    search_query,
    payment_method,
    failure_reason,
    device_type,
    device_os,
    country,
    source,
    schema_version,
    attributes,
    data_mode,
    lateness_seconds,
    coalesce(is_late, false) as is_late,
    source_topic,
    source_partition,
    source_offset,
    loaded_at
from {{ source('raw', 'events') }}
where event_type not in ('card_transaction', 'page_edit')
    and source not in ('shopify', 'woocommerce')  -- a connected shop has its own models (stg_shopify_events)
