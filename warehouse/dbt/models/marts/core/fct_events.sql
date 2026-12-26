{{ config(materialized='incremental', unique_key='event_id', on_schema_change='append_new_columns') }}
-- Incremental event fact: each run only processes rows loaded since the previous run.
select event_id, event_type, event_ts, event_date, event_hour, customer_id, session_id, product_id, order_id,
       amount_usd, quantity, payment_method, device_type, country, is_late, lateness_seconds, loaded_at
from {{ ref('stg_events') }}
{% if is_incremental() %}
where loaded_at > (select coalesce(max(loaded_at), '1970-01-01') from {{ this }})
{% endif %}
