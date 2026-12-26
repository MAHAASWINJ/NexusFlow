-- Rejected records. The first error decides the category used for data-quality reporting.
select
    source_topic,
    source_partition,
    source_offset,
    event_id,
    event_type,
    errors,
    errors ->> 0 as first_error,
    case
        when errors ->> 0 like 'missing required field%' then 'missing_field'
        when errors ->> 0 like '%timestamp%' then 'invalid_timestamp'
        when errors ->> 0 like '%amount%' then 'invalid_amount'
        when errors ->> 0 like 'not valid JSON%' then 'malformed'
        when errors ->> 0 like '%schema_version%' then 'schema'
        else 'other'
    end as error_category,
    kafka_ts,
    (kafka_ts at time zone 'UTC')::date as arrival_date,
    quarantined_at
from {{ source('raw', 'quarantine') }}
