-- Valid vs rejected records per arrival date (Kafka time), with rejection reasons.
with valid as (
    select (kafka_ts at time zone 'UTC')::date as d, count(*) as valid_records,
           count(*) filter (where is_late) as late_records
    from {{ ref('stg_events') }} group by 1
),
bad as (
    select arrival_date as d, count(*) as rejected_records,
           count(*) filter (where error_category = 'missing_field') as missing_field,
           count(*) filter (where error_category = 'invalid_timestamp') as invalid_timestamp,
           count(*) filter (where error_category = 'invalid_amount') as invalid_amount,
           count(*) filter (where error_category not in ('missing_field', 'invalid_timestamp', 'invalid_amount'))
               as other_errors
    from {{ ref('stg_quarantine') }} group by 1
)
select
    coalesce(v.d, b.d) as arrival_date,
    coalesce(v.valid_records, 0) as valid_records,
    coalesce(b.rejected_records, 0) as rejected_records,
    coalesce(v.late_records, 0) as late_records,
    round(coalesce(b.rejected_records, 0)::numeric
          / nullif(coalesce(v.valid_records, 0) + coalesce(b.rejected_records, 0), 0), 4) as invalid_rate,
    coalesce(b.missing_field, 0) as missing_field,
    coalesce(b.invalid_timestamp, 0) as invalid_timestamp,
    coalesce(b.invalid_amount, 0) as invalid_amount,
    coalesce(b.other_errors, 0) as other_errors
from valid v
full outer join bad b on b.d = v.d
