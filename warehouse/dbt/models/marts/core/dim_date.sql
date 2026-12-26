with bounds as (select min(event_date) as lo, max(event_date) as hi from {{ ref('stg_events') }})
select
    d::date as date_day,
    extract(isodow from d)::int as iso_weekday,
    extract(isodow from d) in (6, 7) as is_weekend,
    to_char(d, 'YYYY-MM') as year_month
from bounds, generate_series(bounds.lo, bounds.hi, interval '1 day') as d
