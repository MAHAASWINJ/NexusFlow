select
    event_date,
    payment_method,
    country,
    count(*) as attempts,
    count(*) filter (where succeeded) as completed,
    count(*) filter (where not succeeded) as failed,
    round(count(*) filter (where not succeeded)::numeric / nullif(count(*), 0), 4) as failure_rate,
    round(coalesce(sum(amount_usd) filter (where succeeded), 0), 2) as revenue_usd
from {{ ref('fct_payments') }}
group by event_date, payment_method, country
