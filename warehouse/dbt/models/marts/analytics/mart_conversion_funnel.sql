select
    session_date,
    count(*) as sessions,
    count(*) filter (where reached_view) as viewed,
    count(*) filter (where reached_cart) as added_to_cart,
    count(*) filter (where reached_checkout) as started_checkout,
    count(*) filter (where reached_order) as ordered,
    count(*) filter (where reached_payment) as paid,
    round(count(*) filter (where reached_payment)::numeric / nullif(count(*), 0), 4) as overall_conversion
from {{ ref('int_sessions') }}
group by session_date
