-- What an author did in the 24 hours up to the end of an hour in which they edited. A row can be used from
-- `feature_ts`: the hour's end plus the time the hourly pipeline needs, so training never sees a value that
-- serving could not have had. Articles (namespace 0) of the modelled wiki only, as in serving.
with hourly as (
    select
        user_id,
        date_trunc('hour', edited_at) as hour_ts,
        count(*) as edits,
        count(*) filter (where is_new_page) as new_pages,
        count(distinct page_id) as pages,
        sum(abs(new_len - old_len)) as abs_bytes,
        count(*) filter (where new_len < old_len) as shrinking
    from {{ ref('stg_page_edits') }}
    where wiki = '{{ var("edit_wiki") }}' and namespace = 0 and user_id is not null
    group by 1, 2
)
select
    user_id,
    hour_ts,
    hour_ts + interval '1 hour' + interval '{{ var("feature_lag_minutes") }} minutes' as feature_ts,
    sum(edits) over w as user_edits_24h,
    sum(new_pages) over w as user_new_pages_24h,
    sum(pages) over w as user_page_hours_24h,
    count(*) over w as user_active_hours_24h,
    (sum(abs_bytes) over w)::double precision / sum(edits) over w as user_avg_abs_bytes_24h,
    (sum(shrinking) over w)::double precision / sum(edits) over w as user_shrinking_share_24h
from hourly
window w as (partition by user_id order by hour_ts range between interval '23 hours' preceding and current row)
