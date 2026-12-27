-- Activity on a page in the 24 hours up to the end of an hour in which it was edited (see feat_edit_user_hourly).
with hourly as (
    select
        page_id,
        date_trunc('hour', edited_at) as hour_ts,
        count(*) as edits,
        count(*) filter (where user_kind in ('temporary', 'ip')) as unregistered_edits,
        count(distinct user_id) as editors,
        sum(abs(new_len - old_len)) as abs_bytes
    from {{ ref('stg_page_edits') }}
    where wiki = '{{ var("edit_wiki") }}' and namespace = 0 and title is not null
    group by 1, 2
)
select
    page_id,
    hour_ts,
    hour_ts + interval '1 hour' + interval '{{ var("feature_lag_minutes") }} minutes' as feature_ts,
    sum(edits) over w as page_edits_24h,
    sum(unregistered_edits) over w as page_unregistered_edits_24h,
    sum(editors) over w as page_editor_hours_24h,
    count(*) over w as page_active_hours_24h,
    sum(abs_bytes) over w as page_abs_bytes_24h
from hourly
window w as (partition by page_id order by hour_ts range between interval '23 hours' preceding and current row)
