-- Edits per wiki and hour (event time, UTC), split by how they were collected.
select
    date_trunc('hour', e.edited_at) as hour_ts,
    e.wiki,
    e.data_mode,
    count(*) as edits,
    count(distinct e.user_id) as editors,
    count(distinct e.page_id) as pages,
    count(*) filter (where e.user_kind = 'bot') as bot_edits,
    count(*) filter (where e.user_kind in ('temporary', 'ip')) as unregistered_edits,
    count(*) filter (where e.is_new_page) as new_pages,
    sum(e.new_len - e.old_len) as net_bytes,
    count(*) filter (where o.was_reverted) as confirmed_reverted,
    count(*) filter (where e.is_late) as late_edits
from {{ ref('stg_page_edits') }} e
left join {{ ref('stg_edit_outcomes') }} o on o.edit_id = e.edit_id
group by 1, 2, 3
