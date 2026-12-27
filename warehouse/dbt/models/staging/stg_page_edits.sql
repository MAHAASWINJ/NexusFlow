-- One row per wiki edit. Authors are salted hashes; the platform stores no user names or comment text.
select
    event_id,
    order_id as edit_id,
    event_ts as edited_at,
    kafka_ts,
    loaded_at,
    attributes ->> 'wiki' as wiki,
    (attributes ->> 'rev_id')::bigint as rev_id,
    attributes ->> 'title' as title,
    (attributes ->> 'wiki') || ':' || (attributes ->> 'title') as page_id,
    (attributes ->> 'namespace')::int as namespace,
    (attributes ->> 'wiki') || ':' || (attributes ->> 'user_key') as user_id,
    coalesce(attributes ->> 'user_kind', 'hidden') as user_kind,
    (attributes ->> 'minor')::boolean as is_minor,
    (attributes ->> 'is_new')::boolean as is_new_page,
    (attributes ->> 'old_len')::int as old_len,
    (attributes ->> 'new_len')::int as new_len,
    (attributes ->> 'comment_len')::int as comment_len,
    (attributes ->> 'section_edit')::boolean as is_section_edit,
    data_mode,
    source,
    is_late,
    lateness_seconds
from {{ source('raw', 'events') }}
where event_type = 'page_edit'
