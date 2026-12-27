-- The edits the revert model is trained on: facts known when the edit is saved, and the label. An edit without
-- a confirmed revert counts as "not reverted" only once it is `edit_label_maturity_hours` old; until then the
-- label is null. The label's own time is not a feature.
select
    e.edit_id,
    e.edited_at,
    e.user_id,
    e.page_id,
    e.user_kind,
    e.is_minor,
    e.is_new_page,
    e.old_len,
    e.new_len,
    e.comment_len,
    e.is_section_edit,
    e.data_mode,
    case
        when o.was_reverted is not null then o.was_reverted::int
        when e.edited_at < now() - interval '{{ var("edit_label_maturity_hours") }} hours' then 0
    end as label_reverted
from {{ ref('stg_page_edits') }} e
left join {{ ref('stg_edit_outcomes') }} o on o.edit_id = e.edit_id
where e.wiki = '{{ var("edit_wiki") }}' and e.namespace = 0
