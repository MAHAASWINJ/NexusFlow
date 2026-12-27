-- Edits confirmed as reverted by the wiki's own `mw-reverted` tag, or by an authorized reviewer.
select
    entity_id as edit_id,
    outcome as was_reverted,
    source as outcome_source,
    submitted_by,
    label_ts as confirmed_at
from {{ source('raw', 'outcomes') }}
where label_type = 'revert'
