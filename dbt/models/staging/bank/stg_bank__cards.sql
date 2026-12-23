with source as (

    select * from {{ source('bank', 'cards') }}

),

latest as (

    select * from source
    {{ latest_raw_version(['card_id']) }}

),

deletions as (

    select record_id from {{ ref('stg_bank__deleted_records') }}
    where source_table = 'cards'

)

select
    latest.card_id,
    latest.account_id,
    latest.pan_last4,
    latest.card_type,
    latest.network as card_network,
    latest.status as card_status,
    latest.issued_on,
    latest.expires_on,
    latest.daily_limit,
    deletions.record_id is not null as is_deleted,
    latest.created_at as source_created_at_utc,
    latest.updated_at as source_updated_at_utc,
    latest._loaded_at,
    latest._batch_id
from latest
left join deletions on latest.card_id = deletions.record_id
