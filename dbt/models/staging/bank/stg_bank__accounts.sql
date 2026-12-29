with source as (

    select * from {{ source('bank', 'accounts') }}

),

latest as (

    select * from source
    {{ latest_raw_version(['account_id']) }}

),

deletions as (

    select record_id from {{ ref('stg_bank__deleted_records') }}
    where source_table = 'accounts'

)

select
    latest.account_id,
    latest.customer_id,
    latest.branch_id,
    upper(replace(latest.iban, ' ', '')) as iban,
    latest.account_type,
    upper(trim(latest.currency)) as currency_code,
    latest.status as account_status,
    latest.opened_on,
    latest.closed_on,
    latest.overdraft_limit,
    deletions.record_id is not null as is_deleted,
    latest.created_at as source_created_at_utc,
    latest.updated_at as source_updated_at_utc,
    latest._loaded_at,
    latest._batch_id
from latest
left join deletions on latest.account_id = deletions.record_id
