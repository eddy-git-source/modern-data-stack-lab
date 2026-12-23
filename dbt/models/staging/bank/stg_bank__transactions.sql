with source as (

    select * from {{ source('bank', 'transactions') }}

),

latest as (

    select * from source
    {{ latest_raw_version(['transaction_id']) }}

),

deletions as (

    select record_id from {{ ref('stg_bank__deleted_records') }}
    where source_table = 'transactions'

)

select
    latest.transaction_id,
    latest.account_id,
    latest.card_id,
    latest.booking_ts as booked_at_utc,
    latest.booking_ts::date as booking_date,
    latest.value_date,
    latest.amount,
    nullif(upper(trim(latest.currency)), '') as currency_code,
    latest.transaction_type,
    latest.merchant_name,
    latest.merchant_category,
    latest.counterparty_iban,
    latest.status as transaction_status,
    latest.reference as transaction_reference,
    deletions.record_id is not null as is_deleted,
    latest.created_at as source_created_at_utc,
    latest.updated_at as source_updated_at_utc,
    latest._loaded_at,
    latest._batch_id
from latest
left join deletions on latest.transaction_id = deletions.record_id
