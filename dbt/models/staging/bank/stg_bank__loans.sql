with source as (

    select * from {{ source('bank', 'loans') }}

),

latest as (

    select * from source
    {{ latest_raw_version(['loan_id']) }}

),

deletions as (

    select record_id from {{ ref('stg_bank__deleted_records') }}
    where source_table = 'loans'

)

select
    latest.loan_id,
    latest.customer_id,
    latest.account_id,
    latest.product as loan_product,
    latest.principal,
    upper(trim(latest.currency)) as currency_code,
    latest.interest_rate,
    latest.start_date,
    latest.maturity_date,
    latest.outstanding_balance,
    latest.status as loan_status,
    latest.days_past_due,
    deletions.record_id is not null as is_deleted,
    latest.created_at as source_created_at_utc,
    latest.updated_at as source_updated_at_utc,
    latest._loaded_at,
    latest._batch_id
from latest
left join deletions on latest.loan_id = deletions.record_id
