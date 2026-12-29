with source as (

    select * from {{ source('bank', 'customers') }}

),

latest as (

    select * from source
    {{ latest_raw_version(['customer_id']) }}

),

deletions as (

    select record_id from {{ ref('stg_bank__deleted_records') }}
    where source_table = 'customers'

)

select
    latest.customer_id,
    latest.first_name,
    latest.last_name,
    latest.birth_date,
    nullif(lower(trim(latest.email)), '') as email,
    latest.phone,
    latest.address_line,
    latest.postal_code,
    latest.city,
    nullif(upper(trim(latest.country_code)), '') as country_code,
    latest.segment,
    latest.kyc_status,
    latest.home_branch_id,
    deletions.record_id is not null as is_deleted,
    latest.created_at as source_created_at_utc,
    latest.updated_at as source_updated_at_utc,
    latest._loaded_at,
    latest._batch_id
from latest
left join deletions on latest.customer_id = deletions.record_id
