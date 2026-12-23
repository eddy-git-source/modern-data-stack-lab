with source as (

    select * from {{ source('bank', 'branches') }}

),

latest as (

    select * from source
    {{ latest_raw_version(['branch_id']) }}

)

select
    branch_id,
    branch_code,
    branch_name,
    city,
    upper(trim(country_code)) as country_code,
    opened_on,
    created_at as source_created_at_utc,
    updated_at as source_updated_at_utc,
    _loaded_at,
    _batch_id
from latest
