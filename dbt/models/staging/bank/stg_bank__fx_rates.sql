with source as (

    select * from {{ source('bank', 'fx_rates') }}

),

latest as (

    select * from source
    {{ latest_raw_version(['rate_date', 'base_currency', 'quote_currency']) }}

)

select
    rate_date,
    upper(base_currency) as base_currency_code,
    upper(quote_currency) as quote_currency_code,
    -- units of quote currency for 1 unit of base currency (EUR)
    rate,
    created_at as source_created_at_utc,
    updated_at as source_updated_at_utc,
    _loaded_at,
    _batch_id
from latest
