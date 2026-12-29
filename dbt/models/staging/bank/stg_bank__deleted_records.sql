with source as (

    select * from {{ source('bank', 'deleted_records') }}

),

latest as (

    select * from source
    {{ latest_raw_version(['deletion_id'], updated_column='deleted_at') }}

),

parsed as (

    select
        deletion_id,
        table_name as source_table,
        parse_json(record_pk) as record_pk,
        deleted_at as deleted_at_utc,
        _loaded_at,
        _batch_id
    from latest

)

select
    deletion_id,
    source_table,
    -- record_pk is a single-key object such as {"transaction_id": 123}
    get(record_pk, object_keys(record_pk)[0]::varchar)::number(38, 0) as record_id,
    deleted_at_utc,
    _loaded_at,
    _batch_id
from parsed
