with exchanges as (
    select *
    from {{ ref('stg_coincap__exchanges') }}
),

latest_snapshot as (
    select max(api_timestamp) as api_timestamp
    from exchanges
)

select exchanges.*
from exchanges
inner join latest_snapshot
    on exchanges.api_timestamp = latest_snapshot.api_timestamp