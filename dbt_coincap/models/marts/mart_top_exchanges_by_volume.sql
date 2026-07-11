with latest_exchanges as (
    select *
    from {{ ref('int_coincap__latest_exchange_snapshot') }}
)

select
    exchange_id,
    name as exchange_name,
    rank,
    percent_total_volume,
    volume_usd,
    trading_pairs,
    socket,
    exchange_url,
    updated_at,
    api_timestamp as snapshot_at,
    source_file,
    loaded_at
from latest_exchanges
order by volume_usd desc