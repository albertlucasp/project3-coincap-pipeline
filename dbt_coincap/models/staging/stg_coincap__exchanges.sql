with source as (
    select *
    from {{ source('raw', 'coincap_exchanges') }}
),

renamed as (
    select
    --identifier
        exchangeId::text as exchange_id,
        name::text as name,

    --coin info
        rank::integer as rank,
        percentTotalVolume::double as percent_total_volume,
        volumeUsd::double as volume_usd,
        tradingPairs::integer as trading_pairs,
        socket::boolean as socket,
        exchangeUrl::text as exchange_url,
        epoch_ms(updated) as updated_at,

    --metadata
        source_file::text as source_file,
        epoch_ms(api_timestamp) as api_timestamp,
        loaded_at
    from source
)

select *
from renamed