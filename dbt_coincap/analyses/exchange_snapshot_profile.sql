select
    source_file,
    api_timestamp,
    loaded_at,
    count(*) as exchange_count,
    min(rank) as best_rank,
    max(rank) as worst_rank,
    sum(volume_usd) as total_volume_usd
from {{ ref('stg_coincap__exchanges') }}
group by source_file, api_timestamp, loaded_at
order by api_timestamp desc
