select *
from {{ ref('stg_coincap__exchanges') }}
where
    percent_total_volume < 0
    or volume_usd < 0
    or trading_pairs < 0
    or rank <= 0
