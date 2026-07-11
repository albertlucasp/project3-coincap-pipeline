select
    source_file,
    exchange_id,
    count(*) as row_count
from {{ ref('stg_coincap__exchanges') }}
group by source_file, exchange_id
having count(*) > 1
