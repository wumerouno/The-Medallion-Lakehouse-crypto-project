select
    coin_id,
    timestamp_ms,
    price as price_usd,
    market_cap as market_cap_usd,
    total_volume as volume_24h_usd,
    ingestion_timestamp,
    clean_timestamp,
    price_time,
    cast(date as date) as price_date
from {{ source('silver_crypto', 'crypto_prices') }}
