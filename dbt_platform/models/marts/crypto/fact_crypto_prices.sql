{{ config(materialized='table') }}

select
    -- Surrogate key for the fact record
    md5(cast(concat_ws('-', coin_id, cast(timestamp_ms as varchar)) as varchar)) as fact_price_key,
    coin_id,
    price_time,
    price_date,
    price_usd,
    market_cap_usd,
    volume_24h_usd,
    ingestion_timestamp
from {{ ref('stg_crypto_prices') }}
