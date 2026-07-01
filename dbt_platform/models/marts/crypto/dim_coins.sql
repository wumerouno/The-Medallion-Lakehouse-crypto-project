{{ config(materialized='table') }}

select distinct
    coin_id,
    -- Capitalize first letter of coin_id
    upper(substring(coin_id, 1, 1)) || substring(coin_id, 2) as coin_name,
    case 
        when coin_id = 'bitcoin' then 'BTC'
        when coin_id = 'ethereum' then 'ETH'
        when coin_id = 'solana' then 'SOL'
        else upper(coin_id)
    end as coin_symbol
from {{ ref('stg_crypto_prices') }}
