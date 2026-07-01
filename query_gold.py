import duckdb
import pandas as pd

# Connect to the local DuckDB database
db_path = "data/gold/lakehouse.duckdb"
print(f"Connecting to DuckDB database at {db_path}...\n")

con = duckdb.connect(db_path)

# Query and display the dimension table
print("=== DIM_COINS (Dimension Table) ===")
dim_df = con.execute("SELECT * FROM dim_coins").df()
print(dim_df.to_string(index=False))
print("\n" + "="*50 + "\n")

# Query and display the fact table (first 5 records for preview)
print("=== FACT_CRYPTO_PRICES (Fact Table - Preview) ===")
fact_df = con.execute("""
    SELECT 
        fact_price_key, 
        coin_id, 
        price_time, 
        price_usd, 
        market_cap_usd, 
        volume_24h_usd 
    FROM fact_crypto_prices 
    ORDER BY price_time DESC 
    LIMIT 5
""").df()
print(fact_df.to_string(index=False))

# Show total record counts
total_facts = con.execute("SELECT COUNT(*) FROM fact_crypto_prices").fetchone()[0]
print(f"\nTotal historical price quotes in Fact Table: {total_facts}")

con.close()
