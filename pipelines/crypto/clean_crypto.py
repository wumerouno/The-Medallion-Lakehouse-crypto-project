import os
import glob
import json
import logging
from datetime import datetime, timezone
import pandas as pd

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[logging.StreamHandler()]
)
logger = logging.getLogger("clean_crypto")

# Directory Configuration
BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
BRONZE_DIR = os.path.join(BASE_DIR, "data", "bronze", "crypto")
SILVER_DIR = os.path.join(BASE_DIR, "data", "silver", "crypto")
QUARANTINE_DIR = os.path.join(BASE_DIR, "data", "quarantine", "crypto")


def parse_bronze_file(file_path: str) -> pd.DataFrame:
    """Parses a single raw Bronze JSON file and returns a conformed DataFrame."""
    try:
        with open(file_path, "r") as f:
            payload = json.load(f)
            
        coin_id = payload.get("coin_id")
        ingestion_timestamp = payload.get("ingestion_timestamp")
        data = payload.get("data", {})
        
        prices = data.get("prices", [])
        market_caps = data.get("market_caps", [])
        total_volumes = data.get("total_volumes", [])
        
        if not prices:
            return pd.DataFrame()
            
        # Create DataFrames
        df_prices = pd.DataFrame(prices, columns=["timestamp_ms", "price"])
        df_caps = pd.DataFrame(market_caps, columns=["timestamp_ms", "market_cap"])
        df_vols = pd.DataFrame(total_volumes, columns=["timestamp_ms", "total_volume"])
        
        # Merge
        df_merged = df_prices.merge(df_caps, on="timestamp_ms", how="outer")
        df_merged = df_merged.merge(df_vols, on="timestamp_ms", how="outer")
        
        # Add metadata columns
        df_merged["coin_id"] = coin_id
        df_merged["ingestion_timestamp"] = pd.to_datetime(ingestion_timestamp)
        df_merged["clean_timestamp"] = pd.to_datetime(datetime.now(timezone.utc).isoformat())
        
        # Convert timestamp to human-readable columns for partitioning
        # CoinGecko timestamp_ms is UTC
        df_merged["price_time"] = pd.to_datetime(df_merged["timestamp_ms"], unit="ms", utc=True)
        df_merged["year"] = df_merged["price_time"].dt.strftime("%Y")
        df_merged["month"] = df_merged["price_time"].dt.strftime("%m")
        df_merged["date"] = df_merged["price_time"].dt.strftime("%Y-%m-%d")
        
        return df_merged
        
    except Exception as e:
        logger.error(f"Error parsing file {file_path}: {e}")
        # Move file to quarantine
        quarantine_file(file_path, str(e))
        return pd.DataFrame()


def quarantine_file(file_path: str, error_message: str):
    """Moves a corrupted file to the quarantine directory for operational troubleshooting."""
    try:
        os.makedirs(QUARANTINE_DIR, exist_ok=True)
        filename = os.path.basename(file_path)
        dest_path = os.path.join(QUARANTINE_DIR, filename)
        
        # Add error context
        error_file_path = dest_path + ".error.txt"
        with open(error_file_path, "w") as ef:
            ef.write(f"Timestamp: {datetime.now(timezone.utc).isoformat()}\n")
            ef.write(f"Original Path: {file_path}\n")
            ef.write(f"Error: {error_message}\n")
            
        os.rename(file_path, dest_path)
        logger.warning(f"File quarantined: {file_path} -> {dest_path}")
    except Exception as qe:
        logger.critical(f"Failed to quarantine file {file_path}: {qe}")


def validate_records(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Validates records, returning (valid_df, invalid_df)."""
    if df.empty:
        return df, df
        
    # Validation conditions
    # 1. Price, Market Cap, and Volume must be non-negative
    # 2. Required fields must not be null
    valid_mask = (
        (df["price"] >= 0) & 
        (df["market_cap"] >= 0) & 
        (df["total_volume"] >= 0) &
        (df["coin_id"].notnull()) &
        (df["timestamp_ms"].notnull())
    )
    
    valid_df = df[valid_mask]
    invalid_df = df[~valid_mask]
    
    return valid_df, invalid_df


def process_bronze_to_silver():
    """Reads raw JSON files from Bronze, cleans/validates them, and writes to Silver Parquet."""
    logger.info("Starting Bronze to Silver Processing (Crypto)")
    
    # Locate all bronze JSON files recursively
    search_path = os.path.join(BRONZE_DIR, "**", "*.json")
    bronze_files = glob.glob(search_path, recursive=True)
    
    # Exclude state.json
    bronze_files = [f for f in bronze_files if not f.endswith("state.json")]
    
    if not bronze_files:
        logger.info("No raw JSON files found in Bronze layer to process.")
        return
        
    logger.info(f"Found {len(bronze_files)} files in Bronze layer.")
    
    all_dfs = []
    for file_path in bronze_files:
        df = parse_bronze_file(file_path)
        if not df.empty:
            all_dfs.append(df)
            
    if not all_dfs:
        logger.info("No valid data parsed from Bronze files.")
        return
        
    # Concatenate all new raw data
    raw_df = pd.concat(all_dfs, ignore_index=True)
    logger.info(f"Total parsed raw records: {len(raw_df)}")
    
    # Schema validation
    valid_df, invalid_df = validate_records(raw_df)
    
    if not invalid_df.empty:
        logger.warning(f"Found {len(invalid_df)} invalid records. Writing to quarantine log.")
        quarantine_log_path = os.path.join(QUARANTINE_DIR, f"invalid_records_{int(datetime.now().timestamp())}.csv")
        os.makedirs(QUARANTINE_DIR, exist_ok=True)
        invalid_df.to_csv(quarantine_log_path, index=False)
        logger.info(f"Invalid records written to {quarantine_log_path}")
        
    if valid_df.empty:
        logger.info("No valid records remaining after schema validation.")
        return
        
    # Since we process all Bronze raw JSON files (which are persistent),
    # the valid_df already contains the full historical conformed dataset.
    # We do not need to read from Silver first. This avoids Windows file-locking issues.
    combined_df = valid_df
    
    # Force partition columns to string to prevent PyArrow type conversion conflicts
    combined_df["year"] = combined_df["year"].astype(str)
    combined_df["month"] = combined_df["month"].astype(str)
    combined_df["coin_id"] = combined_df["coin_id"].astype(str)
    
    # Deduplicate by (coin_id, timestamp_ms) keeping the latest ingestion
    # Sort by ingestion_timestamp so duplicate newer updates overwrite older ones
    combined_df = combined_df.sort_values("ingestion_timestamp")
    deduped_df = combined_df.drop_duplicates(subset=["coin_id", "timestamp_ms"], keep="last")
    
    logger.info(f"Total records after deduplication: {len(deduped_df)} (Removed {len(combined_df) - len(deduped_df)} duplicates)")
    
    # Clear existing partition directories to prevent duplicate files from accumulating
    if os.path.exists(SILVER_DIR):
        logger.info(f"Clearing existing Parquet files in {SILVER_DIR} to prevent duplication...")
        import shutil
        try:
            shutil.rmtree(SILVER_DIR)
        except Exception as e:
            logger.warning(f"Could not fully clear Silver folder: {e}")
            
    # Partition and write to Silver
    os.makedirs(SILVER_DIR, exist_ok=True)
    
    # Write to partitioned Parquet files
    logger.info("Writing clean partitioned Parquet files to Silver layer...")
    deduped_df.to_parquet(
        SILVER_DIR,
        partition_cols=["coin_id", "year", "month"],
        index=False,
        existing_data_behavior="overwrite_or_ignore"  # Replaces existing files for touched partitions
    )
    logger.info("Finished Bronze to Silver Processing (Crypto)")


if __name__ == "__main__":
    process_bronze_to_silver()
