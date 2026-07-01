import os
import json
import time
import logging
from datetime import datetime, timezone
import requests

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[logging.StreamHandler()]
)
logger = logging.getLogger("ingest_crypto")

# API Configuration
COINS = ["bitcoin", "ethereum", "solana"]
VS_CURRENCY = "usd"
COINGECKO_BASE_URL = "https://api.coingecko.com/api/v3/coins/{coin_id}/market_chart/range"

# Directory Configuration
BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
BRONZE_DIR = os.path.join(BASE_DIR, "data", "bronze", "crypto")
STATE_FILE = os.path.join(BRONZE_DIR, "state.json")


def load_state() -> dict:
    """Loads the last processed timestamp (in milliseconds) for each coin."""
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, "r") as f:
                state = json.load(f)
                logger.info(f"Loaded existing state from {STATE_FILE}: {state}")
                return state
        except Exception as e:
            logger.error(f"Error reading state file: {e}. Starting fresh.")
    
    logger.info("No valid state file found. Starting with default history.")
    return {}


def save_state(state: dict):
    """Saves the last processed timestamp for each coin."""
    os.makedirs(os.path.dirname(STATE_FILE), exist_ok=True)
    with open(STATE_FILE, "w") as f:
        json.dump(state, f, indent=2)
    logger.info(f"Saved state to {STATE_FILE}: {state}")


def get_default_start_time() -> int:
    """Returns timestamp (in seconds) for 2 hours ago if no state exists."""
    two_hours_ago_sec = int(time.time() - (2 * 60 * 60))
    return two_hours_ago_sec


def fetch_prices_with_retry(coin_id: str, start_sec: int, end_sec: int) -> dict:
    """Fetches range data from CoinGecko API with exponential backoff for rate limits."""
    url = COINGECKO_BASE_URL.format(coin_id=coin_id)
    params = {
        "vs_currency": VS_CURRENCY,
        "from": start_sec,
        "to": end_sec
    }
    
    max_retries = 5
    backoff_factor = 2
    
    for attempt in range(max_retries):
        try:
            logger.info(f"Fetching {coin_id} range: {start_sec} -> {end_sec} (Attempt {attempt + 1}/{max_retries})")
            response = requests.get(url, params=params, timeout=10)
            
            # Rate limit hit (HTTP 429)
            if response.status_code == 429:
                logger.warning(f"Rate limit (429) hit. Backing off...")
                wait_time = (backoff_factor ** attempt) + 5
                logger.info(f"Sleeping for {wait_time}s...")
                time.sleep(wait_time)
                continue
                
            response.raise_for_status()
            data = response.json()
            
            if "error" in data:
                logger.error(f"API Error returned: {data['error']}")
                raise RuntimeError(data["error"])
                
            return data
            
        except requests.exceptions.RequestException as e:
            wait_time = backoff_factor ** attempt
            logger.error(f"Network error on attempt {attempt + 1}: {e}. Retrying in {wait_time}s...")
            time.sleep(wait_time)
            
    raise RuntimeError(f"Failed to fetch data for {coin_id} after {max_retries} attempts.")


def write_to_bronze(coin_id: str, data: dict) -> str:
    """Writes raw API response data to the Bronze layer in partitioned folders."""
    now = datetime.now(timezone.utc)
    year = now.strftime("%Y")
    month = now.strftime("%m")
    day = now.strftime("%d")
    
    # Define partitioned output directory
    partition_dir = os.path.join(
        BRONZE_DIR,
        f"coin={coin_id}",
        f"yyyy={year}",
        f"mm={month}",
        f"dd={day}"
    )
    os.makedirs(partition_dir, exist_ok=True)
    
    timestamp_str = int(now.timestamp())
    filename = f"{coin_id}_{timestamp_str}.json"
    file_path = os.path.join(partition_dir, filename)
    
    payload = {
        "coin_id": coin_id,
        "ingestion_timestamp": now.isoformat(),
        "data": data
    }
    
    with open(file_path, "w") as f:
        json.dump(payload, f, indent=2)
        
    logger.info(f"Wrote raw records to {file_path}")
    return file_path


def run_ingestion(coins: list = COINS):
    """Runs the main ingestion pipeline for a list of coins."""
    logger.info("Starting Crypto Ingestion Pipeline (Bronze)")
    state = load_state()
    end_sec = int(time.time())
    
    for coin_id in coins:
        # Determine start time
        last_time_ms = state.get(coin_id)
        if last_time_ms:
            # CoinGecko uses seconds for the range parameter
            # Add 1 second to start time to avoid fetching the last record again
            start_sec = int(last_time_ms / 1000) + 1
        else:
            start_sec = get_default_start_time()
            
        # Ensure we don't start after we end
        if start_sec >= end_sec:
            logger.info(f"Skipping {coin_id}: start_sec ({start_sec}) is after/equal to end_sec ({end_sec}).")
            continue
            
        try:
            # Fetch data
            data = fetch_prices_with_retry(coin_id, start_sec, end_sec)
            
            # Check if we have records
            prices = data.get("prices", [])
            if not prices:
                logger.info(f"No new price records returned for {coin_id}.")
                continue
                
            # Write to Bronze partitioned directory
            write_to_bronze(coin_id, data)
            
            # Get the timestamp of the last record in the prices list (index 0 is timestamp in ms)
            last_record_ms = prices[-1][0]
            state[coin_id] = last_record_ms
            
        except Exception as e:
            logger.error(f"Failed to ingest coin {coin_id}: {e}")
            
        # Be polite to the public API
        time.sleep(2)
            
    # Save updated state
    save_state(state)
    logger.info("Finished Crypto Ingestion Pipeline")


if __name__ == "__main__":
    run_ingestion()
