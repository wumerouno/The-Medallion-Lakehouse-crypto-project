# Crypto Medallion Lakehouse Platform (Project 1)

An end-to-end, batch-based data platform that processes cryptocurrency market data through a proper three-tier Medallion Architecture (Bronze → Silver → Gold) and serves it for downstream analytics.

---

## Architecture Overview

This project demonstrates a production-grade ingestion and transformation pipeline using **Python**, **Pandas**, **DuckDB**, and **dbt**.

```mermaid
flowchart LR
    API[CoinGecko API] -->|ingest_crypto.py| Bronze[(Bronze Layer: Raw JSON)]
    Bronze -->|clean_crypto.py| Silver[(Silver Layer: Partitioned Parquet)]
    Silver -->|dbt run| Gold[(Gold Layer: Star Schema)]
    
    subgraph Data Quality & Governance
        Quarantine[Quarantine Area]
        Tests[dbt Schema & Integrity Tests]
    end
    
    clean_crypto.py -->|Anomalies| Quarantine
    Gold -->|dbt test| Tests
```

### 1. Bronze Layer (Raw Ingestion)
* **Ingestion Script**: `pipelines/crypto/ingest_crypto.py`
* **Mechanism**: Incrementally fetches price, volume, and market capitalization historical candlestick ranges for **Bitcoin (BTC)**, **Ethereum (ETH)**, and **Solana (SOL)** from the CoinGecko API.
* **Resilience**: Implements exponential backoff retry logic to handle rate-limiting (HTTP 429).
* **State Management**: Tracks the last successfully ingested timestamp for each coin in `data/bronze/crypto/state.json` to ensure incremental, deduplicated fetches.
* **Format**: Stores raw JSON response payloads partitioned by coin and date: `data/bronze/crypto/coin=coin_id/yyyy=YYYY/mm=MM/dd=DD/`.

### 2. Silver Layer (Cleaned & Conformed)
* **Cleaning Script**: `pipelines/crypto/clean_crypto.py`
* **Mechanism**: Reads raw Bronze JSON files, aligns the asynchronous prices, market caps, and volumes lists on unix timestamps, and converts them to conformed types.
* **Data Quality**: Runs basic schema validations (e.g. price and volumes must be non-negative). Invalid rows are diverted into a local CSV quarantine area for operational monitoring.
* **Deduplication**: Appends new logs to any existing historical Silver records and deduplicates on `(coin_id, timestamp_ms)` (keeping the latest record by ingestion timestamp) to ensure idempotency.
* **Format**: Writes conformed Parquet partitions: `data/silver/crypto/coin_id=coin_id/year=YYYY/month=MM/`.

### 3. Gold Layer (Dimensional Warehousing)
* **Modeling Tool**: `dbt` (DuckDB adapter)
* **Analytics Engine**: DuckDB local database file: `data/gold/lakehouse.duckdb`.
* **Models**:
  * **Staging**: `stg_crypto_prices` (views overlaying the Silver Parquet partitions).
  * **Dimensions**: `dim_coins` (dimension table mapping names and ticker symbols).
  * **Facts**: `fact_crypto_prices` (fact table containing historical prices and volumes with MD5-hash surrogate keys).
* **Dual Output Formats**:
  * Local **DuckDB analytical database** file (`lakehouse.duckdb`) for SQL queries.
  * **CSV Files** (`dim_coins.csv` and `fact_crypto_prices.csv`) written directly to `data/gold/` via dbt `post-hooks` using DuckDB's native `COPY` command.

---

## Project Structure

```text
├── data/                       # Git-ignored local data lake
│   ├── bronze/                 # Raw JSON files + state.json
│   ├── silver/                 # Partitioned Parquet files
│   └── gold/                   # DuckDB database + CSV outputs
├── dbt_platform/               # dbt project directory
│   ├── models/                 # Staging and Marts SQL models
│   ├── dbt_project.yml
│   └── profiles.yml
├── pipelines/
│   └── crypto/
│       ├── ingest_crypto.py    # Bronze ingestion pipeline
│       └── clean_crypto.py     # Silver transformation pipeline
├── .venv/                      # Isolated virtual environment
├── requirements.txt            # Project python dependencies
├── query_gold.py               # Terminal helper to query final Gold data
└── README.md                   # Project documentation
```

---

## Setup & Running the Pipeline

### 1. Initialize Virtual Environment
Set up your virtual environment and install dependencies:
```powershell
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
pip install --upgrade mashumaro
```

### 2. Ingest New Data (Bronze)
Runs the incremental ingestion script:
```powershell
python pipelines/crypto/ingest_crypto.py
```

### 3. Process to Silver
Parses raw JSONs, validates rows, and writes partitioned Parquet files:
```powershell
python pipelines/crypto/clean_crypto.py
```

### 4. Build Gold Marts & Export CSVs
Executes dbt to build the warehouse tables and export tables as CSVs:
```powershell
dbt run --project-dir dbt_platform --profiles-dir dbt_platform
```

### 5. Validate Quality Assertions
Runs the 14 data quality checks:
```powershell
dbt test --project-dir dbt_platform --profiles-dir dbt_platform
```

### 6. Query the Gold Database
Runs the terminal helper to query the final database tables:
```powershell
python query_gold.py
```
