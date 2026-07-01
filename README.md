# Live Crypto API Medallion Lakehouse (API & Incremental Ingestion)

An end-to-end data platform that incrementally ingests live market price records for Bitcoin, Ethereum, and Solana from the CoinGecko API, conforms them into clean Parquet partitions, and models them into a dimensional warehouse using dbt.

---

## 1. Project Overview & Objective
This project was built to solve the challenges of **incremental ingestion from rate-limited APIs**. It builds an automated, idempotent data pipeline that tracks ingestion cursors to avoid redundant API requests, cleans raw payloads, and serves conformed analytics.

### Key Features
*   **Rate-Limit Management**: Implements exponential backoff retry logic.
*   **Incremental State Cursor**: Stores last-ingested timestamps dynamically in `state.json` to fetch only new records.
*   **Idempotency**: Deduplicates incoming logs against historical records.
*   **DQ Enforced Marts**: Enforces 14 distinct data quality tests.

---

## 2. Architecture Diagram

```
                     +---------------------------------------+
                     |             CoinGecko API             |
                     |  (REST Endpoint with Rate Limiting)   |
                     +-------------------+-------------------+
                                         |
                                         v [ingest_crypto.py - Cursor State Check]
                     +-------------------+-------------------+
                     |         Bronze Ingestion Layer        |
                     |     (Raw JSON files by partition)     |
                     +-------------------+-------------------+
                                         |
                                         v [clean_crypto.py - Folder Clear & Deduplication]
                     +-------------------+-------------------+
                     |         Silver Conformed Layer        |
                     |     (Clean Partitioned Parquets)      |
                     +-------------------+-------------------+
                                         |
                                         v [dbt run - DuckDB OLAP Engine]
                     +-------------------+-------------------+
                     |          Gold Warehouse Layer         |
                     | (dim_coins, fact_crypto_prices in db) |
                     +-------------------+-------------------+
                                         |
                                         v [dbt post-hook]
                     +-------------------+-------------------+
                     |           CSV Exports                 |
                     |     (Static analysis spreadsheets)    |
                     +---------------------------------------+
```

---

## 3. Design Document & Technical Decisions

### Why DuckDB over SQLite or PostgreSQL?
*   **Vectorized Execution**: Unlike SQLite or PostgreSQL (which are transactional row-oriented OLTP databases), DuckDB is an embeddable columnar OLAP database. This makes it orders of magnitude faster at executing analytical aggregation queries (`AVG`, `SUM`, `GROUP BY`) over millions of rows.
*   **Direct Parquet Querying**: DuckDB natively queries Parquet files directly from disk without requiring a running database server, which simplifies local development.

### Why dbt (Data Build Tool)?
*   **Separation of Concerns**: It separates the data transformation layer from ingestion.
*   **Testing & Modularity**: Allows writing data quality tests directly in YAML files (asserting uniqueness, non-nulls, and referential integrity) and automatically handles model dependencies.

### Alternatives Considered
*   *Alternative 1: Custom SQL scripts*: Writing pure Python scripts with SQL strings is error-prone, lacks dependency resolution, and is difficult to test. dbt replaces this with compiler validation.
*   *Alternative 2: Pandas in-memory analysis*: Pandas does not scale well as the dataset grows and lacks a SQL interface for BI tools. Using DuckDB as the backend database guarantees SQL compatibility.

---

## 4. Lessons Learned & Troubleshooting

### What Went Wrong & How It Was Solved
*   **Challenge: Windows File Locking (`Access Denied`)**:
    *   *Symptom*: During sequential runs of the pipeline, Python would throw a permission error when attempting to clear out old Parquet partitions.
    *   *Root Cause*: The PyArrow engine kept file handles open in memory after reading the existing Silver data, blocking Windows from deleting or modifying the directory.
    *   *Solution*: Redesigned `clean_crypto.py` as a **clean batch refresh** from Bronze. Since Bronze files are preserved as persistent JSON logs, we do not need to read the Silver Parquet folder before writing. Eliminating the Silver read step released the locks and resolved the error.
*   **Challenge: Rate Limits & API Throttling**:
    *   *Symptom*: Ingesting historical prices occasionally triggered HTTP 429 errors.
    *   *Solution*: Wrapped requests in a backoff decorator that sleeps progressively longer (1s, 2s, 4s, etc.) when throttled.

---

## 5. Execution Instructions

### Prerequisites
- Python 3.8+ installed.

### Setup & Run
```bash
# 1. Initialize environment
python -m venv .venv
.venv\Scripts\pip install -r requirements.txt

# 2. Run the orchestrator (Runs entire Medallion pipeline end-to-end)
.venv\Scripts\python orchestrator.py
```
