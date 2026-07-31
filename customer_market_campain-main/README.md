# Customer Segmentation and Market campain ETL Pipeline

A production-structured, PySpark-first ETL pipeline that ingests customer profiles and purchase history, engineers features, clusters customers into segments using K-Means (MLlib), and loads results into a SQLite reporting database plus Parquet files.

---

## Table of Contents

1. [Project Structure](#project-structure)
2. [Pipeline Architecture](#pipeline-architecture)
3. [Transformation Logic](#transformation-logic)
4. [Data Warehouse Schema](#data-warehouse-schema)
5. [Setup & Installation](#setup--installation)
6. [Running the Pipeline](#running-the-pipeline)
7. [Configuration Reference](#configuration-reference)
8. [Running Tests](#running-tests)
9. [Assumptions](#assumptions)
10. [Extending the Pipeline](#extending-the-pipeline)

---

## Project Structure

```
customer_market_campain/                          ← root (highest) directory
├── README.md
├── pyproject.toml                 ← wheel build config
├── main.py                        ← Job orchestrator
├── __init__.py  
├── config/
│   └── pipeline_config.json       ← all runtime parameters
├── api/
│   └── customer_extract.py        ← batch data taken from data folder
│   └── purchase_api.py            ← generated the purchase realted data pushed to the API hosed
├── cust_mar_camp.egg-info         ← dependencies files created while packageing the code 
├── data/                          ← auto-created at runtime
│   ├── cust_profile.csv           ← generated customer profiles
│   ├── transactions_seed.json     ← generated tx data (served by mock API)
│   ├── reporting.db               ← SQLite reporting database
│   └── data_generator/
│        └──data_gen/              ← Data Generator for the push into the UI
│   └── output/
│       ├── customer_segments/     ← Parquet output
│       └── segment_metrics/       ← Parquet output
├── dist/                          ← packaged file for distribution
├── extract/                       ← packaged file for distribution
    ├── api_extract.py             ← Data Extraction from api source
    ├── data_disk_extract.py       ← Data taken from the stored location
├── Loading/                       ← Data loaded to the DBMS source (SQL-Lite)
    ├── schema.py                  ← DDL for reporting DB
│   └── loader.py                  ← SQLite + Parquet writer
├── logs/                       ← Data loaded to the DBMS source (SQL-Lite)
    ├── logger.py                  ← Logging of the steps for hte debugging purpose
└── test/
    ├── conftest.py                ← shared SparkSession fixture
    ├── test_cleaner.py
    └── test_feat_engg.py
├── transformation/
│   │   ├── cleane.py             ← dedup, impute, standardise
│   │   ├── feature_engineering.py ← CLV, recency, join
│   │   ├── normalizer.py          ← MLlib min-max scaler + gender encode
│   │   ├── segmentor.py           ← MLlib K-Means clustering
│   │   └── aggregator.py          ← segment-level KPI rollup
├── utils/                         
    ├── spark_session.py           ← SparkSession singleton
```

---

## Pipeline Architecture

```
┌──────────────────────────────────────────────────────────────┐
│                        STAGE 0                               │
│   Data Generation (Faker)                                    │
│   cust_profile.csv  ──────────────────────────┐                 │
│   transactions_seed.json → Mock Flask API  │                 │
└────────────────────────────────────────────┼─────────────────┘
                                             │
┌────────────────────────────────────────────▼─────────────────┐
│                        STAGE 1: EXTRACTION                   │
│   customer_extractor  (CSV → Spark DataFrame)                │
│   transaction_extractor (paginated REST → Spark DataFrame)   │
└──────────────────────────────┬───────────────────────────────┘
                               │
┌──────────────────────────────▼───────────────────────────────┐
│                        STAGE 2: CLEANING                     │
│   • Deduplicate by mobile / by (mobile+date+amount+store)    │
│   • Impute missing age & income (median)                     │
│   • Standardise date formats → ISO-8601                      │
│   • Title-case & trim gender strings                         │
└──────────────────────────────┬───────────────────────────────┘
                               │
┌──────────────────────────────▼───────────────────────────────┐
│                   STAGE 3: FEATURE ENGINEERING               │
│   • Aggregate tx: total_spend, frequency, recency, AOV       │
│   • LEFT JOIN customers ← tx aggregates                      │
│   • Compute CLV = spend × (1 + freq / max(recency,1))        │
│   • Compute tenure_days from signup_date                     │
└──────────────────────────────┬───────────────────────────────┘
                               │
┌──────────────────────────────▼───────────────────────────────┐
│                     STAGE 4: NORMALISATION                   │
│   • Encode gender → numeric (Male=1, Female=0, other=−1)     │
│   • VectorAssembler → MinMaxScaler (MLlib)                   │
└──────────────────────────────┬───────────────────────────────┘
                               │
┌──────────────────────────────▼───────────────────────────────┐
│                     STAGE 5: SEGMENTATION                    │
│   • K-Means (MLlib), k=4, seed=42                            │
│   • Sort clusters by mean CLV → assign human labels          │
│   • Compute silhouette score (logged + stored)               │
└──────────────────────────────┬───────────────────────────────┘
                               │
┌──────────────────────────────▼───────────────────────────────┐
│                     STAGE 6: AGGREGATION                     │
│   • Group by segment: total_spend, avg_clv, avg_recency …    │
└──────────────────────────────┬───────────────────────────────┘
                               │
┌──────────────────────────────▼───────────────────────────────┐
│                     STAGE 7: LOADING                         │
│   • Parquet → data/output/customer_segments/                 │
│   • Parquet → data/output/segment_metrics/                   │
│   • SQLite → customer_segments, segment_metrics,             │
│              pipeline_runs tables                            │
└──────────────────────────────────────────────────────────────┘
```

---

## Transformation Logic

### Cleaning

| Issue | Strategy |
|---|---|
| Duplicate customer records | Keep first occurrence per `mobile` (window dedup) |
| Duplicate transactions | Drop exact duplicates on `(mobile, tx_date, amount, store)` |
| Missing `age` | Impute with dataset median (configurable: `mean` / `zero`) |
| Missing `income` | Impute with dataset median (configurable) |
| Missing `amount` in tx | Fill with `0.0` |
| Inconsistent date formats | Try `yyyy-MM-dd`, `MM/dd/yyyy`, `dd-MM-yyyy`, `yyyy/MM/dd` in order |
| Inconsistent gender strings | `trim()` + `initcap()` |

### Feature Engineering — CLV Formula

```
CLV = total_spend × (1 + purchase_frequency / max(recency_days, 1))
```

- **total_spend** — sum of all transaction amounts  
- **purchase_frequency** — count of transactions  
- **recency_days** — days between most recent purchase and the pipeline reference date  
  (reference date = `MAX(tx_date)` across the whole dataset for reproducibility)  
- Higher recency_days → older customer → lower CLV multiplier

### Normalisation

- **Numerical features** scaled to [0, 1] via MLlib `MinMaxScaler`  
  Features: `age`, `income`, `clv`, `total_spend`, `purchase_frequency`, `avg_order_value`, `recency_days`, `tenure_days`
- **Gender** encoded as: `Male → 1.0`, `Female → 0.0`, other → `-1.0`

### Segmentation

K-Means (MLlib) with `k=4`. Cluster IDs are ranked by mean CLV descending and mapped to:

| Rank (CLV) | Segment Label |
|---|---|
| 1st (highest) | High-Value Loyal |
| 2nd | Frequent Shoppers |
| 3rd | Occasional Buyers |
| 4th (lowest) | At-Risk / Low Engagement |

Labels are fully configurable in `config/pipeline_config.json`.

---

## Data Warehouse Schema

```sql
-- Audit log per pipeline run
pipeline_runs (
    run_id PK, started_at, finished_at, status,
    n_customers, n_transactions, k_clusters, silhouette, notes
)

-- One row per customer per run
customer_segments (
    mobile + run_id PK,
    name, age, income, gender, gender_encoded, city, signup_date,
    tenure_days, total_spend, purchase_frequency, avg_order_value,
    recency_days, clv, cluster_id, segment_name
    FK → pipeline_runs
)

-- One row per segment per run
segment_metrics (
    segment_name + run_id PK,
    cluster_id, total_customers, total_spend,
    avg_spend_per_customer, avg_clv, avg_purchase_frequency,
    avg_recency_days, avg_age, avg_income, avg_tenure_days
    FK → pipeline_runs
)
```

**Indexes:** `customer_segments(segment_name, run_id)` and `customer_segments(clv DESC)` for reporting query performance.

---

## Setup & Installation

### Prerequisites

| Requirement | Version |
|---|---|
| Python | ≥ 3.8 |
| Java (JDK) | 8 or 11 (required by PySpark) |

### Install from wheel (recommended)

```bash
# 1. Clone / unzip the project
cd ecom_etl

# 2. Build the wheel
pip install build
python -m build --wheel

# 3. Install the wheel
pip install dist/ecom_etl-1.0.0-py3-none-any.whl

# Or install directly in editable/dev mode
pip install -e ".[dev]"
```

### Verify Java is available

```bash
java -version   # Should print JDK 8 or 11
```

If Java is not installed:
```bash
# Ubuntu / Debian
sudo apt-get install openjdk-11-jdk

# macOS (Homebrew)
brew install openjdk@11

# PowerShell (Homebrew)
winget install EclipseAdoptium.Temurin.11.JDK
```

---

## Running the Pipeline

All commands must be run from the **project root** (`ecom_etl/`) so that `config/pipeline_config.json` is found correctly.

```bash
cd ecom_etl
```

### Option A — Single command (recommended)

The pipeline orchestrator handles data generation and starting the mock API automatically:

```bash
ecom-pipeline
# or
python -m ecom_etl.pipeline
```

### Option B — Step by step

```bash
# Step 1: Generate synthetic data
ecom-generate

# Step 2: Start the mock REST API (keep this terminal open)
ecom-api

# Step 3: In a second terminal, run the pipeline
ecom-pipeline
```

### Option C — Custom config path

```bash
ECOM_CONFIG=config/pipeline_config.json ecom-pipeline
```

### Expected output

```
2024-01-15 10:23:01 | INFO     | ... | Generated 1000 customer records → data/customers.csv
2024-01-15 10:23:02 | INFO     | ... | Mock API is up at http://127.0.0.1:5050
2024-01-15 10:23:04 | INFO     | ... | Extracted 1020 customer records
2024-01-15 10:23:05 | INFO     | ... | Fetched 8450 total transaction records
2024-01-15 10:23:06 | INFO     | ... | Customer dedup: 1020 → 1000 rows
2024-01-15 10:23:08 | INFO     | ... | KMeans fitted with k=4. WSSSE=...
2024-01-15 10:23:09 | INFO     | ... | Silhouette score: 0.4231
2024-01-15 10:23:10 | INFO     | ... | Wrote 1000 customer segment rows to SQLite
2024-01-15 10:23:10 | INFO     | ... | Pipeline complete in 28.3s. Run ID: run_20240115_102310_a1b2c3
```

### Querying results

```bash
sqlite3 data/reporting.db

-- View segment summary
SELECT segment_name, total_customers, total_spend, avg_clv
FROM segment_metrics
ORDER BY avg_clv DESC;

-- Top 10 high-value customers
SELECT mobile, name, clv, segment_name
FROM customer_segments
ORDER BY clv DESC
LIMIT 10;

-- All pipeline runs
SELECT run_id, started_at, status, silhouette FROM pipeline_runs;
```

---

## Configuration Reference

All settings live in `config/pipeline_config.json`:

```jsonc
{
  "pipeline": {
    "app_name": "EcomCustomerSegmentation",
    "log_level": "INFO"             // DEBUG | INFO | WARN | ERROR
  },
  "data_generation": {
    "num_customers": 1000,
    "num_transactions_per_customer_min": 1,
    "num_transactions_per_customer_max": 20,
    "customer_file": "data/customers.csv",
    "date_range_start": "2023-01-01",
    "date_range_end": "2024-12-31"
  },
  "api": {
    "host": "127.0.0.1",
    "port": 5050,
    "base_url": "http://127.0.0.1:5050",
    "page_size": 100               // records per API page
  },
  "transformation": {
    "n_clusters": 4,               // number of K-Means clusters
    "cluster_labels": { ... },     // human-readable segment names
    "missing_age_strategy": "median",   // median | mean | zero
    "missing_income_strategy": "median"
  },
  "loading": {
    "db_path": "data/reporting.db",
    "output_dir": "data/output"
  }
}
```

---

## Running Tests

```bash
# From the project root
pip install -e ".[dev]"
pytest tests/ -v --tb=short

# With coverage report
pytest tests/ -v --cov=ecom_etl --cov-report=term-missing
```

Test coverage includes:
- Customer and transaction deduplication
- Null imputation for age and income
- Multi-format date parsing and bad-date handling
- Transaction feature aggregation (spend, frequency, unique stores)
- CLV correctness for active vs. zero-transaction customers
- Left-join integrity (all customers retained)

---

## Assumptions

1. **Mock API availability**: The pipeline starts the Flask API as a subprocess. In production, replace with the real transaction endpoint URL in `config/pipeline_config.json → api.base_url`.
2. **SQLite for portability**: The reporting DB uses SQLite. Swap `loader.py`'s connection string for PostgreSQL, Azure SQL, or Redshift in production.
3. **CLV definition**: CLV is a behavioural proxy, not a predictive model. A proper predictive CLV (e.g. BG/NBD model) would require a separate modelling stage.
4. **Cluster count k=4**: Chosen as a sensible default. Use the elbow method or silhouette analysis across k=2..8 to tune for your data.
5. **Reference date**: Set to `MAX(tx_date)` in the dataset for reproducibility instead of wall-clock `today()`.
6. **Missing transactions**: Customers with no transaction history get `total_spend=0`, `clv=0`, and are assigned to a segment based on their demographic features alone.
7. **~5% null rates** and **~2% duplicate rates** are intentionally injected by the data generator to exercise cleaning logic.
8. **Java requirement**: PySpark requires a local JDK. The pipeline is cloud-agnostic and runs identically on AWS EMR, Azure Synapse Spark, GCP Dataproc, or local.

---

## Extending the Pipeline

| Goal | Where to change |
|---|---|
| Real transaction API | `config/pipeline_config.json → api.base_url` |
| More clusters | `config → transformation.n_clusters` |
| Different clustering algo | Replace `KMeans` in `segmentor.py` with `BisectingKMeans` or `GaussianMixture` |
| Add more features | `feature_engineering.py` |
| Write to PostgreSQL | `loader.py` — swap `sqlite3` for `psycopg2` / SQLAlchemy |
| Write to Delta Lake | Add `.format("delta")` writer in `loader.py` |
| Deploy on EMR / Dataproc | Replace `master("local[*]")` in `spark_session.py` with cluster master URL |
| Schedule with Airflow | Wrap `run_pipeline()` in an Airflow `PythonOperator` |
