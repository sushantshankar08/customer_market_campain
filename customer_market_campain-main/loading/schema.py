"""
Reporting Database Schema
=========================
Designed for SQLite (local) but compatible with any ANSI SQL database.

Tables:
  pipeline_runs       – audit log per pipeline execution
  customer_segments   – one row per customer with segment assignment + features
  segment_metrics     – one row per segment with aggregated KPIs
  cluster_quality     – silhouette score and config per run
"""

DDL = """
CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id          TEXT PRIMARY KEY,
    started_at      TEXT NOT NULL,
    finished_at     TEXT,
    status          TEXT NOT NULL DEFAULT 'RUNNING',
    n_customers     INTEGER,
    n_transactions  INTEGER,
    k_clusters      INTEGER,
    silhouette      REAL,
    notes           TEXT
);

CREATE TABLE IF NOT EXISTS customer_segments (
    mobile              TEXT NOT NULL,
    run_id              TEXT NOT NULL,
    name                TEXT,
    age                 REAL,
    income              REAL,
    gender              TEXT,
    gender_encoded      REAL,
    city                TEXT,
    signup_date         TEXT,
    tenure_days         INTEGER,
    total_spend         REAL,
    purchase_frequency  INTEGER,
    avg_order_value     REAL,
    recency_days        INTEGER,
    clv                 REAL,
    cluster_id          INTEGER,
    segment_name        TEXT,
    PRIMARY KEY (mobile, run_id),
    FOREIGN KEY (run_id) REFERENCES pipeline_runs(run_id)
);

CREATE TABLE IF NOT EXISTS segment_metrics (
    segment_name            TEXT NOT NULL,
    run_id                  TEXT NOT NULL,
    cluster_id              INTEGER,
    total_customers         INTEGER,
    total_spend             REAL,
    avg_spend_per_customer  REAL,
    avg_clv                 REAL,
    avg_purchase_frequency  REAL,
    avg_recency_days        REAL,
    avg_age                 REAL,
    avg_income              REAL,
    avg_tenure_days         REAL,
    PRIMARY KEY (segment_name, run_id),
    FOREIGN KEY (run_id) REFERENCES pipeline_runs(run_id)
);

CREATE INDEX IF NOT EXISTS idx_cs_segment ON customer_segments(segment_name, run_id);
CREATE INDEX IF NOT EXISTS idx_cs_clv     ON customer_segments(clv DESC);
"""
