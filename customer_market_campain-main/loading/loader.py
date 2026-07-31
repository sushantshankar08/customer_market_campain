"""
Loader
======
Writes pipeline outputs to:
  1. SQLite reporting database (customer_segments, segment_metrics, pipeline_runs).
  2. Parquet files under output_dir/ for downstream consumption.

The SQLite loader converts PySpark DataFrames to Pandas before writing
(acceptable for result-set sizes; raw data remains in Spark throughout).

Assumption: The reporting database is local SQLite for portability. In a
            production setting swap the connection string for PostgreSQL /
            Azure SQL / Redshift etc.
"""

import os
import sqlite3
import uuid
from datetime import datetime

from pyspark.sql import DataFrame

from loading.schema import DDL
from logs.logger import get_logger

log = get_logger(__name__)

CUSTOMER_COLS = [
    "mobile", "name", "age", "income", "gender", "gender_encoded",
    "city", "signup_date", "tenure_days", "total_spend",
    "purchase_frequency", "avg_order_value", "recency_days",
    "clv", "cluster_id", "segment_name",
]

SEGMENT_COLS = [
    "segment_name", "cluster_id", "total_customers", "total_spend",
    "avg_spend_per_customer", "avg_clv", "avg_purchase_frequency",
    "avg_recency_days", "avg_age", "avg_income", "avg_tenure_days",
]


def _ensure_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(DDL)
    conn.commit()


def generate_run_id() -> str:
    return f"run_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"


class ReportingLoader:
    """Handles all writes to the reporting database."""

    def __init__(self, db_path: str, output_dir: str):
        self.db_path = db_path
        self.output_dir = output_dir
        os.makedirs(os.path.dirname(db_path) if os.path.dirname(db_path) else ".", exist_ok=True)
        os.makedirs(output_dir, exist_ok=True)
        self.run_id = generate_run_id()
        self._conn = sqlite3.connect(db_path)
        _ensure_schema(self._conn)
        log.info("Reporting DB initialised at %s — run_id=%s", db_path, self.run_id)

    # ------------------------------------------------------------------ #
    #  Pipeline run management                                             #
    # ------------------------------------------------------------------ #

    def start_run(self, k_clusters: int) -> None:
        self._conn.execute(
            """
            INSERT INTO pipeline_runs (run_id, started_at, status, k_clusters)
            VALUES (?, ?, 'RUNNING', ?)
            """,
            (self.run_id, datetime.utcnow().isoformat(), k_clusters),
        )
        self._conn.commit()

    def finish_run(self, n_customers: int, n_transactions: int, silhouette: float, status: str = "SUCCESS") -> None:
        self._conn.execute(
            """
            UPDATE pipeline_runs
            SET finished_at=?, status=?, n_customers=?, n_transactions=?, silhouette=?
            WHERE run_id=?
            """,
            (
                datetime.utcnow().isoformat(),
                status,
                n_customers,
                n_transactions,
                round(silhouette, 6),
                self.run_id,
            ),
        )
        self._conn.commit()
        log.info("Run %s marked %s.", self.run_id, status)

    # ------------------------------------------------------------------ #
    #  Data writers                                                        #
    # ------------------------------------------------------------------ #

    def write_customer_segments(self, df: DataFrame) -> None:
        """Write customer-level segment data to SQLite and Parquet."""
        # Select only the columns we want to persist
        cols = [c for c in CUSTOMER_COLS if c in df.columns]
        subset = df.select(cols)

        # Parquet write (keep in Spark)
        parquet_path = os.path.join(self.output_dir, "customer_segments")
        subset.write.mode("overwrite").parquet(parquet_path)
        log.info("Customer segments Parquet → %s", parquet_path)

        # SQLite write (via Pandas)
        pdf = subset.toPandas()
        pdf["run_id"] = self.run_id
        pdf["signup_date"] = pdf["signup_date"].astype(str)

        pdf.to_sql(
            "customer_segments",
            self._conn,
            if_exists="append",
            index=False,
            method="multi",
            chunksize=500,
        )
        self._conn.commit()
        log.info("Wrote %d customer segment rows to SQLite.", len(pdf))

    def write_segment_metrics(self, df: DataFrame) -> None:
        """Write segment-level metrics to SQLite and Parquet."""
        cols = [c for c in SEGMENT_COLS if c in df.columns]
        subset = df.select(cols)

        parquet_path = os.path.join(self.output_dir, "segment_metrics")
        subset.write.mode("overwrite").parquet(parquet_path)
        log.info("Segment metrics Parquet → %s", parquet_path)

        pdf = subset.toPandas()
        pdf["run_id"] = self.run_id
        pdf.to_sql(
            "segment_metrics",
            self._conn,
            if_exists="append",
            index=False,
            method="multi",
        )
        self._conn.commit()
        log.info("Wrote %d segment metric rows to SQLite.", len(pdf))

    def close(self) -> None:
        self._conn.close()
