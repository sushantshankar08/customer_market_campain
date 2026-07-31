"""
Feature Engineering
===================
Joins customer profiles with transaction history, then computes:

  CLV (Customer Lifetime Value)
    CLV = total_spend * (1 + purchase_frequency / recency_days)

  Where:
    - total_spend       : sum of all transaction amounts
    - purchase_frequency: total number of transactions
    - recency_days      : days since the most recent purchase
      (capped at 1 to avoid divide-by-zero; higher recency = older = lower CLV)

  Also computes:
    - avg_order_value   : total_spend / purchase_frequency
    - recency_days      : days between latest purchase and pipeline run date
    - tenure_days       : days since customer signup

Assumptions:
  - Customers with no transactions get total_spend=0, frequency=0, CLV=0.
  - Pipeline run date is derived from the latest transaction date in the dataset
    (avoids dependency on wall-clock time for reproducibility).
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from logs.logger import get_logger

log = get_logger(__name__)


def compute_transaction_features(tx_df: DataFrame) -> DataFrame:
    """
    Aggregate transaction data per customer.

    Returns a DataFrame with columns:
      mobile, total_spend, purchase_frequency, last_purchase_date,
      first_purchase_date, avg_order_value, unique_stores
    """
    agg = tx_df.groupBy("mobile").agg(
        F.round(F.sum("amount"), 2).alias("total_spend"),
        F.count("*").alias("purchase_frequency"),
        F.max("tx_date").alias("last_purchase_date"),
        F.min("tx_date").alias("first_purchase_date"),
        F.round(F.avg("amount"), 2).alias("avg_order_value"),
        F.countDistinct("store").alias("unique_stores"),
    )
    return agg


def compute_clv(df: DataFrame, reference_date_col: str = "reference_date") -> DataFrame:
    """
    Add CLV column to a DataFrame that already has tx feature columns.

    CLV = total_spend * (1 + purchase_frequency / max(recency_days, 1))
    """
    df = df.withColumn(
        "recency_days",
        F.datediff(F.col(reference_date_col), F.col("last_purchase_date")),
    )
    df = df.withColumn(
        "clv",
        F.round(
            F.col("total_spend") * (1 + F.col("purchase_frequency") / F.greatest(F.col("recency_days"), F.lit(1))),
            2,
        ),
    )
    return df


def compute_tenure(df: DataFrame) -> DataFrame:
    """Add tenure_days = days between signup_date and reference_date."""
    return df.withColumn(
        "tenure_days",
        F.datediff(F.col("reference_date"), F.col("signup_date")),
    )


def join_and_engineer(customer_df: DataFrame, tx_df: DataFrame) -> DataFrame:
    """
    Full feature-engineering pipeline.

    1. Aggregate transactions per customer.
    2. Left-join customer profiles with tx aggregates.
    3. Fill missing tx columns with 0 for customers with no transactions.
    4. Compute reference_date (max last_purchase_date in dataset).
    5. Compute recency_days, CLV, tenure_days.

    Returns enriched customer DataFrame.
    """
    # Step 1: aggregate transactions
    tx_agg = compute_transaction_features(tx_df)

    # Step 2: left join — keep all customers even with no tx history
    df = customer_df.join(tx_agg, on="mobile", how="left")

    # Step 3: fill nulls for tx columns
    df = df.fillna(
        {
            "total_spend": 0.0,
            "purchase_frequency": 0,
            "avg_order_value": 0.0,
            "unique_stores": 0,
        }
    )

    # Step 4: reference date = latest purchase date across all customers
    reference_date = tx_df.agg(F.max("tx_date")).collect()[0][0]
    log.info("Reference date for recency/CLV: %s", reference_date)
    df = df.withColumn("reference_date", F.lit(reference_date).cast("date"))

    # Step 5: recency & CLV
    df = df.withColumn(
        "last_purchase_date",
        F.coalesce(F.col("last_purchase_date"), F.col("reference_date")),
    )
    df = compute_clv(df, reference_date_col="reference_date")
    df = compute_tenure(df)

    log.info("Feature engineering complete — %d enriched customer rows.", df.count())
    return df
