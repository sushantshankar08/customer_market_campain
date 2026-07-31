"""Tests for feature engineering."""
import pytest
from pyspark.sql import functions as F
from pyspark.sql import types as T

from ecom_etl.transformation.feature_engineering import (
    compute_transaction_features,
    join_and_engineer,
)

CUSTOMER_SCHEMA = T.StructType([
    T.StructField("mobile", T.StringType()),
    T.StructField("name", T.StringType()),
    T.StructField("age", T.DoubleType()),
    T.StructField("income", T.DoubleType()),
    T.StructField("gender", T.StringType()),
    T.StructField("email", T.StringType()),
    T.StructField("city", T.StringType()),
    T.StructField("signup_date", T.DateType()),
    T.StructField("tenure_days", T.IntegerType()),
])

TX_SCHEMA = T.StructType([
    T.StructField("mobile", T.StringType()),
    T.StructField("tx_date", T.DateType()),
    T.StructField("amount", T.DoubleType()),
    T.StructField("store", T.StringType()),
])


def make_customers(spark):
    from datetime import date
    data = [
        ("9001", "Alice", 30.0, 60000.0, "Female", "a@a.com", "Mumbai",
         date(2020, 1, 1), 1460),
        ("9002", "Bob", 45.0, 90000.0, "Male", "b@b.com", "Delhi",
         date(2019, 6, 1), 1670),
        ("9003", "Carol", 28.0, 45000.0, "Female", "c@c.com", "Pune",
         date(2021, 3, 1), 1026),
    ]
    return spark.createDataFrame(data, schema=CUSTOMER_SCHEMA)


def make_transactions(spark):
    from datetime import date
    data = [
        ("9001", date(2023, 1, 10), 200.0, "TechZone"),
        ("9001", date(2023, 6, 15), 350.0, "FashionHub"),
        ("9002", date(2023, 3, 20), 1500.0, "LuxuryBay"),
        ("9002", date(2023, 9, 1), 800.0, "TechZone"),
    ]
    return spark.createDataFrame(data, schema=TX_SCHEMA)


class TestComputeTransactionFeatures:
    def test_aggregates_correctly(self, spark):
        tx = make_transactions(spark)
        result = compute_transaction_features(tx)
        assert result.count() == 2  # only 2 unique mobiles have transactions

        alice = result.filter(F.col("mobile") == "9001").collect()[0]
        assert alice["total_spend"] == pytest.approx(550.0, abs=0.01)
        assert alice["purchase_frequency"] == 2

    def test_unique_stores(self, spark):
        tx = make_transactions(spark)
        result = compute_transaction_features(tx)
        bob = result.filter(F.col("mobile") == "9002").collect()[0]
        assert bob["unique_stores"] == 2


class TestJoinAndEngineer:
    def test_all_customers_present(self, spark):
        customers = make_customers(spark)
        tx = make_transactions(spark)
        result = join_and_engineer(customers, tx)
        assert result.count() == 3  # Carol has no tx but must be retained

    def test_no_tx_customer_zero_spend(self, spark):
        customers = make_customers(spark)
        tx = make_transactions(spark)
        result = join_and_engineer(customers, tx)
        carol = result.filter(F.col("mobile") == "9003").collect()[0]
        assert carol["total_spend"] == 0.0
        assert carol["purchase_frequency"] == 0

    def test_clv_positive_for_active_customer(self, spark):
        customers = make_customers(spark)
        tx = make_transactions(spark)
        result = join_and_engineer(customers, tx)
        alice = result.filter(F.col("mobile") == "9001").collect()[0]
        assert alice["clv"] > 0