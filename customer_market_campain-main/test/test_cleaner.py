"""Tests for the cleaner module."""
import pytest
from pyspark.sql import Row
from pyspark.sql import types as T

from ecom_etl.transformation.cleaner import (
    clean_customers,
    clean_transactions,
    deduplicate_customers,
    deduplicate_transactions,
    impute_customer_nulls,
    parse_transaction_date,
)


class TestDeduplicateCustomers:
    def test_removes_duplicate_mobiles(self, spark):
        data = [
            Row(mobile="9000000001", name="Alice", age=30.0, income=50000.0, gender="Female",
                email="a@a.com", city="Mumbai", signup_date="2023-01-01"),
            Row(mobile="9000000001", name="Alice", age=30.0, income=50000.0, gender="Female",
                email="a@a.com", city="Mumbai", signup_date="2023-01-01"),
            Row(mobile="9000000002", name="Bob", age=25.0, income=40000.0, gender="Male",
                email="b@b.com", city="Delhi", signup_date="2023-03-01"),
        ]
        df = spark.createDataFrame(data)
        result = deduplicate_customers(df)
        assert result.count() == 2

    def test_no_dupes_unchanged(self, spark):
        data = [
            Row(mobile="9000000001", name="Alice", age=30.0, income=50000.0, gender="Female",
                email="a@a.com", city="Mumbai", signup_date="2023-01-01"),
            Row(mobile="9000000002", name="Bob", age=25.0, income=40000.0, gender="Male",
                email="b@b.com", city="Delhi", signup_date="2023-03-01"),
        ]
        df = spark.createDataFrame(data)
        result = deduplicate_customers(df)
        assert result.count() == 2


class TestImputeCustomerNulls:
    def test_imputes_null_age(self, spark):
        data = [
            Row(mobile="9001", name="A", age=None, income=50000.0, gender="Male",
                email="", city="", signup_date="2023-01-01"),
            Row(mobile="9002", name="B", age=30.0, income=50000.0, gender="Male",
                email="", city="", signup_date="2023-01-01"),
            Row(mobile="9003", name="C", age=40.0, income=50000.0, gender="Male",
                email="", city="", signup_date="2023-01-01"),
        ]
        schema = T.StructType([
            T.StructField("mobile", T.StringType()),
            T.StructField("name", T.StringType()),
            T.StructField("age", T.DoubleType()),
            T.StructField("income", T.DoubleType()),
            T.StructField("gender", T.StringType()),
            T.StructField("email", T.StringType()),
            T.StructField("city", T.StringType()),
            T.StructField("signup_date", T.StringType()),
        ])
        df = spark.createDataFrame(data, schema=schema)
        result = impute_customer_nulls(df)
        null_ages = result.filter(result.age.isNull()).count()
        assert null_ages == 0

    def test_imputes_null_income(self, spark):
        data = [
            Row(mobile="9001", name="A", age=30.0, income=None, gender="Male",
                email="", city="", signup_date="2023-01-01"),
            Row(mobile="9002", name="B", age=25.0, income=60000.0, gender="Male",
                email="", city="", signup_date="2023-01-01"),
        ]
        schema = T.StructType([
            T.StructField("mobile", T.StringType()),
            T.StructField("name", T.StringType()),
            T.StructField("age", T.DoubleType()),
            T.StructField("income", T.DoubleType()),
            T.StructField("gender", T.StringType()),
            T.StructField("email", T.StringType()),
            T.StructField("city", T.StringType()),
            T.StructField("signup_date", T.StringType()),
        ])
        df = spark.createDataFrame(data, schema=schema)
        result = impute_customer_nulls(df)
        null_incomes = result.filter(result.income.isNull()).count()
        assert null_incomes == 0


class TestParseTransactionDate:
    def test_parses_iso_dates(self, spark):
        from pyspark.sql import types as T2
        data = [{"mobile": "9001", "date": "2023-06-15", "amount": 100.0, "store": "TechZone"}]
        df = spark.createDataFrame(data)
        result = parse_transaction_date(df)
        assert "tx_date" in result.columns
        assert result.count() == 1

    def test_drops_unparseable_dates(self, spark):
        data = [
            {"mobile": "9001", "date": "2023-06-15", "amount": 100.0, "store": "TechZone"},
            {"mobile": "9002", "date": "not-a-date", "amount": 50.0, "store": "BookWorld"},
        ]
        df = spark.createDataFrame(data)
        result = parse_transaction_date(df)
        assert result.count() == 1


class TestDeduplicateTransactions:
    def test_removes_exact_dupes(self, spark):
        from pyspark.sql import functions as F
        data = [
            {"mobile": "9001", "tx_date": "2023-01-10", "amount": 200.0, "store": "TechZone"},
            {"mobile": "9001", "tx_date": "2023-01-10", "amount": 200.0, "store": "TechZone"},
            {"mobile": "9002", "tx_date": "2023-02-01", "amount": 50.0, "store": "BookWorld"},
        ]
        df = spark.createDataFrame(data).withColumn("tx_date", F.to_date("tx_date"))
        result = deduplicate_transactions(df)
        assert result.count() == 2