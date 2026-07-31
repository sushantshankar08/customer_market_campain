"""
Customer Extractor
==================
Reads customer profile CSV from disk into a PySpark DataFrame.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import types as T

from logs.logger import get_logger

log = get_logger(__name__)

CUSTOMER_SCHEMA = T.StructType(
    [
        T.StructField("mobile", T.StringType(), False),
        T.StructField("name", T.StringType(), True),
        T.StructField("age", T.DoubleType(), True),
        T.StructField("income", T.DoubleType(), True),
        T.StructField("gender", T.StringType(), True),
        T.StructField("email", T.StringType(), False),
        T.StructField("city", T.StringType(), False),
        T.StructField("signup_date", T.StringType(), False)

    ]
)


def extract_customers(spark: SparkSession, file_path: str) -> DataFrame:
    """
    Extract customer profiles from a CSV file.

    Args:
        spark: Active SparkSession.
        file_path: Path to the customer CSV file.

    Returns:
        Raw customer DataFrame (schema-enforced).

    Raises:
        FileNotFoundError: If the CSV file does not exist.
    """
    import os

    if not os.path.exists(file_path):
        raise FileNotFoundError(f"Customer file not found: {file_path}")

    df = (
        spark.read.format("csv")
        .option("header", "true")
        .option("nullValue", "")
        .schema(CUSTOMER_SCHEMA)
        .load(file_path)
    )

    count = df.count()
    log.info("Extracted %d customer records from %s", count, file_path)
    return df