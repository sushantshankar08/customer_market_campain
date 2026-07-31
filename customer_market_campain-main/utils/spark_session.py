"""Singleton SparkSession factory."""
from pyspark.sql import SparkSession

from logs.logger import get_logger

log = get_logger(__name__)


def get_spark(app_name: str = "EcomETL", log_level: str = "WARN") -> SparkSession:
    """Return (or create) a SparkSession."""
    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        # Optimise for small-to-medium local runs
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel(log_level)
    log.info("SparkSession ready — version %s", spark.version)
    return spark