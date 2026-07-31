
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from logs.logger import get_logger

log = get_logger(__name__)

# --------------------------------------------------------------------------- #
#  Customer cleaning                                                            #
# --------------------------------------------------------------------------- #

def deduplicate_customers(df: DataFrame) -> DataFrame:
    """Keep the first occurrence of each mobile number."""
    w = Window.partitionBy("mobile").orderBy(F.monotonically_increasing_id())
    deduped = (
        df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    before, after = df.count(), deduped.count()
    log.info("Customer dedup: %d → %d rows (removed %d dupes)", before, after, before - after)
    return deduped


def impute_customer_nulls(df: DataFrame, age_strategy: str = "median", income_strategy: str = "median") -> DataFrame:
    """
    Impute missing age and income.

    Strategies supported: 'median', 'mean', 'zero'.
    """
    def _stat(col_name: str, strategy: str) -> float:
        if strategy == "median":
            return df.approxQuantile(col_name, [0.5], 0.01)[0]
        elif strategy == "mean":
            return df.agg(F.mean(col_name)).collect()[0][0]
        elif strategy == "zero":
            return 0.0
        raise ValueError(f"Unknown imputation strategy: {strategy}")

    age_fill = _stat("age", age_strategy)
    income_fill = _stat("income", income_strategy)

    log.info("Imputing age=%.1f (strategy=%s), income=%.2f (strategy=%s)",
             age_fill, age_strategy, income_fill, income_strategy)

    return df.fillna({"age": age_fill, "income": income_fill})


def standardise_customers(df: DataFrame) -> DataFrame:
    """Standardise gender strings and parse signup_date."""
    return (
        df.withColumn("gender", F.initcap(F.trim(F.col("gender"))))
          .withColumn(
              "signup_date",
              F.to_date(F.col("signup_date"), "yyyy-MM-dd"),
          )
    )


def clean_customers(df: DataFrame, age_strategy: str = "median", income_strategy: str = "median") -> DataFrame:
    """Full cleaning pipeline for customer profiles."""
    df = deduplicate_customers(df)
    df = impute_customer_nulls(df, age_strategy, income_strategy)
    df = standardise_customers(df)
    return df


# --------------------------------------------------------------------------- #
#  Transaction cleaning                                                         #
# --------------------------------------------------------------------------- #

DATE_FORMATS = ["yyyy-MM-dd", "MM/dd/yyyy", "dd-MM-yyyy", "yyyy/MM/dd"]


def parse_transaction_date(df: DataFrame) -> DataFrame:
    """Try multiple date formats and produce a canonical date column."""
    result = df.withColumn("_date_parsed", F.lit(None).cast("date"))

    for fmt in DATE_FORMATS:
        result = result.withColumn(
            "_date_parsed",
            F.when(
                F.col("_date_parsed").isNull(),
                F.to_date(F.col("date"), fmt),
            ).otherwise(F.col("_date_parsed")),
        )

    unparseable = result.filter(F.col("_date_parsed").isNull()).count()
    if unparseable:
        log.warning("%d transaction rows have unparseable dates — they will be dropped.", unparseable)

    return (
        result.filter(F.col("_date_parsed").isNotNull())
              .drop("date")
              .withColumnRenamed("_date_parsed", "tx_date")
    )


def deduplicate_transactions(df: DataFrame) -> DataFrame:
    """Remove exact duplicate transaction rows."""
    before = df.count()
    deduped = df.dropDuplicates(["mobile", "tx_date", "amount", "store"])
    after = deduped.count()
    log.info("Transaction dedup: %d → %d rows (removed %d)", before, after, before - after)
    return deduped


def impute_transaction_nulls(df: DataFrame) -> DataFrame:
    """Fill missing amounts with 0.0 (assumption: missing = no purchase)."""
    return df.fillna({"amount": 0.0})


def clean_transactions(df: DataFrame) -> DataFrame:
    """Full cleaning pipeline for transactions."""
    df = parse_transaction_date(df)
    df = deduplicate_transactions(df)
    df = impute_transaction_nulls(df)
    return df
