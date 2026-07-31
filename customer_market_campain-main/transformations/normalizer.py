"""
Normalizer
==========
Uses PySpark MLlib to:
  1. Min-Max scale numerical features (age, income, clv, total_spend,
     purchase_frequency, avg_order_value, recency_days, tenure_days).
  2. Binary-encode gender (Male=1, Female=0, others=−1).

Returns the normalised DataFrame plus the fitted pipeline model
(for persistence / reuse).

Assumption: Normalisation is applied to the clustering feature set only;
            raw columns are retained in the output for reporting.
"""

from pyspark.ml import Pipeline
from pyspark.ml.feature import MinMaxScaler, VectorAssembler
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from logs.logger import get_logger

log = get_logger(__name__)

NUMERICAL_FEATURES = [
    "age",
    "income",
    "clv",
    "total_spend",
    "purchase_frequency",
    "avg_order_value",
    "recency_days",
    "tenure_days",
]


def encode_gender(df: DataFrame) -> DataFrame:
    """Encode gender as numeric: Male=1, Female=0, others=-1."""
    return df.withColumn(
        "gender_encoded",
        F.when(F.lower(F.col("gender")) == "male", 1.0)
         .when(F.lower(F.col("gender")) == "female", 0.0)
         .otherwise(-1.0),
    )


def build_normalisation_pipeline(feature_cols: list[str]) -> Pipeline:
    """Build a VectorAssembler → MinMaxScaler MLlib pipeline."""
    assembler = VectorAssembler(
        inputCols=feature_cols,
        outputCol="raw_features",
        handleInvalid="keep",
    )
    scaler = MinMaxScaler(inputCol="raw_features", outputCol="scaled_features")
    return Pipeline(stages=[assembler, scaler])


def normalise(df: DataFrame):
    """
    Apply gender encoding and min-max normalisation.

    Returns:
        (normalised_df, fitted_pipeline_model)
    """
    df = encode_gender(df)
    feature_cols = NUMERICAL_FEATURES + ["gender_encoded"]
    pipeline = build_normalisation_pipeline(feature_cols)
    model = pipeline.fit(df)
    normalised = model.transform(df)
    log.info("Normalisation complete. Feature cols: %s", feature_cols)
    return normalised, model
