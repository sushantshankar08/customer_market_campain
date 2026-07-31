"""
Segmentor
=========
Applies K-Means clustering (PySpark MLlib) to the normalised feature vector,
then assigns human-readable segment labels.

The number of clusters k is configurable (default 4).
Segment labels are mapped from cluster IDs ordered by descending mean CLV:
  highest-CLV cluster  → "High-Value Loyal"
  next                 → "Frequent Shoppers"
  next                 → "Occasional Buyers"
  lowest               → "At-Risk / Low Engagement"

Silhouette score (on Euclidean distance) is computed and logged for
cluster quality assessment.

Assumption: For small datasets (<= 50k rows) the silhouette computation is
            exact; for larger datasets a sample of 50k is used to keep
            runtime manageable.
"""

from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from logs.logger import get_logger

log = get_logger(__name__)

DEFAULT_LABELS = [
    "High-Value Loyal",
    "Frequent Shoppers",
    "Occasional Buyers",
    "At-Risk / Low Engagement",
]


def train_kmeans(df: DataFrame, k: int = 4, seed: int = 42):
    """
    Fit a KMeans model on 'scaled_features'.

    Returns:
        (model, predictions_df)
    """
    kmeans = KMeans(featuresCol="scaled_features", predictionCol="cluster_id", k=k, seed=seed)
    model = kmeans.fit(df)
    predictions = model.transform(df)
    log.info("KMeans fitted with k=%d. WSSSE=%.4f", k, model.summary.trainingCost)
    return model, predictions


def compute_silhouette(predictions: DataFrame) -> float:
    """Compute silhouette score on up to 50k rows."""
    n = predictions.count()
    sample = predictions if n <= 50_000 else predictions.sample(fraction=50_000 / n, seed=42)
    evaluator = ClusteringEvaluator(
        featuresCol="scaled_features",
        predictionCol="cluster_id",
        metricName="silhouette",
        distanceMeasure="squaredEuclidean",
    )
    score = evaluator.evaluate(sample)
    log.info("Silhouette score (squared Euclidean): %.4f", score)
    return score


def assign_labels(predictions: DataFrame, k: int, labels: list[str]) -> DataFrame:
    """
    Map cluster_id → segment_name.

    Ordering: sort cluster IDs by mean CLV descending, then assign labels
    in order (highest CLV first).
    """
    if len(labels) < k:
        # Extend with generic labels if not enough provided
        labels = labels + [f"Segment-{i}" for i in range(len(labels), k)]

    # Compute mean CLV per cluster
    clv_by_cluster = (
        predictions.groupBy("cluster_id")
                   .agg(F.mean("clv").alias("mean_clv"))
                   .orderBy(F.desc("mean_clv"))
                   .collect()
    )

    # Build mapping: cluster_id → label
    mapping = {row["cluster_id"]: labels[rank] for rank, row in enumerate(clv_by_cluster)}
    log.info("Cluster → Segment mapping: %s", mapping)

    # Build a Spark map expression
    map_expr = F.create_map(*[v for pair in mapping.items() for v in (F.lit(pair[0]), F.lit(pair[1]))])
    return predictions.withColumn("segment_name", map_expr[F.col("cluster_id")])


def segment(df: DataFrame, k: int = 4, labels: list[str] = None) -> tuple[DataFrame, float]:
    """
    Full segmentation pipeline.

    Args:
        df: DataFrame with 'scaled_features' column.
        k: Number of clusters.
        labels: Human-readable segment names (ordered high-value first).

    Returns:
        (segmented_df, silhouette_score)
    """
    if labels is None:
        labels = DEFAULT_LABELS

    _, predictions = train_kmeans(df, k=k)
    silhouette = compute_silhouette(predictions)
    result = assign_labels(predictions, k=k, labels=labels)
    return result, silhouette
