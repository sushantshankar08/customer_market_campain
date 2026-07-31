"""
Aggregator
==========
Produces segment-level summary metrics from the segmented customer DataFrame.

Output columns:
  segment_name, cluster_id,
  total_customers, total_spend, avg_spend_per_customer,
  avg_clv, avg_purchase_frequency, avg_recency_days,
  avg_age, avg_income, avg_tenure_days
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from logs.logger import get_logger

log = get_logger(__name__)


def aggregate_segments(df: DataFrame) -> DataFrame:
    """Aggregate customer metrics by segment."""
    agg = (
        df.groupBy("segment_name", "cluster_id")
          .agg(
              F.count("mobile").alias("total_customers"),
              F.round(F.sum("total_spend"), 2).alias("total_spend"),
              F.round(F.avg("total_spend"), 2).alias("avg_spend_per_customer"),
              F.round(F.avg("clv"), 2).alias("avg_clv"),
              F.round(F.avg("purchase_frequency"), 2).alias("avg_purchase_frequency"),
              F.round(F.avg("recency_days"), 1).alias("avg_recency_days"),
              F.round(F.avg("age"), 1).alias("avg_age"),
              F.round(F.avg("income"), 2).alias("avg_income"),
              F.round(F.avg("tenure_days"), 1).alias("avg_tenure_days"),
          )
          .orderBy("cluster_id")
    )
    log.info("Segment aggregation complete — %d segments.", agg.count())
    return agg
