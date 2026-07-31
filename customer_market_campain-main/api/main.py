"""
ETL Pipeline Orchestrator
=========================
Entry point that wires together all pipeline stages:

  Stage 0 — Data generation (customers CSV + seed transactions JSON)
  Stage 1 — Extraction  : customer CSV + REST API transactions
  Stage 2 — Cleaning    : dedup, impute, standardise
  Stage 3 — Feature Eng : CLV, recency, tenure, join
  Stage 4 — Normalise   : min-max scale + gender encode
  Stage 5 — Segment     : K-Means (MLlib)
  Stage 6 — Aggregate   : segment-level KPIs
  Stage 7 — Load        : SQLite + Parquet

The mock REST API must be running before Stage 1.
Run it with: ecom-api  (or python -m ecom_etl.utils.mock_api)
"""

import json
import os
import subprocess
import sys
import time
from datetime import datetime

import requests

from extract.api_extract import extract_transactions
from extract.data_disk_extract import extract_customers
from loading.loader import ReportingLoader
from transformations.aggregator import aggregate_segments
from transformations.clean import clean_customers, clean_transactions
from transformations.feature_engineering import join_and_engineer
from transformations.normalizer import normalise
from transformations.segmentor import segment
from data.data_generator.data_gen import generate_customers, generate_transactions
from logs.logger import get_logger
from utils.spark_session import get_spark

import os
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ.get("PATH", "")

log = get_logger(__name__)


def load_config(path: str = "config/pipeline_config.json") -> dict:
    print("loading the configuration from the main file!!")
    with open(path) as f:
        data_load = json.load(f)
        print("configuration being loaded are as below",data_load)
        return data_load


def wait_for_api(base_url: str, retries: int = 10, delay: int = 2) -> bool:
    """Poll the health endpoint until the API is up."""
    print("polling the data from the main file!!")
    print("base url",{base_url})
    for i in range(retries):
        try:
            r = requests.get(f"{base_url}/api/health", timeout=3)
            if r.status_code == 200:
                log.info("Mock API is up at %s", base_url)
                return True
        except Exception:
            pass
        log.info("Waiting for API… (%d/%d)", i + 1, retries)
        time.sleep(delay)
    return False


def run_pipeline(config_path: str = "config/pipeline_config.json") -> None:
    print("Inside the run pipeline within from the main file!!")
    cfg = load_config(config_path)
    started = datetime.utcnow()
    log.info("=== E-Commerce Customer Segmentation Pipeline started at %s ===", started.isoformat())

    # ------------------------------------------------------------------ #
    # Stage 0: Generate data                                               #
    # ------------------------------------------------------------------ #
    log.info("--- Stage 0: Data Generation ---")
    dg = cfg["data_generation"]
    customers_raw = generate_customers(n=dg["num_customers"], output_path=dg["customer_file"])
    generate_transactions(
        customers=customers_raw,
        output_path="data/transactions_seed.json",
        min_tx=dg["num_transactions_per_customer_min"],
        max_tx=dg["num_transactions_per_customer_max"],
        date_start=dg["date_range_start"],
        date_end=dg["date_range_end"],
    )

    # ------------------------------------------------------------------ #
    # Stage 0b: Start mock API in background                               #
    # ------------------------------------------------------------------ #
    api_cfg = cfg["api"]
    print("prinitng the api_cfg!!", api_cfg)
    log.info("--- Stage 0b: Starting Mock API ---")
    api_proc = subprocess.Popen(
        [sys.executable, "-m", "api.purchase_api"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    if not wait_for_api(api_cfg["base_url"]):
        api_proc.terminate()
        raise RuntimeError("Mock API did not start in time. Aborting.")

    # ------------------------------------------------------------------ #
    # Stage 1: Extraction                                                  #
    # ------------------------------------------------------------------ #
    log.info("--- Stage 1: Extraction ---")
    spark = get_spark(
        app_name=cfg["pipeline"]["app_name"],
        log_level=cfg["pipeline"].get("log_level", "WARN"),
    )

    customer_df = extract_customers(spark, cfg["extract"]["customer_file"])
    tx_df = extract_transactions(
        spark,
        base_url=api_cfg["base_url"],
        page_size=api_cfg["page_size"],
    )
    n_customers_raw = customer_df.count()
    n_tx_raw = tx_df.count()

    # ------------------------------------------------------------------ #
    # Stage 2: Cleaning                                                    #
    # ------------------------------------------------------------------ #
    log.info("--- Stage 2: Cleaning ---")
    t_cfg = cfg["transformation"]
    clean_c = clean_customers(
        customer_df,
        age_strategy=t_cfg["missing_age_strategy"],
        income_strategy=t_cfg["missing_income_strategy"],
    )
    clean_tx = clean_transactions(tx_df)

    # ------------------------------------------------------------------ #
    # Stage 3: Feature Engineering                                         #
    # ------------------------------------------------------------------ #
    log.info("--- Stage 3: Feature Engineering ---")
    enriched = join_and_engineer(clean_c, clean_tx)

    # ------------------------------------------------------------------ #
    # Stage 4: Normalisation                                               #
    # ------------------------------------------------------------------ #
    log.info("--- Stage 4: Normalisation ---")
    normalised, _ = normalise(enriched)

    # ------------------------------------------------------------------ #
    # Stage 5: Segmentation                                                #
    # ------------------------------------------------------------------ #
    log.info("--- Stage 5: Segmentation (K-Means k=%d) ---", t_cfg["n_clusters"])
    labels = list(t_cfg.get("cluster_labels", {}).values()) or None
    segmented, silhouette = segment(normalised, k=t_cfg["n_clusters"], labels=labels)

    # ------------------------------------------------------------------ #
    # Stage 6: Aggregation                                                 #
    # ------------------------------------------------------------------ #
    log.info("--- Stage 6: Aggregation ---")
    metrics = aggregate_segments(segmented)

    # Preview
    log.info("Segment metrics preview:")
    metrics.show(truncate=False)

    # ------------------------------------------------------------------ #
    # Stage 7: Load                                                        #
    # ------------------------------------------------------------------ #
    log.info("--- Stage 7: Loading ---")
    l_cfg = cfg["loading"]
    loader = ReportingLoader(db_path=l_cfg["db_path"], output_dir=l_cfg["output_dir"])
    #loader.start_run(k_clusters=t_cfg["n_clusters"])
    loader.write_customer_segments(segmented)
    loader.write_segment_metrics(metrics)
    loader.finish_run(
        n_customers=n_customers_raw,
        n_transactions=n_tx_raw,
        silhouette=silhouette,
    )
    loader.close()

    # Cleanup
    api_proc.terminate()
    spark.stop()

    elapsed = (datetime.utcnow() - started).total_seconds()
    log.info("=== Pipeline complete in %.1fs. Run ID: %s ===", elapsed, loader.run_id)


def main():
    """CLI entry point: ecom-pipeline"""
    print("loading config!!!")
    config_path = os.environ.get("ECOM_CONFIG", "config/pipeline_config.json")
    print("config loaded!!!")
    run_pipeline(config_path)
    print("this is just a test!!!")


if __name__ == "__main__":
    main()