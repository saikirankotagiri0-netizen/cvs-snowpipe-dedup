"""
Silver — Snowpipe Duplicate Handler
====================================
Snowpipe uses at-least-once delivery. When Kinesis retries a batch
(network blip, timeout, etc.) the same records land in Bronze again.

We saw two patterns at CVS:

  Type A — exact dupes
    Identical rows. Safe to drop, no information lost.

  Type B — conflicting updates
    Same claim_id, different paid_amount or copay.
    Payer sends a correction after adjudication.
    We can't silently drop these — compliance needs to know.
    Strategy: keep the latest version, write the older one to
    review_queue with a conflict_reason so the claims team can verify.

This module handles both. Bronze stays append-only (raw truth).
Silver gets one clean row per claim_id, plus a review_queue for
anything that smelled like a Type B.
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, count, row_number, current_timestamp, lit
)
from pyspark.sql.window import Window
import logging

logger = logging.getLogger(__name__)


def get_spark(app_name="Silver_CVS_Dedup") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


def drop_exact_dupes(df: DataFrame) -> DataFrame:
    """
    Type A: drop rows that are identical on every business column.
    Keep one copy. The duplicate just means Snowpipe fired twice.
    """
    business_cols = [
        "claim_id", "member_id", "record_type", "drug_name",
        "pharmacy", "payer", "billed_amount", "paid_amount",
        "copay", "claim_status", "fill_date",
    ]
    before = df.count()
    df_deduped = df.dropDuplicates(business_cols)
    after = df_deduped.count()
    logger.info(f"Type A dupes dropped: {before - after}")
    return df_deduped


def split_conflicts(df: DataFrame):
    """
    Type B: same claim_id appears more than once after exact-dupe removal.
    That means something changed between deliveries.

    Returns:
        df_clean      — one row per claim_id (latest ingested_at wins)
        df_review     — the older conflicting rows, tagged for review
    """
    window_latest = Window.partitionBy("claim_id").orderBy(col("ingested_at").desc())
    window_all    = Window.partitionBy("claim_id")

    df_ranked = (
        df
        .withColumn("_rn",           row_number().over(window_latest))
        .withColumn("_claim_count",  count("claim_id").over(window_all))
    )

    # Clean: latest record for claims that had conflicts, all records for non-conflicts
    df_clean = (
        df_ranked
        .filter(col("_rn") == 1)
        .drop("_rn", "_claim_count")
        .withColumn("_dedup_strategy", lit("latest_wins"))
        .withColumn("_processed_at",   current_timestamp())
    )

    # Review queue: older records from conflicted claims only
    df_review = (
        df_ranked
        .filter((col("_claim_count") > 1) & (col("_rn") > 1))
        .drop("_rn", "_claim_count")
        .withColumn(
            "conflict_reason",
            lit("CONFLICTING_UPDATE_SAME_CLAIM_ID")
        )
        .withColumn("_flagged_at", current_timestamp())
    )

    type_b_count = df_review.count()
    logger.info(f"Type B conflicts flagged for review: {type_b_count}")

    return df_clean, df_review


def run(
    spark:       SparkSession,
    bronze_path: str,
    silver_path: str,
    review_path: str,
) -> dict:

    logger.info(f"Reading Bronze: {bronze_path}")
    df_bronze = spark.read.format("delta").load(bronze_path)
    raw_count = df_bronze.count()
    logger.info(f"Bronze row count: {raw_count}")

    df_no_exact = drop_exact_dupes(df_bronze)
    df_clean, df_review = split_conflicts(df_no_exact)

    clean_count  = df_clean.count()
    review_count = df_review.count()

    # Silver — one clean row per claim_id
    (
        df_clean.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(silver_path)
    )
    logger.info(f"Silver written: {clean_count} rows → {silver_path}")

    # Review queue — append so claims team can see history
    (
        df_review.write
        .format("delta")
        .mode("append")
        .save(review_path)
    )
    logger.info(f"Review queue written: {review_count} rows → {review_path}")

    return {
        "bronze_raw":       raw_count,
        "after_type_a_drop": df_no_exact.count(),
        "silver_clean":     clean_count,
        "review_flagged":   review_count,
    }


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(message)s")

    BRONZE = "delta/bronze/cvs_claims"
    SILVER = "delta/silver/cvs_claims"
    REVIEW = "delta/silver/review_queue"

    spark  = get_spark()
    stats  = run(spark, BRONZE, SILVER, REVIEW)

    print("\n── Dedup Summary ──────────────────────────────")
    for k, v in stats.items():
        print(f"  {k:<25} {v}")

    print("\n── Sample Silver (clean) ──")
    spark.read.format("delta").load(SILVER).show(5, truncate=False)

    print("\n── Sample Review Queue ──")
    spark.read.format("delta").load(REVIEW) \
        .select("claim_id", "paid_amount", "copay", "ingested_at", "conflict_reason") \
        .show(10, truncate=False)

    spark.stop()
