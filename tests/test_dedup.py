"""
Tests for Silver dedup logic.

Written around the actual scenarios we debugged at CVS:
  - Snowpipe retry dropping exact dupes correctly
  - Payer adjudication corrections being flagged, not silently dropped
  - Edge case: claim with 3 deliveries (1 exact dupe + 1 correction)
  - Make sure non-duplicate claims are never touched

Run: pytest tests/ -v
"""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType
)
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from src.silver.dedup import drop_exact_dupes, split_conflicts

# ── Session ───────────────────────────────────────────────────────────────────

@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder
        .master("local[1]")
        .appName("test_cvs_dedup")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )

# ── Schema + helpers ──────────────────────────────────────────────────────────

SCHEMA = StructType([
    StructField("claim_id",      StringType(),  True),
    StructField("member_id",     StringType(),  True),
    StructField("record_type",   StringType(),  True),
    StructField("drug_name",     StringType(),  True),
    StructField("pharmacy",      StringType(),  True),
    StructField("payer",         StringType(),  True),
    StructField("billed_amount", DoubleType(),  True),
    StructField("paid_amount",   DoubleType(),  True),
    StructField("copay",         DoubleType(),  True),
    StructField("claim_status",  StringType(),  True),
    StructField("fill_date",     StringType(),  True),
    StructField("ingested_at",   StringType(),  True),
    StructField("source_system", StringType(),  True),
])

T1 = "2024-06-01 10:00:00"
T2 = "2024-06-01 10:45:00"   # 45 min later — payer correction window
T3 = "2024-06-01 14:00:00"

BASE = {
    "claim_id":      "CLM0000001",
    "member_id":     "MBR000042",
    "record_type":   "CLAIM",
    "drug_name":     "Metformin 500mg",
    "pharmacy":      "CVS #1042",
    "payer":         "Aetna",
    "billed_amount": 120.0,
    "paid_amount":   85.0,
    "copay":         15.0,
    "claim_status":  "PAID",
    "fill_date":     "2024-06-01 09:00:00",
    "ingested_at":   T1,
    "source_system": "SNOWPIPE_KINESIS",
}


# ── Type A tests ──────────────────────────────────────────────────────────────

class TestTypeAExactDupes:

    def test_exact_dupe_removed(self, spark):
        # Snowpipe fired twice — identical row
        rows = [BASE.copy(), BASE.copy()]
        df = spark.createDataFrame(rows, SCHEMA)
        result = drop_exact_dupes(df)
        assert result.count() == 1

    def test_non_dupe_untouched(self, spark):
        row1 = {**BASE, "claim_id": "CLM0000001"}
        row2 = {**BASE, "claim_id": "CLM0000002"}
        df = spark.createDataFrame([row1, row2], SCHEMA)
        result = drop_exact_dupes(df)
        assert result.count() == 2

    def test_three_copies_become_one(self, spark):
        rows = [BASE.copy(), BASE.copy(), BASE.copy()]
        df = spark.createDataFrame(rows, SCHEMA)
        result = drop_exact_dupes(df)
        assert result.count() == 1


# ── Type B tests ──────────────────────────────────────────────────────────────

class TestTypeBConflicts:

    def test_conflicting_update_flagged(self, spark):
        """
        Aetna sends $85 paid, then corrects to $60 paid 45 min later.
        Both versions arrive via Snowpipe. After exact-dupe drop,
        both still exist — this should go to review_queue.
        """
        original   = {**BASE, "paid_amount": 85.0, "ingested_at": T1}
        correction = {**BASE, "paid_amount": 60.0, "ingested_at": T2}
        df = spark.createDataFrame([original, correction], SCHEMA)

        df_clean, df_review = split_conflicts(df)
        assert df_review.count() == 1

    def test_latest_record_kept_in_silver(self, spark):
        original   = {**BASE, "paid_amount": 85.0, "ingested_at": T1}
        correction = {**BASE, "paid_amount": 60.0, "ingested_at": T2}
        df = spark.createDataFrame([original, correction], SCHEMA)

        df_clean, _ = split_conflicts(df)
        row = df_clean.collect()[0]
        # T2 is later, so correction ($60) should win
        assert row["paid_amount"] == 60.0

    def test_conflict_reason_column_present(self, spark):
        original   = {**BASE, "paid_amount": 85.0, "ingested_at": T1}
        correction = {**BASE, "paid_amount": 60.0, "ingested_at": T2}
        df = spark.createDataFrame([original, correction], SCHEMA)

        _, df_review = split_conflicts(df)
        assert "conflict_reason" in df_review.columns
        reason = df_review.collect()[0]["conflict_reason"]
        assert reason == "CONFLICTING_UPDATE_SAME_CLAIM_ID"

    def test_clean_claim_not_flagged(self, spark):
        """Single delivery, no conflict — should never hit review queue."""
        df = spark.createDataFrame([BASE.copy()], SCHEMA)
        _, df_review = split_conflicts(df)
        assert df_review.count() == 0

    def test_three_deliveries_one_clean_two_review(self, spark):
        """
        Edge case we hit in prod: claim delivered 3 times.
        T1 = original, T2 = correction, T3 = second correction.
        Silver should have 1 row (T3). Review queue should have 2 (T1, T2).
        """
        v1 = {**BASE, "paid_amount": 85.0, "ingested_at": T1}
        v2 = {**BASE, "paid_amount": 60.0, "ingested_at": T2}
        v3 = {**BASE, "paid_amount": 72.5, "ingested_at": T3}
        df = spark.createDataFrame([v1, v2, v3], SCHEMA)

        df_clean, df_review = split_conflicts(df)
        assert df_clean.count()  == 1
        assert df_review.count() == 2
        assert df_clean.collect()[0]["paid_amount"] == 72.5

    def test_multiple_independent_claims_unaffected(self, spark):
        """
        Two completely independent claims with no dupes.
        Neither should appear in review queue.
        """
        claim1 = {**BASE, "claim_id": "CLM0000001", "ingested_at": T1}
        claim2 = {**BASE, "claim_id": "CLM0000002", "ingested_at": T1}
        df = spark.createDataFrame([claim1, claim2], SCHEMA)

        df_clean, df_review = split_conflicts(df)
        assert df_clean.count()  == 2
        assert df_review.count() == 0
