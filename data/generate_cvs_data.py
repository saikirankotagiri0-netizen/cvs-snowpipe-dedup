"""
Generates mixed insurance claims + pharmacy fill data with
the two duplicate patterns we actually saw from Snowpipe at CVS:

  Type A - exact dupes: Snowpipe re-delivers the same message on retry
  Type B - conflicting updates: same claim_id but amount differs
           (e.g. claim adjudicated at $0 copay first, then corrected to $15)

Run: python data/generate_cvs_data.py
"""

import pandas as pd
import random
from datetime import datetime, timedelta
import os

random.seed(7)

MEMBER_IDS   = [f"MBR{str(i).zfill(6)}" for i in range(1, 300)]
PAYERS       = ["Aetna", "BlueCross", "UnitedHealth", "Cigna", "Medicaid"]
DRUG_NAMES   = ["Metformin 500mg", "Lisinopril 10mg", "Atorvastatin 20mg",
                "Albuterol Inhaler", "Sertraline 50mg", "Omeprazole 20mg"]
PHARMACIES   = ["CVS #1042", "CVS #2891", "CVS #0334", "CVS #7712"]
CLAIM_STATUS = ["PAID", "PENDING", "DENIED", "PAID", "PAID"]  # weighted toward PAID
RECORD_TYPES = ["CLAIM", "PHARMACY_FILL"]


def rand_dt(days_back=60):
    base = datetime.now() - timedelta(days=days_back)
    return base + timedelta(
        days=random.randint(0, days_back),
        hours=random.randint(0, 23),
        minutes=random.randint(0, 59),
        seconds=random.randint(0, 59),
    )


def make_record(i):
    rec_type = random.choice(RECORD_TYPES)
    return {
        "claim_id":       f"CLM{str(i).zfill(7)}",
        "member_id":      random.choice(MEMBER_IDS),
        "record_type":    rec_type,
        "drug_name":      random.choice(DRUG_NAMES),
        "pharmacy":       random.choice(PHARMACIES),
        "payer":          random.choice(PAYERS),
        "billed_amount":  round(random.uniform(5.0, 900.0), 2),
        "paid_amount":    round(random.uniform(0.0, 500.0), 2),
        "copay":          round(random.choice([0, 5, 10, 15, 20, 25, 30, 45]), 2),
        "claim_status":   random.choice(CLAIM_STATUS),
        "fill_date":      rand_dt().strftime("%Y-%m-%d %H:%M:%S"),
        "ingested_at":    rand_dt(days_back=2).strftime("%Y-%m-%d %H:%M:%S"),
        "source_system":  "SNOWPIPE_KINESIS",
    }


def inject_type_a_dupes(records, n=40):
    """
    Type A: Snowpipe retried delivery — exact copy, same ingested_at.
    Just appended again to the raw table with no changes.
    """
    dupes = random.sample(records, n)
    return records + dupes


def inject_type_b_conflicts(records, n=30):
    """
    Type B: Same claim_id but paid_amount or copay changed.
    Common when payer adjudicates, then sends a correction.
    The second record arrives a few minutes/hours later.
    """
    conflicts = []
    for rec in random.sample(records, n):
        corrected = rec.copy()
        corrected["paid_amount"]  = round(rec["paid_amount"] * random.uniform(0.5, 1.5), 2)
        corrected["copay"]        = random.choice([0, 5, 10, 15, 20, 25, 30])
        corrected["claim_status"] = "PAID"
        corrected["ingested_at"]  = (
            datetime.strptime(rec["ingested_at"], "%Y-%m-%d %H:%M:%S")
            + timedelta(minutes=random.randint(5, 180))
        ).strftime("%Y-%m-%d %H:%M:%S")
        conflicts.append(corrected)
    return records + conflicts


if __name__ == "__main__":
    os.makedirs("data/raw", exist_ok=True)

    base    = [make_record(i) for i in range(1, 501)]
    with_a  = inject_type_a_dupes(base,     n=40)
    with_ab = inject_type_b_conflicts(with_a, n=30)

    random.shuffle(with_ab)  # shuffle so dupes aren't at the end

    df = pd.DataFrame(with_ab)
    out = "data/raw/cvs_claims_pharmacy.csv"
    df.to_csv(out, index=False)

    print(f"Total rows : {len(df)}")
    print(f"Unique CLM : {df['claim_id'].nunique()}")
    print(f"Dupes      : {len(df) - df['claim_id'].nunique()} (Type A + B combined)")
    print(f"Written to : {out}")
