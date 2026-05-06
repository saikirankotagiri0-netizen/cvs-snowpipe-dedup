# CVS Snowpipe Duplicate Claims Handler

Snowpipe uses **at-least-once delivery**. At CVS, insurance claims and pharmacy
fills flowed through Kafka → Kinesis → Snowpipe into Snowflake. When Kinesis
retried a batch (network timeout, node restart), the same records would land in
Bronze again.

Two patterns showed up consistently:

**Type A — exact duplicates**
Snowpipe re-delivered an identical message. Safe to drop.

**Type B — conflicting updates**
Same `claim_id`, different `paid_amount` or `copay`. This happens when a payer
adjudicates a claim, then sends a correction 10–90 minutes later. You can't
silently drop the older version — compliance needs to know the amount changed.

This repo handles both. Bronze stays append-only (raw truth). Silver gets one
clean row per `claim_id`. Anything that looks like a Type B goes to a
`review_queue` Delta table so the claims team can verify.

---

## How It Works

```
Bronze (append-only, raw)
        │
        ▼
  drop_exact_dupes()        ← Type A: identical rows removed
        │
        ▼
  split_conflicts()         ← Type B: same claim_id, different amounts
        │                              latest version → Silver (clean)
        ├─────────────────────────────  older version → review_queue
        ▼
Silver (one row per claim_id, dedup_strategy tagged)
```

---

## Project Structure

```
cvs-snowpipe-dedup/
├── data/
│   └── generate_cvs_data.py        # Generates claims + pharmacy data
│                                   # with Type A and Type B dupes injected
├── src/
│   └── silver/
│       └── dedup.py                # Core dedup logic
├── tests/
│   └── test_dedup.py               # Scenario-based tests
├── requirements.txt
└── README.md
```

---

## Quick Start

```bash
pip install -r requirements.txt

# Generate raw data with injected dupes
python data/generate_cvs_data.py

# Run tests
pytest tests/ -v
```

---

## Key Design Decisions

**Why keep Bronze append-only?**
Raw data is the audit trail. If the review team finds a bad adjudication, they
need to trace it back to what Snowpipe actually delivered and when.

**Why flag Type B instead of silently taking latest?**
At a pharmacy, a $85 → $60 paid amount correction on a claim isn't just a data
quality issue — it can affect member cost-sharing and compliance reporting.
The claims team needs to sign off on it, not have it silently overwritten.

**Why not just take the latest and move on?**
At a pharmacy, silently overwriting a `$85 → $60` paid amount affects member
cost-sharing and compliance reporting. The claims team needs visibility, not a
silent last-write-wins.

---

## Tech Stack

- PySpark 3.5 + Delta Lake 3.1
- AWS Kinesis / Snowpipe (data source, simulated here)
- Pytest (local Spark session, no cluster needed)
