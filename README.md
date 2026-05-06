# CVS Snowpipe Dedup

At CVS, insurance claims and pharmacy fills came in through Kafka -> Kinesis -> Snowpipe into Snowflake. Snowpipe is at-least-once, so whenever Kinesis had a hiccup (timeout, node restart, whatever) the same records would show up in Bronze again.

We saw this in two ways:

**Exact duplicates** - Snowpipe just re-delivered the same message. Easy to drop, nothing lost.

**Conflicting updates** - Same claim_id but the paid_amount or copay changed. This happens because payers send an adjudication first, then a correction 10-90 minutes later. You can't just drop the older one - compliance needs to know the amount changed on a claim.

This repo handles both cases. Bronze stays append-only so nothing gets lost. Silver gets one clean row per claim_id. Anything that looks like a conflicting update gets written to a review_queue table so the claims team can look at it.

---

## How it works

    Bronze (append-only)
            |
            v
      drop_exact_dupes()     -- exact same row? drop it
            |
            v
      split_conflicts()      -- same claim_id, different amounts?
            |                   keep latest in Silver
            |                   send older version to review_queue
            v
    Silver (one row per claim_id)

---

## Structure

    cvs-snowpipe-dedup/
    data/
        generate_cvs_data.py   -- generates test data with both dupe types injected
    src/silver/
        dedup.py               -- the actual dedup logic
    tests/
        test_dedup.py          -- tests written around real scenarios
    requirements.txt

---

## Running it

    pip install -r requirements.txt
    python data/generate_cvs_data.py
    pytest tests/ -v

---

## A few decisions worth noting

**Why keep Bronze append-only?**
If a claim gets flagged in an audit 3 months later, you need to see exactly what Snowpipe delivered and when. Overwriting Bronze makes that impossible.

**Why send Type B to a review queue instead of just taking the latest?**
A $85 to $60 correction on a paid claim affects member cost-sharing. That's not something you want silently overwritten - the claims team needs to sign off on it.

---

## Stack

- PySpark 3.5 + Delta Lake 3.1
- Kafka / Kinesis / Snowpipe (simulated in data generator)
- Pytest with local Spark session