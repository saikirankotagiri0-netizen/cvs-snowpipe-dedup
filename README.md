# CVS Snowpipe Dedup

At CVS, insurance claims and pharmacy fills came in through Kafka -> Kinesis -> Snowpipe into Snowflake. Snowpipe is at-least-once, so whenever Kinesis had a hiccup (timeout, node restart, whatever) the same records would show up in Bronze again.

We saw this in two ways:

**Exact duplicates** - Snowpipe just re-delivered the same message. Easy to drop, nothing lost.

**Conflicting updates** - Same claim_id but the paid_amount or copay changed. This happens because payers send an adjudication first, then a correction 10-90 minutes later. You can't just drop the older one - compliance needs to know the amount changed on a claim.

This repo handles both cases. Bronze stays append-only so nothing gets lost. Silver gets one clean row per claim_id. Anything that looks like a conflicting update gets written to a review_queue table so the claims team can look at it.

---

## How it works
