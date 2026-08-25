# Kaelo Telecoms — Infrastructure Constraints Log

**Purpose:** This document tracks every infrastructure and platform constraint encountered while building this project on free-tier services, and distinguishes between:
- **Architectural decisions** — correct regardless of scale, would not change in a funded production deployment.
- **Infrastructure-tier constraints** — limits specific to building on free/developer tiers, which a real production deployment (with paid Salesforce, paid Postgres/Databricks, etc.) would not face.

This distinction matters for anyone reviewing this project: the *design* is built to the brief's real-world scale (8.2M subscribers, 4.2M events/day). The *data volumes actually loaded* are deliberately scaled down to fit free-tier storage limits — this is a stated, deliberate tradeoff, not an architectural compromise.

---

## Constraint 1: Salesforce SOAP/Username-Password OAuth Disabled

**What happened:** Salesforce disabled the legacy Username-Password OAuth flow by default on all Developer Edition orgs created after Summer 2023. The toggle to re-enable it is greyed out and cannot be turned on for this org type — confirmed as a hard platform policy, not a misconfiguration.

**Category:** Infrastructure-tier constraint (specific to Developer Edition orgs) that surfaces a genuinely better architectural pattern.

**Resolution:** Migrated to JWT Bearer Flow — a certificate/private-key-based authentication method that doesn't transmit a password at all. This is not a workaround; it is the modern, more secure pattern that production Salesforce integrations should use regardless of org type. Involved:
- Generating an RSA key pair via OpenSSL (`certs/kaelo.key`, `certs/kaelo.crt`)
- Creating a Salesforce Connected App ("External Client App") configured for JWT Bearer Flow, with the public certificate uploaded
- Working around a PKCE (`code_challenge`) requirement enforced on this org (cannot be disabled — "contact Support" to change) by manually generating a valid code_challenge/verifier pair for the one-time consent-approval step
- Manually approving the app once via browser OAuth consent screen, to resolve an initial `invalid_grant: user hasn't approved this consumer` error

**Would a production deployment differ?** No — JWT Bearer Flow is the correct pattern in production too. This constraint led to a strictly better architecture, not a compromise.

---

## Constraint 2: Neon PostgreSQL Free-Tier 512MB Project Size Limit

**What happened:** A full-scale backfill run (10,000 subscribers, 1.98M network events, 801K recharge events, 1.82M billing records — matching the original architecture's estimated volumes) crashed with `psycopg2.errors.DiskFull: could not extend file because project size limit (512 MB) has been exceeded`, partway through inserting network events into Neon.

**Category:** Pure infrastructure-tier constraint. Real NaijaConnect/Kaelo Telecoms at the brief's actual described scale (8.2M subscribers, 4.2M events/day) would require a properly provisioned production Postgres instance (or, more likely per the actual architecture, ingestion directly into Databricks/Delta Lake rather than an intermediate Postgres hop at that volume) — 512MB is not a realistic ceiling for a real telecom's network event volume even for a single day.

**Resolution:** Reduced synthetic backfill volume to fit comfortably within 512MB, while accounting for projected future daily-injection growth (see "Sizing Methodology" below) rather than consuming the entire budget on the one-time backfill alone.

**Would a production deployment differ?** Yes — significantly. A production deployment would either use a properly sized Postgres tier with no meaningful ceiling for this workload, or (more architecturally correct at true scale) skip an intermediate Postgres staging step entirely and ingest NOS/RVMS data directly into Databricks via Auto Loader, using Postgres/Neon only as the *source system simulation*, not as a long-term data store. This is worth revisiting explicitly once the Bronze DLT pipeline is built — Neon's job in this project is only to simulate what a real NOS/RVMS system would emit, not to be a production data warehouse itself.

---

## Constraint 3: Salesforce Developer Edition Data Storage Limit

**What happened:** The same full-scale backfill run partially succeeded on Salesforce custom objects (500/500 dealers, but only 5/10,000 subscribers and 4,600/12,000 activations), then silently stopped inserting further records with no visible error, because the original `bulk_insert()` function only logged success counts, not failure reasons.

**Diagnosis:** Added explicit failure-reason logging to `bulk_insert()`. A follow-up small-scale test (20 records per object) revealed the real cause: `STORAGE_LIMIT_EXCEEDED` — Salesforce Developer Edition orgs have a very small data storage cap (Salesforce does not publish an exact universal figure; it varies but is commonly in the low tens of MB, far smaller than a typical database's headroom), and the original run's partial data already consumed it.

**Secondary issue surfaced by the same test:** `DUPLICATE_VALUE` errors on `NC_Subscriber__c`, triggered by a Salesforce duplicate-detection rule matching against subscriber records left over from the earlier partial run. This is a downstream symptom of Constraint 3, not an independent issue — cleaning the org's existing test data resolves it.

**Category:** Pure infrastructure-tier constraint. Custom object storage on Developer Edition orgs is not designed to hold telecom-scale CRM data (8.2M subscribers, 12,000 dealer records per the brief) — this is a demo/development sandbox limit, not a production Salesforce constraint.

**Resolution (in progress):** Scaling down CRM record volumes to fit within Developer Edition's actual storage limit, to be confirmed via Setup → Company Information → Data Storage Used/Limit before finalizing numbers (rather than guessing, as was initially done for the Neon sizing).

**Would a production deployment differ?** Yes, significantly. A production Salesforce org (Enterprise/Unlimited Edition) has storage allocated per user license and can be purchased in additional blocks — 8.2M subscriber records would require either a properly licensed production org or, more realistically per real telecom architecture, subscriber master data would not live in Salesforce custom objects at that volume at all; Salesforce would hold a smaller operational subset (recent/active subscribers, dealer records) while historical/bulk subscriber data lives in the actual data warehouse. This is worth reconsidering as an architectural question, not just a storage-limit workaround, when the Bronze layer design is revisited.

---

## Constraint 4: Missing Upsert/Dedup Protection on Salesforce Writes

**What happened:** `push_to_neon()` includes `ON CONFLICT ... DO NOTHING` clauses, providing real protection against duplicate inserts on rerun. `push_to_salesforce()`'s `bulk_insert()` has no equivalent — it always performs a plain `insert()`, meaning any rerun against an org that already has data will either create duplicates or, as seen in Constraint 3, trigger duplicate-detection-rule failures.

**Category:** This one is **not** an infrastructure-tier constraint — it's a genuine, fixable code gap, independent of which environment this runs against. Worth flagging as a real production-readiness item, separate from the storage-tier discussion above.

**Resolution (planned):** Convert `bulk_insert()` from `insert()` to `upsert()`, keyed on the `Name` field (already a natural external-ID-style unique key: `SUB000001`, `DLR0001`, `ACT0000001`), so reruns become safe everywhere, not just in Neon.

**Would a production deployment differ?** No — this fix is correct at any scale and should be made regardless of infrastructure tier.

---

## Sizing Methodology — Backfill vs. Ongoing Daily Injection

A key distinction driving all volume decisions in this project:

- **`generate_all.py`** is a **one-time historical backfill** — it simulates "3 years of historical data available for backfill" (per the brief, Section 7.1), populating each source system with a starting dataset before the pipeline goes live.
- **Daily injection scripts** (planned, not yet built as of this log) will simulate the *ongoing* real-world update patterns described in the brief — hourly NOS files, CDC-based RVMS updates, nightly BRMS extracts, daily CRM exports — adding new data every day once the pipeline is operational.

Because both draw against the same finite free-tier storage budget, backfill volume cannot be sized in isolation — it must leave headroom for a realistic period of projected daily growth. Current working assumption: size the backfill to leave room for approximately 60 days of ongoing daily injection before any free-tier limit would need revisiting.

This methodology applies to both Neon and Salesforce, though the actual per-record footprint and platform limits differ significantly between the two, so each needs its own sizing pass rather than reusing the same numbers.

---

## Anticipated Future Constraints (not yet encountered, flagged proactively)

- **Databricks Serverless compute limits** on the free/trial tier — not yet tested against this project's actual DLT pipelines; worth confirming compute quotas before building Bronze/Silver/Gold at any meaningful data volume.
- **Unity Catalog storage limits**, if applicable on a trial workspace — unconfirmed.
- **GitHub Actions minutes** — if CI/CD is built out for this project (per the brief's stated DABs + GitHub Actions orchestration), free-tier Actions minutes are finite; worth monitoring once a CI workflow exists for this repo.
- **Salesforce daily API call limits** — separate from the storage limit encountered above; not yet hit, but worth monitoring once daily injection scripts begin making regular API calls against this org.

---

## How to Use This Log

Update this file whenever a new infrastructure limit is hit or anticipated. Each entry should state: what happened, whether it's an architectural issue or an infrastructure-tier constraint, the resolution taken, and — critically — whether a funded production deployment would face the same constraint. This keeps a clear, honest record of which parts of this project reflect genuine production-grade design versus which parts reflect deliberate free-tier accommodations, for anyone (including a future employer) reviewing the work.
