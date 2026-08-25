# Kaelo Telecoms — Constraints Log (Quick Reference)

## Constraint 1: Salesforce SOAP/Username-Password OAuth Disabled
**Issue:** Developer Edition orgs created after Summer 2023 have SOAP/username-password OAuth permanently disabled.
**Category:** Infrastructure-tier, but led to a strictly better fix.
**Resolution:** Migrated to JWT Bearer Flow — RSA key pair via OpenSSL, Connected App configured for JWT, manual one-time consent approval (worked around an org-enforced PKCE requirement by generating a valid `code_challenge`/`code_verifier` pair manually).
**Production difference:** None — JWT Bearer Flow is the correct production pattern too.

## Constraint 2: Neon PostgreSQL 512MB Free-Tier Limit
**Issue:** Full-scale backfill (1.98M network events, 801K recharge events) crashed with `DiskFull` mid-insert.
**Category:** Pure infrastructure-tier constraint.
**Resolution:** Scaled backfill to `EVENTS_PER_DAY=12,000`, `RECHARGE_PER_DAY=5,000`, `END_DATE=2026-02-10` (~40 days) → ~480K + 200K rows ≈ 177MB, leaving ~110MB headroom for ~60 days of projected daily injection growth.
**Production difference:** Real deployment would use production-sized Postgres, or skip the Postgres hop entirely and ingest NOS/RVMS directly into Databricks via Auto Loader.

## Constraint 3: Salesforce Developer Edition Data Storage Limit
**Issue:** Original run got partial data in (500 dealers, 5 subscribers, 4,600 activations) before silently failing further inserts. Root cause invisible until `bulk_insert()` was updated to log actual failure reasons.
**Real number confirmed:** Org's data storage cap is **~5MB** (confirmed via Setup → Company Info showing "10.3 MB (206%)" used). Salesforce charges **2KB per record, flat, regardless of field count** — giving a real budget of ~2,560 total records across all custom objects.
**Resolution:** Cleaned all existing test data (`cleanup_sf.py`, bulk delete via `simple_salesforce`), then scaled backfill to `NUM_SUBSCRIBERS=1,000`, `NUM_DEALERS=150`, `NUM_ACTIVATIONS=500` (1,650 records ≈ 3.3MB, ~1.7MB headroom left).
**Production difference:** Real Salesforce (Enterprise/Unlimited) storage scales with user licenses and can be purchased in bulk — though at real prices (~$125/month per 500MB on standard editions per current market pricing), which is itself a reason a real 8.2M-subscriber telecom would likely not store full subscriber history in Salesforce custom objects at that volume, keeping only an active/recent subset there instead.

## Constraint 4: `Tariff_Plan_ID__c` Incorrectly Configured as Unique
**Issue:** `NC_Subscriber__c.Tariff_Plan_ID__c` was set up as `Text(20) Unique Case Insensitive` — but only 5 possible tariff plan values exist across 1,000+ subscribers, so uniqueness was never valid for this field. Caused near-total insert failure (`DUPLICATE_VALUE` on almost every batch).
**Category:** Genuine configuration bug, not an infrastructure limit.
**Resolution:** Removed the "Unique" constraint from the field via Object Manager → NC_Subscriber__c → Fields & Relationships → Tariff Plan ID.
**Production difference:** None — this was simply a field misconfiguration that needed fixing regardless of environment.

## Constraint 5: Fixed Random Seed Causes Cross-Run Record Collisions
**Issue:** `Faker.seed(42)` / `random.seed(42)` make every run generate identical records in the same order. Leftover data from a partial/failed prior run collides (`DUPLICATE_VALUE` on `MSISDN__c`) with the start of any subsequent run, since the first N generated subscribers are always identical.
**Category:** Genuine code/process gap — not infrastructure, and not yet fully resolved.
**Current workaround:** Fully clean Salesforce objects (`cleanup_sf.py`) before every rerun.
**Still open:** `bulk_insert()` has no upsert/dedup protection (unlike Neon's `ON CONFLICT DO NOTHING`). Planned fix: convert to `upsert()` keyed on `Name` (already a natural unique key: `SUB000001`, `DLR0001`, `ACT0000001`) so reruns become safe without manual cleanup.

---

## Final Working Backfill Numbers (confirmed via clean, fully successful run)

| Source | Value | Result |
|---|---|---|
| Subscribers | 1,000 | 1000/1000 loaded |
| Dealers | 150 | 150/150 loaded |
| SIM Activations | 500 | 500/500 loaded |
| Network events | 12,000/day × 40 days | 492,000 loaded |
| Recharge events | 5,000/day × 40 days | 205,000 loaded |
| Billing records | derived | 452,511 written |

All four source systems (Salesforce/CRM, Neon/NOS, Neon/RVMS, local flat-file/BRMS) fully populated with zero failures on this run.