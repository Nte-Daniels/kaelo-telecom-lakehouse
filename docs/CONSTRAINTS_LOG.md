# Kaelo Telecoms — Constraints Log (Quick Reference)

## Constraint 1: Salesforce SOAP/Username-Password OAuth Disabled
**Issue:** Developer Edition orgs created after Summer 2023 have SOAP/username-password OAuth permanently disabled.
**Category:** Infrastructure-tier, but led to a strictly better fix.
**Resolution:** Migrated to JWT Bearer Flow — RSA key pair via OpenSSL, Connected App configured for JWT, manual one-time consent approval (worked around an org-enforced PKCE requirement by generating a valid `code_challenge`/`code_verifier` pair manually).
**Production difference:** None — JWT Bearer Flow is the correct production pattern too.

## Constraint 2: Neon PostgreSQL 512MB Free-Tier Limit
**Issue:** Full-scale backfill (1.98M network events, 801K recharge events) crashed with `DiskFull` mid-insert.
**Category:** Pure infrastructure-tier constraint.
**Resolution:** Scaled backfill to `EVENTS_PER_DAY=12,000`, `RECHARGE_PER_DAY=5,000`, `END_DATE=2026-02-10` (~40 days) → ~480K + 200K rows ≈ 177MB, leaving ~110MB headroom for ~60 days of projected daily injection growth. Measured after the December 2026 regenerate: 200MB in total.
**Production difference:** Real deployment would use production-sized Postgres, or skip the Postgres hop entirely and ingest NOS/RVMS directly into Databricks via Auto Loader.

## Constraint 3: Salesforce Developer Edition Data Storage Limit
**Issue:** Original run got partial data in (500 dealers, 5 subscribers, 4,600 activations) before silently failing further inserts. Root cause invisible until `bulk_insert()` was updated to log actual failure reasons.
**Real number confirmed:** Org's data storage cap is **~5MB** (confirmed via Setup → Company Info showing "10.3 MB (206%)" used). Salesforce charges **2KB per record, flat, regardless of field count** — giving a real budget of ~2,560 total records across all custom objects.
**Resolution:** Cleaned all existing test data (`cleanup_sf.py`, bulk delete via `simple_salesforce`), then scaled backfill to `NUM_SUBSCRIBERS=1,000`, `NUM_DEALERS=150`, `NUM_ACTIVATIONS=500` (1,650 records ≈ 3.3MB, ~1.7MB headroom left). With the 20 duplicates and 87 port requests added since, it is 1,757 records ≈ 3.4MB; the validator stops at 2,000.
**Production difference:** Real Salesforce (Enterprise/Unlimited) storage scales with user licenses and can be purchased in bulk — though at real prices (~$125/month per 500MB on standard editions per current market pricing), which is itself a reason a real 8.2M-subscriber telecom would likely not store full subscriber history in Salesforce custom objects at that volume, keeping only an active/recent subset there instead.

## Constraint 4: `Tariff_Plan_ID__c` Incorrectly Configured as Unique
**Issue:** `NC_Subscriber__c.Tariff_Plan_ID__c` was set up as `Text(20) Unique Case Insensitive` — but only 5 possible tariff plan values exist across 1,000+ subscribers, so uniqueness was never valid for this field. Caused near-total insert failure (`DUPLICATE_VALUE` on almost every batch).
**Category:** Genuine configuration bug, not an infrastructure limit.
**Resolution:** Removed the "Unique" constraint from the field via Object Manager → NC_Subscriber__c → Fields & Relationships → Tariff Plan ID.
**Production difference:** None — this was simply a field misconfiguration that needed fixing regardless of environment.

## Constraint 5: Fixed Random Seed Causes Cross-Run Record Collisions
**Issue:** `Faker.seed(42)` / `random.seed(42)` make every run generate identical records in the same order. Leftover data from a partial/failed prior run collides (`DUPLICATE_VALUE` on `MSISDN__c`) with the start of any subsequent run, since the first N generated subscribers are always identical.
**Category:** Genuine code/process gap, not infrastructure. Fixed on 29 December 2026.
**Resolution:** The loader matches on `Name` (`SUB000001`, `DLR0001`, `ACT0000001`) and adds only what Salesforce lacks, so a load that stopped halfway can simply be run again.
**Why not a plain upsert:** Salesforce also holds later changes made on purpose, such as new dealer terms and a changed plan. An upsert would put the old values back, and the next nightly snapshot would record that as history. Records that differ are reported, and reset only with `--overwrite` and a typed confirmation.
**Production difference:** None in the CRM itself: Phase 1 only reads it.

## Constraint 6: Salesforce Developer Org Expires When Idle
**Issue:** On 21 December 2026 the org stopped responding ("Stay Tuned... We are setting things up", HTTP 420) and logins were rejected. Last known use was the CRM export on 31 August. Most likely it expired: Salesforce's signup page says developer orgs may be terminated after 45 days of inactivity. Salesforce has not confirmed this for our org.
**Category:** Infrastructure-tier constraint.
**Resolution:** Moved to a new org on 22 December 2026. `src/setup_salesforce.py` now creates the objects, fields and permissions, so a lost org can be rebuilt from the repo. The login app is still created by hand.
**Production difference:** Paid orgs don't expire from inactivity, but keeping the setup in code is standard practice there too.

## Constraint 7: Weeks of History Instead of 3 Years
**Issue:** The brief offers 3 years of history for backfill. We hold 51 days (1 January to 20 February 2026, on 29 December), and every night adds one.
**Category:** Infrastructure-tier constraint. Neon used about 215MB for the first 44 days, about 5MB a day, so 3 years would need roughly 5GB against the 512MB limit, even at our reduced daily volume.
**What we can't show:** pre-2024 session IDs in real volume, seasonal patterns, year-on-year comparison, and whether the load fits the 4-hour window at full size. The 30-day rolling figures have only 22 full windows so far.
**Resolution:** Keep the short history, and plant small test cases for what a longer one would contain: old session IDs (`add_old_session_ids.py`) and a cell that moved (February's tower list).
**Production difference:** The backfill would run separately from the daily load, month by month, so it can be restarted and doesn't use up the 02:00–06:00 window. The exports already accept a date range (`--backfill-start`, `--backfill-end`).

## Constraint 8: Production Runs With an Administrator's Rights
**Issue:** The production jobs and pipelines run as the one real user, who is an administrator. Whoever may change them can run code with those rights, so a separate identity for the deploy button would only look limited (tested, see `ACCESS_DESIGN.md`).
**Category:** Architecture decision, not an infrastructure limit. Free Edition allows service identities.
**Current state:** The deploy button uses a token with full rights. Only a person can press it, only from `master`, and that workflow installs no outside packages next to the token. The nightly run, which does, gets its own limited identity.
**Still open:** Let a service identity own and run the production pipelines and jobs. That moves the ownership of every table, and the masks must let that identity through first, or the joins would quietly find nothing.
**Production difference:** A company would run production as a service identity from the first day.

## Constraint 9: Permissions Can't Go to Groups
**Issue:** Free Edition has only workspace-level groups, and Unity Catalog refuses permissions for them (`PRINCIPAL_DOES_NOT_EXIST`).
**Category:** Infrastructure-tier constraint.
**Resolution:** The masks and the row filter check the group. `src/governance/access.py` gives the table permissions to each member of it, and takes them away from anyone who leaves the next time it runs.
**Production difference:** Permissions go to account-level groups from the staff directory, so joining or leaving a team takes effect without running anything.

## Constraint 10: 119 of 774 LGAs
**Issue:** The brief gives 774 LGAs. Our tower list covers all 36 states and Abuja, but only 119 LGAs. Outside Lagos, Abuja, Kano, Rivers and Katsina, the names are stand-ins such as "North LGA".
**Category:** Synthetic data choice, not an infrastructure limit. With 1,000 customers, 774 LGAs would leave about one customer in each, and no LGA could be compared with another.
**Effect:** None on the logic. Every join uses state and LGA, and the lists can grow without a code change.
**Production difference:** The network team's own monthly list would be loaded as it is.

## Constraint 11: Network Files Are JSON, Not CSV
**Issue:** The brief describes hourly Ericsson CSV files over SFTP. Ours are hourly JSON Lines files, exported from a Postgres table that stands in for the network system.
**Category:** Deliberate choice.
**Why:** The export is ours, and JSON keeps an empty value apart from an empty text, which CSV doesn't. Switching would also mean landing every hour again, for no change in any figure.
**What stays the same:** one file per hour, a manifest with record counts, and late or corrected files. CSV is covered elsewhere: the billing files are pipe-delimited text and the tower lists are CSV.
**Production difference:** Bronze would read the real files with `cloudFiles.format = csv` and a fixed schema. Nothing after Bronze would change.

## Constraint 12: Record Types We Leave Out
**Issue:** The brief's sources also contain records that we don't generate: handovers, network quality measurements and tower events (NOS), voucher generation and mobile money top-ups (RVMS), and revenue recognition entries (BRMS).
**Category:** Scope choice. None of them is needed for the three Phase 1 questions.
**Effect on the answers:** None that we know of. Unbilled usage needs calls, data and SMS with their bills. SIM boxes need calls. Dormancy counts calls made, SMS sent and data used, not top-ups.
**Tax lines** are the exception we did cover: Silver leaves them out of the comparison between usage and bills, because they are not a charge for usage.
**Production difference:** They would land in Bronze with everything else and stay there until a question needs them.

## Constraint 13: Changed Top-ups Are Sent as Whole Days
**Issue:** The brief describes the voucher system's feed as changed records only. Our export finds the days that hold a change and sends each of those days again in full.
**Category:** Deliberate choice.
**Why:** A whole day has a record count that the manifest can prove, and a newer file simply replaces the older one. A file of loose changes would need every earlier file to be present and in order.
**Effect on the answers:** None. Silver keeps the newest state of each top-up, reversals included.
**Production difference:** With a real change feed, Bronze would keep every change and Silver would apply them in order.

## Constraint 14: The Nightly Run Also Writes to the Sources
**Issue:** The platform should only read its sources. Its exports do, but no live network is behind this project, so the nightly run first adds yesterday's made-up day to Neon and the billing folder (`simulate_day.py`). The same Neon login is used for both.
**Category:** Synthetic data choice.
**Effect on the answers:** None. The pipelines never write to a source.
**Production difference:** There is no simulator, and the exports sign in with an account that can only read.

---

## Final Working Backfill Numbers (regenerated 22 December 2026, checked in each source and in Bronze)

| Source | Value | Result |
|---|---|---|
| Subscribers | 1,020 (1,000 + 20 duplicates) | 1020/1020 loaded |
| Dealers | 150 | 150/150 loaded |
| SIM Activations | 500 | 500/500 loaded |
| Network events | 12,000/day × 41 days | 492,000 loaded |
| Recharge events | 5,000/day × 41 days | 205,000 loaded |
| Billing records | derived | 326,911 written (outgoing events only) |

All four source systems (Salesforce/CRM, Neon/NOS, Neon/RVMS, local flat-file/BRMS) fully populated with zero failures on this run.