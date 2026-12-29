# Silver design

Status: approved. All six build steps are done, and dealer changes are tested with a second CRM snapshot (B12). Check with `python src/silver/check_silver.py`.

## Purpose
Bronze holds what each source sent. Silver turns that into one trusted, joined version that answers the three
questions at the most detailed level. Gold only adds up and presents Silver results; it holds no matching rules.

- **Code:** `src/silver/silver_pipeline.py`, pipeline `kaelo_silver_pipeline`, schema `kaelo_dev.silver`.
- **API:** `from pyspark import pipelines as dp`, the current name for `dlt`. Bronze keeps `dlt` for now.
- **Order:** Bronze, then Silver, then Gold. Free Edition allows one active pipeline per type, so they run in sequence.

## Tables

| Table | One row per | Built from | Main rules |
|---|---|---|---|
| `subscribers` | MSISDN | crm_subscribers_raw | latest snapshot, duplicates resolved, one row per hashed number |
| `subscriber_history` | number and period | crm_subscribers_raw | SCD type 2 on the hashed number: who held it, on which plan |
| `dealers` | dealer version | crm_dealers_raw | SCD type 2 |
| `sim_activations` | activation | crm_activations_raw | latest snapshot, typed |
| `port_events` | port request | crm_port_events_raw | latest snapshot, typed |
| `cell_towers` | cell and period | tower_reference_raw | where each cell was, and when, from the monthly lists |
| `tariff_rates` | plan, service, start date | tariff_reference_raw | typed, effective dates |
| `network_events` | NOS event | network_events_raw | typed, deduplicated, `is_billable`, located |
| `recharge_events` | recharge | recharge_events_raw | typed, deduplicated |
| `billing_records` | invoice line | brms_billing_raw | typed, deduplicated |
| `billing_reconciliation` | billable event | the tables above | **Q1** |
| `sim_daily_activity` | SIM and day | network_events | **Q2** |
| `sim_dormancy` | activation | activations, events, recharges | **Q3** |
| `sim_box_labels` | SIM | network_events_raw | ground truth, for scoring only |
| `landing_audit` | delivered file | landing_manifests_raw, all event and CRM tables, tower lists | which files Silver may use |

Every table keeps `_source_file_name` where one row comes from one source row, so a figure can be traced to its file.

## Rules

### Trusted files: `landing_audit`
Every export uploads its files first and a manifest last, with the record count of each file. Silver uses a file only if
its count matches. This matters because gaps change the answers: half a billing file looks like leakage, a missing
network hour hides leakage, and a dealer missing from a snapshot gets closed.

| Status | Meaning |
|---|---|
| `ACCEPTED` | used |
| `SUPERSEDED` | a newer good delivery covers the same period |
| `HELD` | not used. `hold_reason`: `NO_MANIFEST`, `COUNT_MISMATCH` or `SHRANK_OVER_10_PERCENT` |

- A held file never stops the run. Q1 marks that day `PENDING`, Q3 stops judging SIMs whose 30 days include it, and CRM
  tables keep using the last good snapshot.
- A CRM snapshot over 10% smaller than the last good one is held until `src/ingestion/approve_snapshot.py` approves it.
  10% is a starting point for the business to set.
- `dealers` only moves forward in time. If a held snapshot is approved or corrected after a later one was processed,
  fully refresh `dealers_scd2`; Bronze keeps every snapshot, so the history is rebuilt.
- Known limit: Bronze drops rows with no key, so one such row makes its whole file `COUNT_MISMATCH`. Safe, but strict.

### Subscribers
1. `snapshot_date` comes from the file name (`crm_subscribers_YYYYMMDD.json`). Use the latest snapshot only.
2. If several records share an MSISDN, keep the latest `Activation_Date__c`; on a tie, the highest `Name`.
   This gives 1,000 rows from 1,020. Keep a `crm_record_count` column so resolved duplicates stay visible.
3. `msisdn_hash` is a keyed hash (HMAC) made before landing by `src/ingestion/privacy.py`, the same for CRM, NOS, RVMS
   and BRMS. The raw number never reaches Databricks.

**Privacy limit:** the hash can't be reversed by guessing without the key, but whoever holds the key can still link it to a
person. It is pseudonymised, not anonymous, so the NDPR still applies. Gold uses `subscriber_id`,
never the hash.

### Subscriber history (SCD2)
Versions are kept per phone number, not per customer. Events are matched to whoever held the number on the day, and Q1
uses the plan and segment of that day. So a plan change never reprices past usage, and a reassigned number doesn't pass
its old calls to the new owner. `subscribers` still holds the current record only.

**Known limit:** if one snapshot holds two owners of a number, the latest activation wins for the whole period before it.

### Recharges
The last state of each recharge wins. A `DELETE` keeps its row with `is_reversed = true`, so reversed money is never
counted as a top-up.

### Dealers (SCD2)
`create_auto_cdc_from_snapshot_flow` compares each full CRM snapshot with the one before it and writes the versions.
A source function hands it snapshots in date order. The metadata columns are left out of the comparison; otherwise
every daily file would look like a change.

Databricks maintains the versions in `dealers_scd2`. `dealers` reads that table and adds `valid_from`, `valid_to`,
`is_current` and the source file. `valid_to` is the first day a version no longer applies.

**Versions from the first snapshot count as valid from the beginning of time.** That snapshot is dated after most events,
so a strict "which version applied that day" join would match almost nothing. Later versions start on their snapshot date.

**A dealer missing from a snapshot is closed.** Only accepted snapshots are used (see `landing_audit`), so a partial
extract can't close dealers.

### Network events
- Deduplicate on `session_id`, so a re-sent file can't count usage twice.
- `is_billable = call_direction = 'MO'`. This includes data sessions.
- Location is where the cell was that day, from the monthly lists in `cell_towers`. A cell that moves does not move its earlier calls.
  A cell's first version counts from the beginning, because a new tower may carry calls before the next list names it. Any CRM location join uses state **and** LGA.
- `session_id_format` is `CURRENT`, `PRE_2024` or `UNRECOGNISED`. The brief says the format changed with the 2024 firmware upgrade,
  but not what it was before, so `NCON-<date>-<number>` is our assumption. Anything else is labelled, not guessed at.
- The label changes nothing else. Bills are matched on `cdr_id`, and no code takes an ID apart, so both formats are treated alike.
  Tested with ten events from a cell that missed the upgrade (`src/data_generation/add_old_session_ids.py`).
- `is_sim_box` is removed and kept only in `sim_box_labels`, so detection can't use the answer by accident.

### Billing records
A line with no `invoice_line_id` or no `cdr_id` is kept and flagged. Dropping it would hide a billing problem, and could make
usage that was billed look like leakage.

### Credit notes and adjustments
A credit note gives back money that was charged, usually in a later file than the charge. The company chose to give it up,
so it isn't leakage.

| `rating_status` | Has a `cdr_id`? | Counts as |
|---|---|---|
| `RATED` | yes | the charge |
| `ADJUSTED` | yes | the charge, or a correction added to it (plus or minus) |
| `CREDIT_NOTE` (new) | usually | money given back, always negative |
| `TAX` (new) | no | neither: kept for the file count, never part of billed usage |

**Status of an event in Q1**

| Situation | Status |
|---|---|
| Charged, and credits cover the whole charge | `CREDITED` (new) |
| Charged, and partly credited | `BILLED` |
| Credited but never charged | `UNBILLED`, or `PENDING` without that day's file, and flagged. Nothing was collected, so calling it credited would hide leakage |

- `billing_reconciliation` gets `credited_amount_ngn` and `is_credit_without_charge`. `billed_amount_ngn` is the charge before
  credits, so a refund never looks like under-billing.
- Matching stays on `cdr_id` alone, not on date, so a credit finds its charge in an older file.
- **A line without a `cdr_id` is kept and flagged in Bronze and Silver, no longer dropped.** The file count then matches, so
  one such line can't hold a whole day. It matches no event, and `billing_records` shows it for investigation.
- Tested with six lines in the file of 12 February (`src/data_generation/add_billing_corrections.py`).

### Time
Source timestamps are Lagos wall-clock times without a time zone, except activations, which are labelled `+0000`.
Treat all of them as the same clock and never convert. A conversion would shift activations by an hour and move
some onto the wrong day. Silver stores them as `TIMESTAMP_NTZ` (no time zone), which Delta needs switched on per table
with `delta.feature.timestampNtz`.

### Q1: `billing_reconciliation`
1. Start from billable events only.
2. LEFT JOIN `billing_records` on `cdr_id`. Never on subscriber.
3. Price each event with the plan the subscriber was on that day, and the rate in force that day.
4. Set `status`:
   - `BILLED`: a charge exists
   - `CREDITED`: a charge exists, and credit notes gave all of it back
   - `UNBILLED`: no match, and the BRMS file for that date arrived complete
   - `PENDING`: no match, but that date's BRMS file is missing or held. Without this, one late file would look like a
     full day of leakage.
5. Also store the difference between billed and expected amount, which catches under-billing.

Carries `subscriber_id`, segment, state and LGA for the breakdowns the CFO needs. State and LGA are where the usage
happened, not the subscriber's home. Units: calls per minute, data per MB (1,024 KB), SMS each.

### Q2: `sim_daily_activity`
Voice calls only. One column per signal, plus a combined flag, so an analyst can see why a SIM was flagged:

| Signal | Threshold |
|---|---|
| Volume | more than 200 calls made. Incoming calls don't count |
| Incoming share | under 5% |
| Clustering | at least 80% of calls start within 60 seconds of the previous one ending. The brief gives no numbers here, so these are ours |
| Active hours | more than 20 different hours |

`main_state_code` and `main_lga` are where the SIM made most of its outgoing calls that day.

Rows are per hashed number, not per subscriber: SIMs missing from CRM would otherwise share one NULL subscriber.
Clustering is measured within each day.

Impact = outgoing (MO) minutes × (₦50 − ₦8). Both rates are per minute in the brief, and calls are charged by the second,
as in Q1. Incoming calls aren't bypassed traffic. The ₦8 is the brief's figure. Our price list charges these SIMs ₦9 to ₦12, which would make
the loss about 5% smaller.

`tests/databricks/test_fraud_limits.py` runs the real functions with every limit just under, exactly on and just over, for Q2 and Q3.
Until 29 December 2026 the volume signal wrongly counted incoming calls too. No flag or figure changed when it was corrected, because
the planted cases sit far from the limits, which is also why no check had noticed.

### Q3: `sim_dormancy`
- `is_judgeable`: all 24 NOS hours were accepted for every day from activation to 30 days after it, and the subscriber is known.
- `is_dormant`: no call made, SMS sent or data used from the activation date to 30 days after it (brief, 5.3). NULL when that
  can't be known yet: missing data must not count against a dealer.
- `left_unused`: the number moved to another network within the 30 days and was never used here. It isn't judged, because nobody can
  say what the SIM would have done, and it isn't missing data either. It leaves the dealer's share and the commission figure, and
  `ported_out_date` keeps it visible. The brief doesn't cover this case, so the rule is ours.
- A refused request changes nothing, and neither does leaving after the 30 days. A SIM that was used before it left is judged as usual.
- Incoming calls and top-ups don't count as use, because a dealer can ring or top up a SIM to make it look alive. They are
  kept in `incoming_in_window` and `top_ups_in_window`, so an investigator can see them.
- The commission comes from the activation. Gold adds the dealer's details from the version valid on that date.

Gold then flags dealers with more than 30% of their judgeable SIMs dormant.

## Data quality
Same policy as Bronze: drop only when the key is missing, otherwise keep and flag. Extra checks:
- An event with no matching subscriber, cell or rate is flagged. It must never disappear in an inner join.
- Row counts are checked from Bronze to Silver, so any lost row is noticed.

## Acceptance: Silver must reproduce these
From `validate_generator.py` on the data up to 10 February. Matching them proves the pipeline end to end.
`add_dormancy_cases.py` later added one network event and one recharge, so `check_silver.py` expects one more of each.

| Measure | Expected |
|---|---|
| `network_events` / `recharge_events` / `billing_records` | 492,000 / 205,000 / 326,911 |
| `subscribers` | 1,000 (from 1,020) |
| Billable events | 355,434 |
| Unbilled events | 28,523 (8.02%) |
| Q1 leakage | ₦1,851,427 |
| SIMs that made over 200 calls / flagged as SIM boxes | 5 / 5, on all 41 days |
| Q2 impact | ₦1,920,602.60 (49,922 outgoing calls) |
| Judgeable activations | 400 of 500 |
| Dealers flagged / commission exposure | 15 / ₦49,853 |

If the generator changes, update this table.

## Build order
Each step is checked against the table above before the next one starts.
1. `subscribers`, `sim_activations`, `cell_towers`, `tariff_rates` (done)
2. `network_events`, `recharge_events`, `billing_records` (done). The data has no re-sent files, so their deduplication
   has not been exercised.
3. `billing_reconciliation` (Q1, done). One planted correction exercises under-billing. No BRMS file is missing,
   so `PENDING` has not been exercised.
4. `sim_daily_activity` and `sim_box_labels` (Q2, done). All 5 SIM boxes found, no false alarms. The planted SIM boxes
   are clear-cut, so this proves the logic, not how it would score on real traffic.
5. `sim_dormancy` (Q3, done). Flags exactly the 15 planted dealers.
6. `dealers` as SCD2 (done). `apply_dealer_changes.py` changed 4 dealers for the 11 February snapshot: 154 versions,
   and activations before that day still use the old terms.

## Decisions (all taken as recommended)
1. **Subscriber history.** First decided to keep only the current record. Replaced on 26 December 2026 by
   `subscriber_history`, so that plan changes and reassigned numbers are priced correctly.
2. **Q2 impact on outgoing calls only.** First priced per call; changed to per minute on 26 December 2026, after checking
   the full brief.
3. **Date of the CRM snapshot.** Recommended: export with `--date 2026-02-10`, the last day of data, instead of today.
   B12's second snapshot then follows it naturally.
