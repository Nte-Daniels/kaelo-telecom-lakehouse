# Gold layer design

Status: draft, **not ready to build**. It was written before the full brief was available. See the last section.

Gold answers the CFO's three questions in tables people can read. It only adds up Silver results. The one rule applied
here is the dealer threshold (more than 30% of judged SIMs dormant), because it needs a total per dealer.

- **Pipeline:** `kaelo_gold_pipeline`, a third Lakeflow pipeline, schema `kaelo_dev.gold`. Runs after Silver.
- **Tables:** materialized views, so each run gives the full, current answer, including late corrections.

## Tables

| Table | One row per | Answers |
|---|---|---|
| `leakage_summary` | month and question | The CFO's page: how much, how many, and is the month complete |
| `unbilled_usage` | day, segment, state, LGA and service | Q1: where the unbilled usage is |
| `sim_box_losses` | suspected SIM and day | Q2: which SIMs, on which days, at what cost |
| `dealer_commission_risk` | dealer who activated SIMs | Q3: which dealers, and how much commission is at risk |
| `dormant_sims` | dormant SIM that has been judged | Q3: the evidence behind each dealer's figure |

### leakage_summary
- Columns: `month`, `question` (`UNBILLED_USAGE`, `SIM_BOX`, `DEALER_COMMISSION`), `amount_ngn`, `item_count`,
  `days_covered`, `is_complete_month`, `data_through`, `held_file_count`.
- Dealer commission is placed in the month the SIM was activated.
- `is_complete_month` stops a part-month such as February (12 days) from being read as an improvement.
- `held_file_count` above 0 means Silver refused a delivery, so the figures may be too low.

### unbilled_usage
- Measures: billable, billed, unbilled and pending events; expected, billed and unbilled amounts.
- The leakage rate isn't stored: averaging rates gives wrong answers. Reports divide unbilled by expected.
- State and LGA are where the usage happened. Segment is the customer's segment that day.

### sim_box_losses
- `subscriber_id`, date, home state and LGA, segment, activating dealer, outgoing calls, incoming share, clustered share,
  active hours, `loss_ngn` (42 for each outgoing call).
- The planted answers (`sim_box_labels`) are never used here.

### dealer_commission_risk
- Judged, dormant and too-new SIMs, dormant share, `is_flagged`, commission on dormant SIMs, `exposure_ngn`.
- `exposure_ngn` counts only flagged dealers. One dormant SIM isn't fraud, so clean dealers show 0.
- Status, tier and location are the dealer's current ones.

### dormant_sims
- Activation, subscriber and dealer IDs, activation date, commission paid, and the dealer's tier and rate **on that date**
  (from the dealer history), so a later tier change can't rewrite the evidence.

## Privacy
- No phone numbers, hashes or names, dealer names included. An investigator looks an ID up in CRM, where access is controlled.
- `subscriber_id` appears only in the two tables that need someone to act: `sim_box_losses` and `dormant_sims`.
- A few groups are small: 93 of 688 month, segment and LGA groups have fewer than 5 customers. They stay visible, because
  hiding them would make the totals disagree with Silver. This makes `unbilled_usage` an internal table, not one to publish.
- In production each audience gets its own access: finance reads the summary and usage tables, the fraud team the other three.

## Can the three amounts be added up?
Yes. They are different losses: unpaid usage, lost international call income, and commission paid for nothing.
4,200 SIM box calls are also unbilled. The SIM box loss is 50 minus the 8 naira the caller should have paid, and the
unbilled amount is that missing payment. Plan prices average about 9 naira a call rather than 8, so adding them
overstates the total by roughly 5,000 naira (0.1%).

## Expected results (data to 12 February 2026)

| Question | Amount | Count |
|---|---|---|
| Q1 unbilled usage | ₦1,937,575.00 | 29,881 events |
| Q2 SIM box loss | ₦2,200,002.00 | 5 SIMs |
| Q3 dealer commission | ₦49,853.00 | 15 dealers |

The data has 1,000 customers, so the amounts are far below what a network with millions of customers would lose. The comparable figure is the rate:
about 8% of the value of billable usage is never billed.

## Checks (`src/gold/check_gold.py`, read-only)
- Every table adds up to Silver exactly, and `leakage_summary` to the other tables.
- No phone number, hash or name in any column.
- One row per key, and no missing segment, state, LGA or dealer.
- Q1 to Q3 are also worked out again straight from Bronze by `check_silver.py`, so each figure is traced to the source.

## Build order
1. `unbilled_usage`
2. `sim_box_losses`
3. `dormant_sims`, then `dealer_commission_risk`
4. `leakage_summary`
5. Checks, and confirm that Unity Catalog shows column lineage from Gold back to Bronze

## Decisions to confirm
1. **Small groups stay visible**, with access limited instead. Recommended.
2. **Dealer names are left out**, only IDs. The brief says no names in Gold. Recommended.
3. **Only flagged dealers count towards exposure** (₦49,853). All dormant SIMs together would be ₦56,121, across 25 dealers.
   Recommended.

## Changes needed after checking the full brief
These replace what is written above once approved.

| Brief (section) | This draft | Change |
|---|---|---|
| Unbilled revenue daily and as a 30-day rolling total (6) | monthly only | daily summary with a 30-day rolling total |
| Top 20 subscriber segments (6) | 3 segments | add the tariff plan: segment and plan give 15 groups, with state 526 |
| New SIM box candidates against the 7-day average (6) | missing | store the day each SIM was first flagged, and compare |
| Flagged SIMs by State (6), regional dealer risk (6) | columns exist | no change |
| Exposure is the commission on **dormant SIMs** (5.3) | flagged dealers only, ₦49,853 | headline ₦56,121 for all dormant SIMs, with ₦49,853 of it at flagged dealers |
| Rates of ₦50 and ₦8 per **minute** (5.2) | ₦42 a call | ₦42 a minute: ₦2,016,410.20 instead of ₦2,200,002. Done in Silver (E7) |
| A credited event is not leakage (4.4) | not covered | Silver now has a CREDITED status (E5). Show credited amounts apart from leakage |

Decision 3 above was wrong: the brief defines exposure as all dormant SIMs. Decisions 1 and 2 agree with the brief.
