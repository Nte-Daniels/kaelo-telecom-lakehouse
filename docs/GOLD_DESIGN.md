# Gold layer design

Status: approved and built on 26 December 2026. Check with `python src/gold/check_gold.py`. Written against the full project brief.

Gold turns Silver's results into the ten metrics the brief asks for, on three dashboards. It adds up, ranks and compares.
Matching, pricing, SIM box detection and dormancy stay in Silver. One rule is applied here, because it needs a total per
dealer: a dealer is flagged when more than 30% of their judged SIMs are dormant.

- **Pipeline:** `kaelo_gold_pipeline`, the third Lakeflow pipeline, schema `kaelo_dev.gold`. Runs after Silver.
- **Tables:** materialized views, so late files and corrections reach every past day.

## The ten metrics

| Dashboard | Metric in the brief | Table |
|---|---|---|
| Revenue Leakage | Unbilled revenue, daily and 30-day rolling | `leakage_daily` |
| Revenue Leakage | Unbilled events by type | `unbilled_usage` |
| Revenue Leakage | Unbilled revenue by State and LGA | `unbilled_usage` |
| Revenue Leakage | Top 20 segments by unbilled volume | `unbilled_segments` |
| SIM Box Fraud | Active candidates: count and impact | `sim_box_daily` |
| SIM Box Fraud | New candidates against the 7-day average | `sim_box_daily` |
| SIM Box Fraud | Flagged SIMs by State | `sim_box_candidates` |
| Dealer Fraud | Dealers over 30% dormant | `dealer_risk` |
| Dealer Fraud | Commission on dormant activations | `dealer_risk` |
| Dealer Fraud | Dealer risk by region | `dealer_risk` |

A seventh table, `dormant_sims`, holds the evidence behind each dealer.

## Tables

### leakage_daily: one row per day and question
- `question` (`UNBILLED_USAGE`, `SIM_BOX`, `DEALER_COMMISSION`), `amount_ngn`, `item_count`, `rolling_30d_amount_ngn`.
- `has_full_30_days` is false until 30 days of data exist, so a growing window isn't read as growing leakage.
- `is_complete` is false when a file for that day is missing or held, so a low figure isn't read as good news.
- Dealer commission falls on the day a SIM's 30 days end, because that is when it is known to be dormant.

### unbilled_usage: one row per day, segment, state, LGA and service
- Billable, billed, credited, unbilled and pending events. Expected, billed, credited and unbilled amounts.
- Credited amounts are shown beside leakage, never inside it.
- State and LGA are where the usage happened. Segment is the customer's segment that day.
- No percentages are stored, because averaging them gives wrong answers. Dashboards divide the totals.

### unbilled_segments: one row per segment, tariff plan and state, over the last 30 days
- There are only 3 segments, so "top 20" needs a finer split. Segment and plan give 15 groups; adding the state gives a few hundred.
- Ranked by number of unbilled events, which is the brief's "volume", with the amount beside it. The order differs:
  the largest group by events is prepaid TP002 in Oyo, and prepaid TP002 in Lagos costs more.
- `sim_box_events` shows how many of the events came from suspected SIM boxes. One such SIM can push a small group into the
  top 20, and that is fraud, not a billing fault. In the 30 days to 12 February the top five groups are all there for that reason.

### sim_box_daily: one row per day
- Active candidates and their loss, candidates flagged for the first time, and the average of new candidates over the 7 days before.
- On the first day of data every candidate would look new, so that count is empty. The average needs 7 known days before it,
  so it starts on 9 January.

### sim_box_candidates: one row per suspected SIM and day
- `subscriber_id`, date, first day flagged, state and LGA, segment, activating dealer, the four signals, `loss_ngn`.
- State and LGA are where the SIM made most of its calls that day, which is where to look for the box. It comes from
  `main_state_code` and `main_lga` in Silver.
- The planted answers (`sim_box_labels`) are never read.

### dealer_risk: one row per dealer who activated SIMs
- Judged, dormant and too-new SIMs, those that left for another network unused (`left_unused_sim_count`, never judged), dormant share, `is_flagged`, `dormant_commission_ngn`, and the dealer's current state, status and tier.
- `dormant_commission_ngn` covers every dormant SIM, as the brief defines it. Dashboards filter on `is_flagged` for the part
  that belongs to flagged dealers.
- `is_small_sample` marks dealers with fewer than 5 judged SIMs. The brief sets no minimum, so the flag still follows the 30%
  rule. On 3 February, 16 dealers would have been flagged instead of 15, because so few SIMs had been judged.

### dormant_sims: one row per dormant SIM that has been judged
- Activation, subscriber and dealer IDs, dates, commission, incoming calls and top-ups, and the dealer's tier and rate **on
  the activation date**, so a later change can't rewrite the evidence.

## Privacy
- No phone numbers, hashes or names, dealer names included. Investigators look an ID up in CRM.
- `subscriber_id` appears only in `sim_box_candidates` and `dormant_sims`, where someone has to act on it.
- Some groups hold fewer than 5 customers, in `unbilled_usage` and in 3 of the top 20 segments. They stay visible, because
  hiding them would make totals disagree with Silver. So these tables are internal.
- Who may open which table is E2 (masking and row filters): finance the leakage tables, the fraud and distribution teams theirs.

## Can the three amounts be added up?
Yes. They are different losses: unpaid usage, lost international call income, and commission paid for nothing. 4,200 SIM box
calls are also unbilled. Their plan prices come to ₦38,563.50, where the SIM box formula assumes ₦30,914.00 was paid, so the
total of ₦4,010,106.20 is overstated by about ₦7,650 (0.2%).

## Expected results (data to 12 February 2026)

| Measure | Expected |
|---|---|
| Unbilled usage, all days | 29,881 events, ₦1,937,575.00 |
| By type | voice 11,988, data 11,551, SMS 6,342 |
| Unbilled usage, 30 days to 12 February | 20,808 events, ₦1,345,366.24 |
| SIM boxes | 5 active every day, ₦2,016,410.20, none new after 1 January |
| Dormant SIMs | 84 of 405 judged, ₦55,662.00 at 24 dealers. One more left for another network unused |
| Flagged dealers | 15, in 11 states, with ₦49,853.00 of that commission |
| Credited | ₦119.00 matched to events |

On 13 February an ordinary SIM in Kano starts working as a SIM box (`simulate_day.py`): 1 new candidate against a 7-day average
of 0, 6 active, ₦57,467.90 lost that day.

With 1,000 customers these are far below what a network with millions of customers would lose. The comparable figure is the rate: about 8% of the value
of billable usage is never billed.

## Checks (`src/gold/check_gold.py`, read-only)
- Every table adds up to Silver exactly, and `leakage_daily` to the other tables.
- Rolling totals and 7-day averages are worked out again a second way.
- One row per key, no missing segment, state, LGA or dealer, and no phone number, hash or name in any column.
- Column lineage from Gold back to Bronze is recorded in Unity Catalog (it already is for Silver).

## Not covered here
- The three dashboards (E10), access rules (E2), the 02:00–06:00 schedule and alerts (C13).
- Credit notes with no `cdr_id` (₦50.00 today) belong to no event, so they aren't in `unbilled_usage`. They stay in Silver.

## Build order
1. `main_state_code` and `main_lga` in Silver
2. `unbilled_usage`, `unbilled_segments`
3. `sim_box_candidates`, `sim_box_daily`, with a planted new SIM box
4. `dormant_sims`, `dealer_risk`
5. `leakage_daily`, then all checks

## Decisions (all taken as recommended)
1. **"Top 20 segments" means segment, plan and state.** Recommended.
2. **The 30% rule applies to every dealer**, with small samples marked instead of left out. Recommended.
3. **Small customer groups stay visible**, with access limited instead. Recommended.
