# Dashboard design

Three Databricks AI/BI dashboards, one per question, showing the ten metrics in `GOLD_DESIGN.md`.

| Dashboard | Made for | Who may open it |
|---|---|---|
| Revenue Leakage | CFO | `kaelo_finance`, `kaelo_audit` |
| SIM Box Fraud | Head of Network Operations | `kaelo_fraud`, `kaelo_audit` |
| Dealer Fraud | Head of Distribution | `kaelo_distribution`, `kaelo_audit` |

## Rules
- **Each reader sees the data with their own rights.** A dashboard can also run with the publisher's rights. Then everyone who opens it
  would read as an administrator, past every mask and the row filter. So `embed_credentials` is off, and the check confirms it.
- **Only Gold is read.** The queries add up, rank and divide. Matching, pricing and detection stay in Silver, so a figure can't differ
  between a dashboard and a table.
- **The queries name no catalog.** `databricks.yml` sets it, so the same file works in dev and production.
- **Every dashboard says how far its data goes**, and says so if a file is missing. A low figure then isn't read as good news.
- **Nothing is hidden behind a filter.** The brief asks for fixed dashboards, not self-serve.

## What each one shows

### Revenue Leakage
- Latest day, last 30 days, and share of usage value not billed.
- Per day, and the 30-day rolling total. Two charts, because one is about 30 times the other. The rolling line starts on day 30.
- Unbilled events by type, and the three kinds of loss side by side. The CFO asked for one total, and it is the only place that has it.
- By state, by state and LGA, and the top 20 segments with the number of events that came from suspected SIM boxes.

### SIM Box Fraud
- Active candidates, loss on the latest day and in 30 days, and new candidates beside the average of the 7 days before.
- Candidates and loss per day, new against average, flagged SIMs by state.
- Every SIM flagged in the last 30 days: its own loss, the days it was flagged, and the four signals from the last of them, so an
  investigator can judge the flag and act on it. A SIM that has gone quiet stays on the list.

### Dealer Fraud
- Flagged dealers, commission paid on dormant SIMs, the part at flagged dealers, and the share of judged SIMs that are dormant.
- Flagged dealers with a caution when fewer than 5 SIMs were judged, exposure by state, and every dormant SIM as evidence.
- These figures cover all judged SIMs, not the last 30 days.

## Files and changes
- `src/dashboards/*.lvdash.json` are the source. `databricks.yml` publishes them with the rest.
- To change one: edit it in the browser in dev, then bring it back with `databricks bundle generate dashboard --resource <name> --force`,
  and commit.
- A dashboard edited by hand stops the next deployment to that environment, so nobody's work is overwritten unseen. Bring the edit back as above,
  or drop it with `bundle deploy --force` once someone has agreed to lose it.
- Publishing by hand with the publisher's rights isn't noticed by a deployment (tested), only by the check below. Undo it with
  `databricks lakeview publish <id> --embed-credentials=false --warehouse-id <id>`.

## Checks
- `tests/test_dashboards.py` (offline): only Gold tables its readers may open, no catalog in a query, every chart uses columns that exist.
- `src/dashboards/check_dashboards.py`: runs every query as each role that may open the dashboard, compares the headline figures with
  totals worked out from Silver, and confirms that each reader's own rights are used. Runs on every deployment.

## Not covered
- States appear as codes (`LA`, `KN`). Gold has no state names yet.
- No scheduled emails of the dashboards.
