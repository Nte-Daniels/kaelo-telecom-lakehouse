# Kaelo Telecoms: revenue assurance lakehouse

[![Tests](https://github.com/Nte-Daniels/kaelo-revenue-assurance-lakehouse/actions/workflows/tests.yml/badge.svg)](https://github.com/Nte-Daniels/kaelo-revenue-assurance-lakehouse/actions/workflows/tests.yml)

A mobile network loses money when calls are never billed, when fraudsters route international calls through local SIMs, and when dealers are paid for SIMs nobody uses. The evidence sits in four systems that don't talk to each other. This platform joins them every night and tells each team what was lost, where, and which records prove it.

It runs in production on Databricks, unattended, and finishes about three and a half hours before the 06:00 deadline.

> Kaelo is a fictional Nigerian network. All data is synthetic, with leakage and fraud planted on purpose, so every answer can be checked against the truth.

![Architecture: five sources, Python exports, Bronze, Silver and Gold on Databricks, and three dashboards](docs/architecture/kaelo_architecture_phase1.png)

## What it finds

Production figures for 1 January to 20 February 2026: 51 days, 1,000 customers and 1.27 million network events, top-ups and bills.

| Question | Answer | Against the planted truth |
|---|---|---|
| **What did we carry but never bill?** | 35,472 events worth **₦2,301,046.88**, 8.1% of the value of billable usage | About 8% of billable events were planted as unbilled; 8.0% were found |
| **Which SIMs are SIM boxes?** | 6 SIMs that cost **₦2,470,934.20** in international call income | All 6 found, on every day they were active. No false alarms |
| **Which dealers sell SIMs nobody uses?** | 15 of 50 dealers flagged. **₦59,041.00** of commission went on 89 unused SIMs | All 15 found. No false alarms |

The planted answers are kept in a separate table for scoring. Detection never reads them.

## What each team opens in the morning

Three dashboards, one per team. The daily and 30-day figures here are part of the totals above, which cover all 51 days.

**SIM box fraud, for network operations.** The sixth SIM box started on 13 February, and its first day was enough to flag it.

![SIM box dashboard: six suspected SIM boxes on 20 February, losing 55,442 naira that day, with the calls, incoming share and active hours behind each one](docs/dashboards/sim_box_fraud.png)

| Revenue leakage, for finance | Dealer fraud, for distribution |
|---|---|
| [![Revenue leakage dashboard: unbilled usage per day, by type, and compared with the other two losses](docs/dashboards/revenue_leakage.png)](docs/dashboards/revenue_leakage.png) | [![Dealer fraud dashboard: the flagged dealers, their share of dormant SIMs and the commission paid, by state](docs/dashboards/dealer_fraud.png)](docs/dashboards/dealer_fraud.png) |
| 8.1% of the value of usage was never billed. Click to enlarge | 15 dealers, each with over half of their judged SIMs unused. Click to enlarge |

## Why the obvious query is wrong

Most of the work was in the cases where a simple query gives a confident wrong answer. The first three figures come from the 41-day starting data.

| The obvious way | What goes wrong | What this does |
|---|---|---|
| Match every network event to a bill | 33.6% looks unbilled, because incoming calls are never charged | Matches only outgoing usage: 8.0% |
| Join usage to customers on phone number | Old duplicate records add 13,683 rows | Resolves duplicates first, then checks that no event appears twice |
| Flag SIMs with over 200 calls a day, incoming ones included | Catches 5 SIM boxes and 3 honest business lines | Counts only calls made, and needs all four signals: volume, few incoming calls, back-to-back dialling, active around the clock |
| Price past usage on today's plan | A plan change rewrites history | Uses the plan, the customer and the cell location of that day |
| Judge every SIM a dealer sold | New SIMs look unused | Waits 30 full days. 70 of 500 SIMs aren't judged yet, and one left for another network unused |
| Treat a missing bill as lost money | One late billing file looks like a day of leakage | Marks those events as pending until the file arrives |

## How it works

| Stage | What happens |
|---|---|
| **Ingest** | Python exports read Salesforce, Postgres and billing files. Phone numbers are hashed with a secret key that Databricks never holds. Every delivery ends with a manifest of record counts. |
| **Bronze** | Keeps everything as received, with the source file on every row. |
| **Silver** | Uses a file only if its count matches the manifest. Cleans, removes duplicates, keeps history (SCD2), matches bills to usage and applies the fraud rules. |
| **Gold** | Seven tables behind three dashboards, for finance, network operations and distribution. No phone numbers, hashes or names. |

**The night, in Lagos time.** Databricks starts the run at 02:20 and it takes about 8 minutes. A backup start at 03:20 stops at once if the night is done. At 05:00 a separate check asks whether yesterday is complete, and sends an email if it isn't.

**The data clock.** The data is from early 2026, so the platform runs a fixed 311 days behind and processes one new day each night. On a live network that setting would be 0.

## Why the figures can be trusted

- **85 checks run every night,** 53 on Silver and 32 on Gold. Many work the answer out again straight from Bronze, by a different route. If a Silver check fails, Gold keeps yesterday's figures.
- **Partial data can't pass as good news.** A damaged file is held, a customer or dealer list that shrinks by more than 10% waits for a person, and Gold marks the day incomplete.
- **Every figure can be traced.** Unity Catalog records column lineage from Gold back to Bronze, and rows keep the name of their source file.
- **Each team sees only its own data.** Permissions, column masks and a row filter live [in code](src/governance/access.py). Every deployment signs in as each role and tests what it can see and what it is refused.
- **Production changes only through a button,** from `master`, after the tests pass. A deployment that would delete or recreate anything is stopped.
- **Running a night again changes nothing.** A replayed night left all 23 tables identical.

## What went wrong, and what changed

| Problem found | Change |
|---|---|
| Phone numbers were hashed without a key, and a brute-force test recovered all 100 numbers it tried | Hashing now uses a secret key and all data was reloaded. The same attack recovers none |
| GitHub's scheduler started the first night almost five hours late | Databricks starts the night instead, with its own backup |
| SIM box losses were counted per call, but the rates are per minute | Losses now use call length. The old figure was 9% too high |
| Incoming calls counted as using a SIM, which hid unused ones | Only calls made, messages sent and data used count |
| A half-finished customer export could have closed every missing dealer's record | Manifests, and the 10% rule above |

## Try it without any accounts

You need Python 3.13. This builds all four sources in memory, about 1 million rows, and checks that the planted leakage and fraud can be found. The checks take about half a minute.

```
git clone https://github.com/Nte-Daniels/kaelo-revenue-assurance-lakehouse.git
cd kaelo-revenue-assurance-lakehouse
pip install -r requirements.txt
python -c "import secrets; open('.env', 'x').write('MSISDN_HASH_KEY=' + secrets.token_hex(32))"
python src/ingestion/generate_tariff_reference.py
python src/data_generation/validate_generator.py
python -m unittest discover -s tests
```

Some tests break things on purpose, so lines starting with `FAILED` are expected. The last line should be `OK`.

<details>
<summary><b>Run the whole platform</b></summary>

This needs your own Databricks workspace, Neon database and Salesforce developer org. Free versions of all three are enough. These are the steps this project was built with; nobody has yet followed them from an empty workspace.

1. **Settings.** Copy `settings.example.env` to `.env` and fill it in. Sign in to Databricks with `databricks auth login`, and create a catalog named `kaelo_dev`.
2. **Salesforce.** Create an External Client App with the JWT bearer flow, then run `python src/setup_salesforce.py` to create the objects and fields.
3. **Sources.** `python src/data_generation/generate_all.py` loads Salesforce, Neon and the local billing files.
4. **Deploy.** Run `python scripts/create_roles.py`, because the dashboards are shared with its groups, then `databricks bundle deploy -t dev`.
5. **Deliver the bills.** `python src/data_generation/brms_dropoff.py`
6. **Export.** Run `export_nos.py`, `export_rvms.py` and `export_brms.py` in `src/ingestion/` with `--backfill-start 2026-01-01 --backfill-end 2026-02-10`, then `export_crm.py --date 2026-02-10`, then `export_tower_reference.py` with `--month 2026-01` and again with `--month 2026-02`. Copy `src/data_generation/output/tariff_reference.csv` to `raw_landing/reference/` in the Volume.
7. **Run.** `databricks bundle run kaelo_daily -t dev`, then `python src/governance/access.py --catalog kaelo_dev --apply` for the access rules.

Some checks expect small test cases that were added after the first load. The `add_*.py` scripts and `apply_dealer_changes.py` in `src/data_generation/` add them, and each one explains itself at the top.

</details>

## Roadmap

Phase 1 is live. Phases 2 and 3 are planned, and nothing in them is built yet. The full plan, with risks and exit tests, is in [docs/ROADMAP.md](docs/ROADMAP.md).

| | Phase 2: faster, and easier to change | Phase 3: fraud the rules can't see |
|---|---|---|
| **Goal** | Warn about a SIM box within 3 hours, not the next morning | Find SIM boxes that stay under the limits on purpose |
| **How** | dbt takes over the business rules and Gold. Network events arrive as a stream | A model ranks suspicious SIMs for investigators. The rules stay |
| **The hard part** | Today's rule needs over 20 active hours, so streaming alone would save almost nothing. It needs an early-warning rule | The planted fraud follows fixed rules, so a model trained on it would only relearn them. It needs harder fraud and real decisions to learn from |
| **Done when** | dbt matches today's tables to the kobo for 7 nights, and the stream agrees with the nightly batch | It beats the rules on days it has never seen, with the same number of cases to investigate |

## Limits

- **Scale.** The volume fits free tiers: 12,000 network events a day, where a national network has millions. The design hasn't been tested at that size.
- **Perfect scores.** They show that the logic finds what it was built to find. Real fraud changes to avoid the rules, which is what Phase 3 is for.
- **Geography.** The towers cover all 36 states and Abuja, but only 119 of 774 local government areas.
- **Administrator rights.** Production jobs still run as an administrator. The nightly export has its own limited identity.

The reasons, and what a company would do instead, are in the [constraints log](docs/CONSTRAINTS_LOG.md).

## Find your way around

| Path | What is there |
|---|---|
| [`src/ingestion`](src/ingestion) | Exports, manifests and phone number hashing |
| [`src/bronze`](src/bronze), [`src/silver`](src/silver), [`src/gold`](src/gold) | The three pipelines, with their checks |
| [`src/governance`](src/governance) | Who may see what, and the proof |
| [`src/dashboards`](src/dashboards) | The three dashboards, and a check of their figures |
| [`src/data_generation`](src/data_generation) | The synthetic network and its planted fraud |
| [`databricks.yml`](databricks.yml), [`.github/workflows`](.github/workflows) | Pipelines and jobs as code, tests, nightly run and deployment |
| [`tests`](tests) | Offline tests, and three that run on Databricks. One tries every fraud limit just under, exactly on and just over |

**Design documents:** [Silver](docs/SILVER_DESIGN.md) · [Gold](docs/GOLD_DESIGN.md) · [Operations](docs/OPERATIONS_DESIGN.md) · [Access](docs/ACCESS_DESIGN.md) · [Dashboards](docs/DASHBOARD_DESIGN.md) · [Constraints](docs/CONSTRAINTS_LOG.md) · [Roadmap](docs/ROADMAP.md)

**Built with** Databricks (Lakeflow pipelines, Unity Catalog, AI/BI dashboards, Asset Bundles), Delta Lake, PySpark, SQL, Python, Neon Postgres, Salesforce and GitHub Actions.

---

Built by [Nte Daniel](https://github.com/Nte-Daniels) as a DataWithDanny project.
