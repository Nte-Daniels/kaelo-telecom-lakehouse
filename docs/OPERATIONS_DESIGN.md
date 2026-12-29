# Daily run, alerts and deployment

Status: approved on 26 December 2026 and built. The first night started by Databricks ran on 29 December 2026: it began at 02:20,
finished at 02:28, and the 05:00 check passed.

The brief asks for a run between 02:00 and 06:00 Lagos time, an immediate alert on failure, and Databricks Asset Bundles with
GitHub Actions. Today every step is started by hand from a laptop.

## The night

| Lagos time | Where | What |
|---|---|---|
| 02:20 | Databricks job `kaelo_start_nightly` | tell GitHub to start the night, and check that it began |
| right after | GitHub Actions | make the day's data (this project only), run the four exports, start the Databricks job |
| after that | Databricks job `kaelo_daily` | Bronze, Silver, Silver checks, Gold, Gold checks |
| 03:20 | Databricks job `kaelo_start_nightly` | the backup: start the night again. It stops at once if yesterday is already done |
| 05:00 | Databricks job `kaelo_readiness` | is yesterday in Gold, and is any file held? |
| 06:00 | | figures due |

By hand, the exports and three layers take about 5 minutes, so there is time to fix a problem and run again before 06:00.

- **02:20, not 02:00:** GitHub delays or drops jobs that start on the hour, and another job in this workspace runs at 02:00.
- **Databricks starts the night, not GitHub's timer.** On the first scheduled night, 28 December 2026, nothing had started by 05:00, and
  the check caught it. GitHub's run came at 09:07, at least 4 hours 47 minutes late. Databricks' timer was exact, so it now
  tells GitHub to begin. It holds a GitHub token for that, limited to Actions in this one repo.
- **The backup is a second start from Databricks at 03:20.** A night takes about 8 minutes, so it can still finish before the 05:00
  check. The first start may run for 50 minutes at most, because Databricks skips a start while the last one is still going.
- **GitHub's timer is the last resort,** at several times. On 29 December 2026 none of its three night starts had come by 07:40, so
  it can't protect the 06:00 deadline. Each start stops at once if yesterday is already complete in Gold, and repeats a
  night that failed. A missed CRM snapshot can't be fetched later, which is why there are daytime ones too.
- **If Silver's checks fail, Gold isn't updated.** Yesterday's figures stay, which is safer than wrong ones.
- **A held or missing file doesn't stop the run.** Silver leaves it out and Gold marks the day incomplete, so it raises an alert
  instead. The Silver checks ask whether Silver is right about the files it accepted; the 05:00 check asks whether all arrived.
- **Running twice is safe.** Exports skip what hasn't changed, and the 3 days before are always rechecked.

## Where the exports run
**GitHub Actions. Recommended.**

| Option | For | Against |
|---|---|---|
| Laptop | works today | must be on at 02:00 |
| Databricks job | one place for everything; a test on 26 December reached Neon and Salesforce | the phone number key would sit beside the hashes it protects |
| **GitHub Actions** | the key stays outside Databricks; the brief already names it | the start can be late, so the 05:00 check is independent of it |

The exports would use about 4 minutes a night, against roughly 2,000 free minutes a month for a private repo.

## Alerts

| Problem | Who notices | Alert |
|---|---|---|
| an export fails | GitHub Actions | email from GitHub |
| a layer or a check fails | `kaelo_daily` | email from Databricks |
| GitHub doesn't start when told to | `kaelo_start_nightly` | email from Databricks |
| anything else left Gold out of date | `kaelo_readiness` | email from Databricks |
| a file is held | `kaelo_readiness` | email from Databricks |

Each one is tested by breaking something on purpose. Databricks emails go to whoever deploys the bundle, so no address is written
in the repo. The schedule of `kaelo_readiness` is written but paused until step 7.

**When a file is held**, the alert names it and the reason:
- `COUNT_MISMATCH` or `NO_MANIFEST`: the file was damaged or never finished. Send the day again with
  `python src/ingestion/export_<source>.py --date <day> --resend`, then run `kaelo_daily`. Without `--resend` the export sees that
  the source hasn't changed and sends nothing.
- `SHRANK_OVER_10_PERCENT`: ask the CRM team whether the drop is real. If it is, use `approve_snapshot.py`; if not, export again.

## Setup in code
- `databricks.yml` describes the three pipelines and two jobs, with two targets: `dev` (`kaelo_dev`) and `prod` (`kaelo_prod`).
- The catalog name is a setting: `kaelo.catalog` on each pipeline, `KAELO_CATALOG` for the scripts. A pipeline without it fails,
  so production can't read dev by accident.
- The existing dev pipelines are linked to the bundle, not recreated, so their tables and history stay. Read `databricks bundle
  plan` before every deploy: it must not delete or recreate a pipeline.
- Only `src/bronze`, `src/silver` and `src/gold` are uploaded to Databricks.
- `kaelo_prod` starts with the same 46 days as dev, then runs nightly. Dev runs only when asked. NOS, RVMS and BRMS were loaded
  through the normal exports. Salesforce can't replay past days, so the daily CRM snapshots were copied from dev's landing
  folder (`copy_crm_history.py`): they are the only record of when a dealer or plan changed.
- `prevent_destroy` guards every schema, volume and pipeline, because deleting one would delete its data.
- **On every push** (`tests.yml`): unit tests, generator checks, a linter and a check of `databricks.yml`. No passwords.
- **To production** (`deploy.yml`): only by a button in GitHub, only from `master`, only after the tests pass, and never if the plan
  would delete or recreate something. The first deployment was made by hand, to create production.
  It then applies the access rules and checks them as each role (`ACCESS_DESIGN.md`). A new table has no rules until the nightly run
  has built it and the button is pressed again. Until then nobody but an administrator can open it.

## A day of data for every night
The data is from early 2026, so a real nightly run would find nothing and fail. A setting, `KAELO_DAYS_BEHIND`, makes the exports
treat the data as if it were running that many days late. With 311, the run of 28 December 2026 processes 19 February, and
each night the next day. It is written in `nightly.yml` and `databricks.yml`, and a test checks that the two agree. A real
company would leave it at 0.

- `simulate_day.py --load` makes that day's data first, and any day a missed night left out. It is a separate step, so it can be
  removed without touching the pipeline. More than 7 missing days stops it, because that means a wrong setting.
- BRMS files lived on the laptop, where GitHub can't see them. They now arrive in the Volume `bronze.brms_dropoff`, which plays the
  part of the billing server. Each environment has its own. Neon and Salesforce are shared, so when dev needs days that only
  production's simulator made, `BRMS_DROP_FOLDER` lets it read production's folder; otherwise those days would look unbilled.
- Neon grows by about 5MB a day, so there is room until about the middle of February 2027. The simulator stops with an error at 450MB, before the limit.

## Secrets (entered by Daniel, never in chat or the repo)
- GitHub: the Neon login, the Salesforce key, `MSISDN_HASH_KEY`, and two ways into Databricks. `scripts/set_github_secrets.py`
  sets them all without showing any. The nightly run gives the source passwords only to the step that collects data.
- The two ways into Databricks: the nightly run signs in as `kaelo-nightly`, which can land files and start `kaelo_daily` and little
  else (`ACCESS_DESIGN.md`). Only the deploy button uses the token with full rights.
- Databricks: `kaelo/github_actions_token`, which can only use Actions in this repo. It can't read or change code, but it could also
  press the deploy button, which deploys only what is on `master`.
- The deploy token expires on 27 March 2027 and the nightly key a day later. The GitHub token was meant to get the same date,
  so all three go on the calendar together. If the nightly key or the GitHub token
  has expired, an alert says so the same night. An expired deploy token only stops the deploy button.
  `set_github_secrets.py` renews the two Databricks ones; with `--nightly`, only the nightly key.
- **On and off:** the schedule does nothing until the repository variable `NIGHTLY_ENABLED` is `true`.

## Build order
1. Catalog as a setting, with dev unchanged and every check still passing (done)
2. `databricks.yml` for dev, linked to the existing pipelines; checks that run inside Databricks (done: a failed Silver
   check stops Gold)
3. The BRMS drop folder and `KAELO_DAYS_BEHIND` (done)
4. `kaelo_readiness` and the alerts, each tested by a failure (done: late figures, a failed check, three held files, and
   a day whose only billing file was held, which showed as pending and not as lost revenue)
5. Tests on every push: `tests.yml`, which needs no passwords. The one test that logs in to Databricks is in `tests/databricks`
   (done: a branch broken on purpose failed on GitHub and sent its email)
6. Production: create, load 46 days, compare every table with dev (done: all 22 Silver and Gold tables identical, 1,623,286 rows)
7. The nightly schedule. Three nights are replayed one after another by hand, then one real night proves that it starts by itself
   (16 to 18 February replayed on 27 December 2026, each matching the simulator's prediction; the schedule is on since 28 December)

## Limits
- Free Edition has no uptime guarantee, one active pipeline per type, and a daily compute quota shared with the other projects
  in this workspace. If the quota runs out, compute stops for the rest of the day, and with it the 05:00 check.
- The deploy button's token carries all of Daniel's rights in the workspace, and production's jobs run with them (Constraint 8).

## Decisions (all taken as recommended)
1. **Exports run in GitHub Actions**, so the phone number key stays out of Databricks. Recommended.
2. **A real production copy in `kaelo_prod`** runs nightly, and dev is for changes. Recommended.
3. **The data runs a fixed number of days behind**, one new day each night. Recommended.
