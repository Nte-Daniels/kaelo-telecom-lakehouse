# Access rules: who sees what

**Status: approved 28 December 2026. Steps 1 to 4 done: the rules are live in dev and production.** Covers governance (7.2, 9) and the stakeholders (8) in the brief.

## Why
Today one person has every right and nobody else has any, so there are no rules to rely on. GitHub also holds a token with all of
that person's rights in the workspace, other projects included. When the dashboards open, each team should see its own figures
and no more, and the nightly run should be able to do its job and nothing else.

## Who sees what
Anything not listed is refused.

| Role | Stands for | Reads |
|---|---|---|
| `kaelo_finance` | CFO | Gold totals: `leakage_daily`, `unbilled_usage`, `unbilled_segments`, `sim_box_daily`, `dealer_risk` |
| `kaelo_fraud` | Head of Network Ops | `sim_box_candidates`, `sim_box_daily`, and the SIM box rows of `leakage_daily` |
| `kaelo_distribution` | Head of Distribution | `dealer_risk`, `dormant_sims`, and the dealer rows of `leakage_daily` |
| `kaelo_audit` | Internal Audit, Compliance | all of Gold and Silver, so any figure can be traced, without phone number hashes |
| engineering | Data Engineering | everything |

- **Finance gets no list of single customers.** It needs the amounts, not who they are.
- **Nobody outside engineering reads Bronze** or the landing files.

## How
**Permissions** decide which tables a role can open. Two rules work inside a table:

- **Row filter on `gold.leakage_daily`**, the one table that three teams share. Finance and audit see all three questions, fraud and
  distribution only their own.
- **Column masks**
  - `msisdn_hash` and `destination_msisdn_hash` in Silver: only engineering and the pipelines see them. A hash still follows one
    person through every table, so audit gets a masked value.
  - `dealer_name` in Silver: engineering and audit.
  - `subscriber_id` in `gold.dormant_sims`: audit only. Distribution acts on the dealer and the activation, not the customer.
    Fraud does see it in `sim_box_candidates`, because blocking a SIM starts from it.

Both rules refuse by default: someone in no role gets no rows and only masked values.

**Tags** on tables and columns: `question` (Q1–Q3), `owner`, and `personal_data` (`pseudonym`, `business`, `staff` or `none`). `access.py`
stops if a table isn't listed or a column that looks personal has no tag, so a new one can't slip in unnoticed.

**In code:** roles, permissions, masks, the row filter and tags all live in one list, `src/governance/access.py`, applied by the
deploy button. It also removes anything that isn't on the list. The pipeline code doesn't change (see "What step 1 found").
A new table starts with no permissions, so nobody outside engineering can read it before its rules are applied.

**Permissions go table by table, never to a whole schema.** That would also open every other table in it, and each one added later.
Databricks also keeps an internal, unmasked copy behind every pipeline table (`__materialization_...`). Tested: it refuses that copy
even to someone with the whole schema.

## Identities for GitHub
Two service identities replace the full-rights token, so a leak of one does limited damage:

| Identity | Can | Can't |
|---|---|---|
| `kaelo-nightly` | write landing files, start `kaelo_daily`, read what the readiness check reads | change code, read customer data, touch other projects |
| `kaelo-deploy` | update the Kaelo pipelines, jobs and access rules in production | touch dev or other projects |

GitHub can sign in to Databricks without any stored password, but that needs the account console, which Free Edition doesn't have.
So each identity gets a secret, which GitHub stores. It is swapped for a one-hour token on every run.

## How it is proven
- **A test identity per role** runs the same list of questions through a Databricks job: what it must see, and what it must be
  refused. The refusals matter most. This needs no passwords.
- **Nothing changes for the pipelines:** every table is compared before and after. The danger is a pipeline reading its own masked
  values: joins on the hash would then quietly fail.
- **Refresh time** is compared too. Step 1 found no extra rebuilding, but on small tables.
- The nightly run and the deploy button each run once with the new identities. Only then is the old token deleted.

## Build order
Dev first, production through the deploy button.
1. Try the uncertain parts on small test tables in dev: a group, a test identity, a mask on a pipeline table, a tag
2. The list and the script that applies it: masks and the row filter first, with every table compared before and after
3. Permissions and tags from the same list, with the role tests
4. Production
5. The two GitHub identities. Daniel runs the script that stores their secrets

## What step 1 found
Tried in dev on small throwaway tables, with one test identity.

| Question | Answer |
|---|---|
| Do masks and row filters work on pipeline tables? | Yes, on materialized views and on an SCD2 table |
| Does the pipeline still join on a masked column? | Yes. Contents were identical without masks, with them, and after a full rebuild, because the pipeline's owner is let through |
| Is a restricted identity held back? | Yes. It saw only its own question and masked hashes, looking up a known hash found nothing, and tables it wasn't given were refused |
| Can permissions go to a workspace group? | No: `PRINCIPAL_DOES_NOT_EXIST`. They can go to a service identity |
| Can a mask or filter check a workspace group? | Yes, with `is_member`. `is_account_group_member` doesn't see these groups |
| Do masks slow the refresh down? | Not in this test. With new rows, the masked tables were still updated in part, not rebuilt |
| Do tags, permissions and masks survive a full rebuild? | Yes, all of them |
| Must masks be written in the pipeline code? | No. `ALTER ... SET MASK` and `SET ROW FILTER` work too, and survived a full rebuild with nothing in the code |
| Does taking a mask out of the pipeline code remove it? | No. It stayed, with no warning |

So masks are applied by `access.py`, not by the pipelines. In the pipeline code they would need every column of a table listed by
hand, and the code could say one thing while the table did another. `access.py` reads what is really there and corrects it.

A role is a workspace group, which the masks and the filter check, and `access.py` gives the table permissions to each member of it.
If the pipelines ever run as another identity, it must be let through the masks first, or their joins would quietly find nothing.

## What step 2 did
`src/governance/access.py` holds the rules and applies them. The functions behind them live in their own schema, `governance`.
- **Masks go by column name:** every Silver and Gold table with a number hash or a dealer name is covered, including tables added later.
  Today that is 11 columns, plus the customer ID in `gold.dormant_sims`: 11 tables in all. `leakage_daily` has the row filter.
- **Nothing changed for the pipelines:** all 23 tables (1,624,535 rows) came out identical after a full rebuild with the rules on.
  Silver took 177 seconds instead of 189, Gold 67 both times.
- **It notices changes made by hand:** a removed filter, a wrong mask, an extra mask and a weakened function were each reported and repaired.

## What step 3 did
- `scripts/create_roles.py` makes the four groups and one test identity in each. Nobody can sign in as one: they have no password or key.
- `access.py` now also gives the permissions and sets the tags: 43 permissions, and tags on all 23 tables.
- `src/governance/check_roles.py` asks the same questions as each test identity, on the real tables, in about 40 seconds:

| Role | Opens | Refused | Leakage rows | Protected columns it sees |
|---|---|---|---|---|
| finance | 5 tables | 62 | all three questions | none |
| fraud | 3 | 64 | SIM box only | customer ID of SIM box candidates |
| distribution | 3 | 64 | dealers only | none |
| audit | 23 | 44 | all three | dealer names and customer IDs, no number hashes |

"Refused" counts Bronze, the internal copies and the pipeline logs. Each role was also refused six attempts to get round the rules:
removing a mask or the filter, giving itself more, making a table or function, and listing the landed files.
- **The check can fail:** before the permissions existed, 10 of its 20 checks failed. With the filter weakened and a schema opened on
  purpose, 3 failed, and `access.py` listed exactly those changes.

## What step 4 did
- The deploy button now applies the rules to production and then checks them as each role. It takes under a minute more.
- The first press applied all 134 rules, and all 20 role checks passed. All 23 tables (1,765,641 rows) were identical before and after.
- The production job then ran once with the rules on. All its checks passed, and the tables were still identical.
- Rules are only checked when the button is pressed, so a change made by hand in between goes unnoticed until then. Only an
  administrator could make one.

## Limits
- **Groups only half work.** This workspace has only workspace-level groups, and Unity Catalog gives permissions only to account-level
  ones (step 1 confirmed it). In a company the roles would be groups from the staff directory, with permissions given to the group.
- **There is one real user**, an administrator, who can always change these rules. The roles are proven with test identities, not people.
- **The pipelines still run as Daniel.** A company would use a service identity. Moving the ownership of every table is a separate
  change with its own risk, so it stays out and goes in `CONSTRAINTS_LOG.md`.
- **Dashboards must use the viewer's own rights.** One published with the author's rights would skip all of this.

## Decisions
1. **Four reading roles** taken from the brief's stakeholders. Recommended.
2. **The row filter splits by question, not by state.** The brief names no regional managers, so a state filter would serve nobody. Recommended.
3. **Two GitHub identities instead of one.** The one used every night can't change code. Recommended.
