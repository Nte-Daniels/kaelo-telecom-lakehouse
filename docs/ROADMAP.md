# Roadmap: Phases 2 and 3

Status: planned on 29 December 2026. Nothing here is built. Phase 1 runs every night and stays the record that finance reads
until something better has proven itself beside it.

| Phase | In one line |
|---|---|
| 1, live | Every morning: what was lost yesterday, by whom, and the records that prove it |
| 2 | The same rules in dbt, where they are easier to test and change, and a SIM box warning within hours |
| 3 | A model that finds fraud built to stay under the rules |

Two rules hold for both:
- **New parts run beside the old ones first.** They take over only after matching or beating them for an agreed time.
- **No model or stream changes the finance figures.** Those stay traceable to a bill, a call or a commission.

## Phase 2: dbt, then streaming

dbt comes first. It carries less risk, and the SIM box rule should live in one place before a second system needs it.

### 2A. Business rules move to dbt

**Why.** The rules sit in one long Python file. They are correct, but a finance analyst can't read them, and a change to one rule
rebuilds and rechecks everything. dbt gives each rule its own SQL model, with its tests and description next to it.

| Stays in Lakeflow | Moves to dbt |
|---|---|
| Bronze and Auto Loader | Pricing, and matching bills to usage |
| The file audit: which deliveries can be trusted | SIM box and dormancy rules |
| Cleaning, removing duplicates, history (SCD2) | All of Gold |

Lakeflow is built to take in files and keep history. dbt is built for SQL rules, tests and documentation.

**Steps**
1. Create the dbt project with `staging`, `intermediate` and `marts`, reading the clean Silver tables as sources.
2. Move one question at a time, starting with unbilled usage. Build into a separate schema.
3. Turn today's checks into dbt tests. The planted cases, such as the plan change and the credit notes, become unit tests.
4. Every night, compare each dbt table with the current one, row by row.
5. Switch the dashboards over, then retire the old tables.

**Done when**
- Every table matches for 7 nights in a row, to the kobo.
- Each metric has a description, tests and lineage in the published dbt docs.
- A pull request builds and tests only the models it changes.

**Risks**

| Risk | Answer |
|---|---|
| dbt can replace a table when it rebuilds it, which could drop its masks and permissions | Test it on a throwaway table first, as Phase 1 did for pipelines. The role tests run after every build |
| Two copies of a rule drift apart during the move | The nightly comparison fails on the first difference |
| The night gets longer | It takes about 8 minutes of a 4-hour window. Measure it, and stop at 30 |

### 2B. SIM box warnings from a stream

**Why.** An active SIM box costs about ₦9,400 a day, and today it is reported the next morning.

**Streaming alone wouldn't fix that.** The current rule needs more than 200 calls made and more than 20 active hours in one day. The planted
boxes make 220 to 280 calls a day, so they can't meet it before hour 21, however fast the data arrives. The gain has to come from a
second, earlier rule:

| | Early warning (new) | Confirmed (today's rule) |
|---|---|---|
| Looks at | the last 3 hours | the whole day |
| Signals | back-to-back dialling, almost no incoming calls | all four |
| Result | a case for an investigator to watch | counted as a loss |

**Only this question needs a stream.** Bills arrive once a night, and a SIM needs 30 days to be called unused. Streaming those would
cost more and answer nothing sooner.

**Design**
- Network events go to a Kafka topic as they happen, and a Lakeflow streaming table reads them.
- Phone numbers are hashed before they reach the topic, with the same key and the same code.
- Events are counted by the time of the call, not of arrival. Late ones are accepted for a set time, and after that the nightly batch corrects the day.
- Both rules read their limits from one table, so they can't disagree.
- The nightly batch stays the record. Each morning it is compared with what the stream saw.

**Done when**
- Every planted SIM box raises a warning within 3 hours of its first burst.
- The three honest business lines raise none.
- For 7 days, the stream and the batch hold the same calls.
- A stream stopped on purpose for an hour catches up, with nothing lost or counted twice.

**Risks**

| Risk | Answer |
|---|---|
| Free Edition runs one pipeline of a kind at a time and has a daily compute limit, so a stream that never stops would block the nightly run | Read the stream in short bursts, every 15 minutes outside the night window. A company would keep it running |
| Free Edition may not reach a Kafka service | Test the connection before building anything on it. If it fails, land a small file every few minutes and let Auto Loader read it |
| Too many warnings, and people stop reading them | Tune on the past 51 days first. Count false alarms per week from the first day |

## Phase 3: a model for fraud the rules can't see

**Why.** The rules have fixed limits, and anyone who learns them can stay below: split the calls over more SIMs, add a few incoming calls,
rest at night. A model can weigh many weak signals together.

**The data has to come first.** The planted boxes follow the same four signals that the rules look for. A model trained on them would
score perfectly and learn nothing new.

**Steps**
1. **Harder fraud.** Plant boxes that rotate SIMs, stay under 200 outgoing calls, fake incoming calls or keep office hours. Measure how many the rules miss. That gap is what the model has to close.
2. **Decisions as labels.** Give investigators a small table to record the result of each case: fraud, honest or unclear. With real data, this matters more than the choice of model.
3. **Features** built from Silver, per SIM and day: call spacing, number of different people called, share of repeat contacts, movement between cells, share of incoming calls, and how all of it compares with the SIM's own past.
4. **A simple model first:** gradient-boosted trees, tracked in MLflow and registered in Unity Catalog. Train on earlier days and test on later ones, with every SIM of a fraud group on the same side of the split.
5. **Run it unseen for 30 nights.** Compare its cases with the rules before anyone acts on them.

**How it is used**
- It ranks SIMs for investigation. It never blocks one, and never feeds the leakage figures.
- Every score comes with its three main reasons, because an investigator has to defend the decision.
- The rules keep running. They are the fallback, and the explanation that audit can check.

**Done when**
- With the same number of cases per day, it finds more planted fraud than the rules, on days it has never seen.
- It keeps every case the rules already find.
- The honest business lines stay off the list.
- A warning is raised when the incoming data stops looking like the training data.

**Not for dealers yet.** There are 50 dealers with SIM sales, and 15 are planted as fraudulent. That is too few to train on, and the 30% rule
is easy to explain. It can be reconsidered when there are hundreds.

## Before Phase 2 starts

- **Production runs as a service identity,** not as an administrator (Constraint 8). More moving parts should not mean more administrator rights.
- **Source storage.** Neon fills up around mid-February 2027 at the current rate, so older days have to be archived first.

## Not planned

Writing back to the CRM and self-serve analytics. Both are outside the scope of the project.
