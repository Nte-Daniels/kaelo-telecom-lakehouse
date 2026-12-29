"""
Validates the synthetic data locally, before anything is loaded.

Builds every source in memory and checks that the leakage and fraud signals
can be found the way Silver will find them: by hashing CRM MSISDNs, joining,
and applying the brief's rules. Ground truth (is_sim_box, the fraud dealer
list) is used only to score a result, never to produce it.

Makes no Salesforce, Neon or Databricks calls and writes no files.

Usage, from the repo root:
    python src/data_generation/validate_generator.py             # every check
    python src/data_generation/validate_generator.py --only B4   # one fix
Exits 1 if any check fails.
"""
import argparse
import csv
import logging
import os
import sys
from types import SimpleNamespace

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import generate_all as g

NUM_DAYS = (g.END_DATE - g.START_DATE).days + 1
FREE_TIER_CRM_RECORDS = 2_000   # 2KB each, so about 4MB of the 5MB

CHECKS = []


def check(fix_id, name):
    """Register a check. The function returns (passed, measured value as text)."""
    def register(fn):
        CHECKS.append((fix_id, name, fn))
        return fn
    return register


class Data:
    """Generated sources plus the joins Silver will make."""

    def __init__(self, built):
        self.subs = pd.DataFrame(built["subscribers"])
        self.dealers = pd.DataFrame(built["dealers"])
        self.acts = pd.DataFrame(built["activations"])
        self.ports = pd.DataFrame(built["port_events"])
        self.nos = built["network_events"]
        self.rvms = built["recharge_events"]
        self.brms = built["billing_records"]
        self.truth = built.get("ground_truth", {})

        self.subs["msisdn_hash"] = self.subs["MSISDN__c"].map(g.hash_msisdn)
        self.subs["activated"] = pd.to_datetime(self.subs["Activation_Date__c"])
        # One row per MSISDN. For duplicates, the latest activation date wins.
        self.current = (self.subs.sort_values(["activated", "Name"])
                        .drop_duplicates("msisdn_hash", keep="last")
                        .set_index("msisdn_hash"))


def share_in_crm(d, df):
    return df["msisdn_hash"].isin(d.current.index).mean()


def csv_is_current(filename, rows, script):
    """A stale reference file would be landed next to data that no longer matches it."""
    path = os.path.join(g.OUTPUT_DIR, filename)
    if not os.path.exists(path):
        return False, f"missing: run src/ingestion/{script}"
    with open(path, newline="", encoding="utf-8") as f:
        same = list(csv.DictReader(f)) == [{k: str(v) for k, v in r.items()} for r in rows]
    return same, "matches the generator" if same else f"stale: run src/ingestion/{script}"


# ── Volume ───────────────────────────────────────────────────────────────────
@check("VOL", "NOS row count unchanged")
def _(d):
    want = g.EVENTS_PER_DAY * NUM_DAYS
    return len(d.nos) == want == 492_000, f"{len(d.nos):,} of 492,000"


@check("VOL", "RVMS row count unchanged")
def _(d):
    want = g.RECHARGE_PER_DAY * NUM_DAYS
    return len(d.rvms) == want == 205_000, f"{len(d.rvms):,} of 205,000"


@check("VOL", "CRM fits the 5MB Salesforce cap")
def _(d):
    n = len(d.subs) + len(d.dealers) + len(d.acts) + len(d.ports)
    return n <= FREE_TIER_CRM_RECORDS, f"{n:,} records, about {n * 2 / 1024:.1f}MB"


@check("VOL", "IDs unique in every source")
def _(d):
    dupes = {
        "session_id": d.nos["session_id"].duplicated().sum(),
        "event_id": d.rvms["event_id"].duplicated().sum(),
        "invoice_line_id": d.brms["invoice_line_id"].duplicated().sum(),
        "port_event": d.ports["Name"].duplicated().sum(),
        "subscriber": d.subs["Name"].duplicated().sum(),
        "activation": d.acts["Name"].duplicated().sum(),
    }
    return not any(dupes.values()), f"{sum(dupes.values())} duplicates"


# ── B4: one subscriber population ────────────────────────────────────────────
@check("B4", "NOS MSISDNs are CRM subscribers")
def _(d):
    s = share_in_crm(d, d.nos)
    return s == 1, f"{s:.2%}"


@check("B4", "RVMS MSISDNs are CRM subscribers")
def _(d):
    s = share_in_crm(d, d.rvms)
    return s == 1, f"{s:.2%}"


@check("B4", "BRMS MSISDNs are CRM subscribers")
def _(d):
    s = share_in_crm(d, d.brms)
    return s == 1, f"{s:.2%}"


@check("B4", "Only ACTIVE subscribers have activity")
def _(d):
    hashes = pd.concat([d.nos["msisdn_hash"], d.rvms["msisdn_hash"]])
    ok = (hashes.map(d.current["Status__c"]) == "ACTIVE").mean()
    return ok == 1, f"{ok:.2%} of events"


@check("B4", "No activity on or before activation day")
def _(d):
    events = pd.concat([d.nos[["msisdn_hash", "event_date"]], d.rvms[["msisdn_hash", "event_date"]]])
    activated = events["msisdn_hash"].map(d.current["activated"])
    ok = (pd.to_datetime(events["event_date"]) > activated).mean()  # unmatched counts as a failure
    return ok == 1, f"{ok:.2%} of events are after activation"


@check("B4", "BRMS MSISDN matches its NOS event")
def _(d):
    m = d.brms.merge(d.nos.dropna(subset=["cdr_id"])[["cdr_id", "msisdn_hash"]],
                     on="cdr_id", how="left", suffixes=("", "_nos"))
    ok = (m["msisdn_hash"] == m["msisdn_hash_nos"]).mean()
    return ok == 1, f"{ok:.2%}"


@check("B4", "BRMS tariff plan matches CRM")
def _(d):
    ok = (d.brms["msisdn_hash"].map(d.current["Tariff_Plan_ID__c"]) == d.brms["tariff_plan_id"]).mean()
    return ok == 1, f"{ok:.2%}"


@check("B4", "SIM box SIMs are ACTIVE CRM subscribers")
def _(d):
    sims = d.nos.loc[d.nos["is_sim_box"].astype(bool), "msisdn_hash"].unique()
    ok = sum(d.current["Status__c"].get(h) == "ACTIVE" for h in sims)
    return len(sims) > 0 and ok == len(sims), f"{ok} of {len(sims)}"


# ── B5/B6: SIM box signals, computed per SIM per day ─────────────────────────
def voice_days(d):
    """One row per SIM per day, with the brief's four SIM box signals."""
    v = d.nos[d.nos["event_type"] == "VOICE_CALL"].copy()
    v["incoming"] = v["call_direction"] == "MT"
    v["start"] = pd.to_datetime(v["event_start_ts"])
    v["end"] = v["start"] + pd.to_timedelta(v["duration_seconds"], unit="s")
    v["hour"] = v["start"].dt.hour
    v = v.sort_values(["msisdn_hash", "event_date", "start"])
    keys = ["msisdn_hash", "event_date"]
    gap = (v["start"] - v.groupby(keys)["end"].shift()).dt.total_seconds()
    v["clustered"] = gap.between(0, 60)
    day = v.groupby(keys).agg(calls=("start", "size"), made=("incoming", lambda i: int((~i).sum())), incoming=("incoming", "mean"),
                              clustered=("clustered", "mean"), hours=("hour", "nunique"))
    day["high_volume"] = day["made"] > 200
    day["all_four"] = (day["high_volume"] & (day["incoming"] < 0.05)
                       & (day["clustered"] >= 0.8) & (day["hours"] > 20))
    return day


def sims(day, signal):
    return set(day.index[day[signal]].get_level_values("msisdn_hash"))


def true_sim_boxes(d):
    return set(d.nos.loc[d.nos["is_sim_box"].astype(bool), "msisdn_hash"])


def true_heavy_users(d):
    return {g.hash_msisdn(m) for m in d.truth["heavy_users"]}


@check("B5/B6", "Volume alone (>200 calls made) finds the 5 SIM boxes")
def _(d):
    found, boxes = sims(voice_days(d), "high_volume"), true_sim_boxes(d)
    return found == boxes, f"{len(found)} flagged, {len(found & boxes)} of {len(boxes)} SIM boxes"


@check("B5/B6", "Busier heavy users: volume alone flags them, all four don't")
def _(d):
    rng, first = g.stage_rng("busier_check"), g.HEAVY_USERS_BUSIER_FROM
    calls = [(f"line {n}", str(day), *call) for n in range(100) for day in [first + pd.Timedelta(days=n)]
             for call in g.heavy_user_day(rng, day)]
    day = voice_days(SimpleNamespace(nos=pd.DataFrame(calls, columns=[
        "msisdn_hash", "event_date", "event_type", "call_direction", "event_start_ts", "duration_seconds"])))
    ok = day["high_volume"].all() and not day["all_four"].any()
    return ok, f"{int(day['high_volume'].sum())} of {len(day)} days over 200, at least {day['made'].min()} made, {int(day['all_four'].sum())} flagged"


@check("B5/B6", "All four signals flag exactly the 5 SIM boxes, every day")
def _(d):
    day, boxes = voice_days(d), true_sim_boxes(d)
    found, days = sims(day, "all_four"), int(day["all_four"].sum())
    ok = found == boxes and len(boxes) == 5 and days == 5 * NUM_DAYS
    return ok, f"{len(found & boxes)} of {len(boxes)} found, {len(found - boxes)} false alarms, {days} SIM-days"


@check("B5/B6", "Heavy users look legitimate: enterprise, ~40% MT, daytime")
def _(d):
    heavy = true_heavy_users(d)
    day = voice_days(d).query("msisdn_hash in @heavy")
    segments = {d.current.at[h, "Subscriber_Segment__c"] for h in heavy}
    v = d.nos[d.nos["msisdn_hash"].isin(heavy) & (d.nos["event_type"] == "VOICE_CALL")]
    hours = pd.to_datetime(v["event_start_ts"]).dt.hour
    mt = (v["call_direction"] == "MT").mean()
    ok = segments == {"ENTERPRISE"} and 0.35 <= mt <= 0.45 and hours.between(7, 19).all() and (day["calls"] > 200).all()
    return ok, f"{mt:.1%} MT, hours {hours.min()}-{hours.max()}, min {day['calls'].min()} calls/day"


@check("B5/B6", "Ordinary voice and SMS is about 45% incoming")
def _(d):
    special = true_sim_boxes(d) | true_heavy_users(d)
    o = d.nos[~d.nos["msisdn_hash"].isin(special) & (d.nos["event_type"] != "DATA_SESSION")]
    s = (o["call_direction"] == "MT").mean()
    return 0.42 <= s <= 0.48, f"{s:.1%}"


# ── B7: dealer commission fraud ──────────────────────────────────────────────
@check("B7", "Activations agree with the subscriber record")
def _(d):
    m = d.acts.merge(d.subs, left_on="Subscriber_ID__c", right_on="Name", suffixes=("", "_sub"))
    ok = ((m["Dealer_ID__c"] == m["Dealer_ID__c_sub"])
          & (m["Activation_Timestamp__c"].str[:10] == m["Activation_Date__c"])).sum()
    distinct = d.acts["Subscriber_ID__c"].nunique()
    return ok == distinct == len(d.acts), f"{ok} of {len(d.acts)} agree, {distinct} distinct subscribers"


@check("B7", "30-day dormancy rule flags exactly the 15 fraud dealers")
def _(d):
    a = d.acts.merge(d.subs[["Name", "msisdn_hash"]], left_on="Subscriber_ID__c", right_on="Name",
                     suffixes=("", "_sub"))
    a["activated"] = pd.to_datetime(a["Activation_Timestamp__c"].str[:10])
    # Too new to judge: the 30 days must be fully covered by the data
    a = a[a["activated"] + pd.Timedelta(days=g.DORMANCY_DAYS) <= pd.Timestamp(g.END_DATE)]
    # Use means a call made, an SMS sent or data used. Incoming calls and top-ups don't count.
    events = d.nos.loc[d.nos["call_direction"] == "MO", ["msisdn_hash", "event_date"]].drop_duplicates()
    m = a.merge(events, on="msisdn_hash")
    days = (pd.to_datetime(m["event_date"]) - m["activated"]).dt.days
    a["dormant"] = ~a["Name"].isin(m.loc[days.between(0, g.DORMANCY_DAYS), "Name"])
    rate = a.groupby("Dealer_ID__c")["dormant"].mean()
    found = set(rate[rate > 0.30].index)
    truth = set(d.truth["fraud_dealers"])
    exposure = a.loc[a["dormant"] & a["Dealer_ID__c"].isin(found), "Activation_Commission_NGN__c"].sum()
    return found == truth and len(truth) == 15, (
        f"{len(found & truth)} of {len(truth)} found, {len(found - truth)} false alarms, exposure ₦{exposure:,.0f}")


@check("B7", "Dormant SIMs are ACTIVE in CRM, or left for another network, and have no trace of usage")
def _(d):
    dormant = {g.hash_msisdn(m) for m in d.truth["dormant"]}
    seen = pd.concat([d.nos["msisdn_hash"], d.nos["destination_msisdn_hash"],
                      d.rvms["msisdn_hash"], d.brms["msisdn_hash"]])
    traces = seen.isin(dormant).sum()
    active = sum(d.current["Status__c"].get(h) == "ACTIVE" for h in dormant)
    left = sum(d.current["Status__c"].get(h) == "PORTED_OUT" for h in dormant)
    return len(dormant) == active + left == 100 and left == 2 and traces == 0, f"{active} ACTIVE, {left} left, {traces} events"


@check("E4", "Every customer who left has one completed port-out, and nobody uses a SIM after leaving")
def _(d):
    out = d.ports[(d.ports["Direction__c"] == "OUT") & (d.ports["Status__c"] == "COMPLETED")]
    gone = set(d.subs.loc[d.subs["Status__c"] == "PORTED_OUT", "Name"])
    hashes = set(d.subs.loc[d.subs["Name"].isin(gone), "msisdn_hash"])
    used = d.nos["msisdn_hash"].isin(hashes).sum()
    return set(out["Subscriber_ID__c"]) == gone and out["Subscriber_ID__c"].is_unique and used == 0, f"{len(gone)} left, {used} events"


# ── B8: tariff rates ─────────────────────────────────────────────────────────
def priced(d, events):
    """Price events from the tariff reference, the way Silver will: CRM plan, then rate."""
    e = events[["cdr_id", "msisdn_hash", "event_type", "event_date", "duration_seconds", "data_volume_kb"]].copy()
    e["tariff_plan_id"] = e["msisdn_hash"].map(d.current["Tariff_Plan_ID__c"])
    e = e.merge(pd.DataFrame(g.tariff_reference_rows()), how="left",
                left_on=["tariff_plan_id", "event_type"], right_on=["tariff_plan_id", "service_type"])
    units = (e["duration_seconds"] / 60).where(e["unit"] != "SMS", 1)
    units = units.where(e["unit"] != "MB", e["data_volume_kb"].astype(float) / 1024)
    e["amount"] = units * e["rate_ngn"]
    return e


@check("B8", "One current rate for every CRM plan and service")
def _(d):
    rates = pd.DataFrame(g.tariff_reference_rows())
    have = rates[["tariff_plan_id", "service_type"]]
    need = {(p, s) for p in d.subs["Tariff_Plan_ID__c"].unique() for s in d.nos["event_type"].unique()}
    in_force = (rates["effective_from"] <= str(g.START_DATE)) & (rates["effective_to"] == "")
    ok = not have.duplicated().any() and set(map(tuple, have.values)) == need and in_force.all()
    return ok and (rates["rate_ngn"] > 0).all(), f"{len(rates)} rates for {len(need)} plan/service pairs"


@check("B8", "BRMS amounts recompute from the tariff rates")
def _(d):
    e = priced(d, d.nos[d.nos["call_direction"] == "MO"])
    m = d.brms.merge(e[["cdr_id", "amount"]], on="cdr_id", how="left")
    ok = ((m["amount"] - m["rated_amount_ngn"]).abs() <= 0.0051).mean()
    return ok == 1 and len(m) == len(d.brms), f"{ok:.2%} of {len(m):,} records"


@check("B8", "Unbilled usage can be priced (Q1 leakage)")
def _(d):
    e = priced(d, d.nos[d.nos["call_direction"] == "MO"])
    lost = e[~e["cdr_id"].isin(d.brms["cdr_id"])]
    ok = len(lost) > 0 and lost["amount"].notna().all()
    return ok, f"₦{lost['amount'].sum():,.0f} lost, {lost['amount'].sum() / e['amount'].sum():.1%} of billable value"


@check("B8", "tariff_reference.csv on disk is current")
def _(d):
    return csv_is_current("tariff_reference.csv", g.tariff_reference_rows(), "generate_tariff_reference.py")


# ── B9: duplicate subscribers ────────────────────────────────────────────────
@check("B9", "20 duplicate MSISDNs, resolved by latest activation date")
def _(d):
    dup = d.subs[d.subs["MSISDN__c"].duplicated(keep=False)]
    n = dup["MSISDN__c"].nunique()
    billed = d.brms.drop_duplicates("msisdn_hash").set_index("msisdn_hash")["tariff_plan_id"]
    hashes = dup["msisdn_hash"].unique()
    ok = sum(d.current.at[h, "Tariff_Plan_ID__c"] == billed.get(h) for h in hashes)
    return n == 20 and len(dup) == 40 and ok == n, f"{n} duplicated, {ok} resolve to the billed plan"


@check("B9", "Unresolved duplicates would double-count usage")
def _(d):
    joined = d.nos[["msisdn_hash"]].merge(d.subs[["msisdn_hash"]], on="msisdn_hash")
    extra = len(joined) - len(d.nos)
    return extra > 0, f"{extra:,} extra rows from a naive CRM join"


# ── B10: unbilled means missing from BRMS ────────────────────────────────────
@check("B10", "Every NOS event has a unique cdr_id")
def _(d):
    nulls = d.nos["cdr_id"].isna().sum()
    return nulls == 0 and d.nos["cdr_id"].is_unique, f"{nulls:,} null"


@check("B10", "Q1 on billable (MO) events finds 7-9% unbilled")
def _(d):
    # The rule Silver will apply: only MO events are billable
    billable = d.nos[d.nos["call_direction"] == "MO"]
    s = (~billable["cdr_id"].isin(d.brms["cdr_id"])).mean()
    naive = (~d.nos["cdr_id"].isin(d.brms["cdr_id"])).mean()
    return 0.07 <= s <= 0.09, f"{s:.2%} of {len(billable):,} MO events (without the MO filter: {naive:.1%})"


@check("B10", "MT events have no BRMS record")
def _(d):
    mt = d.nos[d.nos["call_direction"] == "MT"]
    n = mt["cdr_id"].isin(d.brms["cdr_id"]).sum()
    return len(mt) > 0 and n == 0, f"{n} of {len(mt):,} MT events billed"


@check("B10", "No BRMS record without a NOS event")
def _(d):
    n = (~d.brms["cdr_id"].isin(d.nos["cdr_id"])).sum()
    return n == 0, f"{n} orphans"


# ── B11: one location source ─────────────────────────────────────────────────
@check("B11", "Event state matches its cell in the tower reference")
def _(d):
    tower = {r["cell_id"]: r["state_code"] for r in g.tower_reference_rows()}
    cells = pd.concat([d.nos["origin_cell_id"], d.rvms["redemption_cell_id"]])
    states = pd.concat([d.nos["state_code"], d.rvms["state_code"]])
    ok = (cells.map(tower) == states).mean()
    return ok == 1, f"{ok:.2%}"


@check("E11", "February's tower list moves one cell inside its state, adds Katsina, and changes nothing else")
def _(d):
    before = {r["cell_id"]: r for r in g.tower_reference_rows()}
    after = {r["cell_id"]: r for r in g.tower_reference_rows(g.TOWER_CHANGES_FROM)}
    moved = [c for c in before if before[c] != after.get(c)]
    added = {after[c]["state_name"] for c in after.keys() - before.keys()}
    ok = moved == ["CELL7257"] and before["CELL7257"]["state_code"] == after["CELL7257"]["state_code"] and added == {"Katsina"}
    ok &= d.nos["origin_cell_id"].eq("CELL7257").any() and before["CELL7257"]["lga_code"] == "Ikeja"
    return ok, f"moved {moved}, {len(after) - len(before)} new cells in {added}, {len({r['state_code'] for r in after.values()})} states"


@check("B11", "Every CRM state and LGA exists in the tower reference")
def _(d):
    towers = pd.DataFrame(g.tower_reference_rows())
    known = set(zip(towers["state_code"], towers["lga_code"]))
    crm = (set(zip(d.subs["Home_State_Code__c"], d.subs["Home_LGA_Code__c"]))
           | set(zip(d.dealers["State_Code__c"], d.dealers["LGA_Code__c"]))
           | set(zip(d.acts["State_Code__c"], d.acts["LGA_Code__c"])))
    names = towers.drop_duplicates("state_code")["state_name"]
    ok = crm <= known and names.is_unique
    return ok, f"{len(crm & known)} of {len(crm)} found, {len(names)} states, {names.duplicated().sum()} repeated names"


@check("B11", "Events happen mostly in the subscriber's home state")
def _(d):
    s = (d.nos["msisdn_hash"].map(d.current["Home_State_Code__c"]) == d.nos["state_code"]).mean()
    return 0.85 <= s <= 0.97, f"{s:.1%}"


@check("B11", "Subscribers are spread by state population")
def _(d):
    codes = [code for code, _ in g.NIGERIAN_STATES]
    weights = pd.Series({c: g.STATE_WEIGHTS.get(c, 1) for c in codes})
    want = weights / weights.sum()
    have = d.current["Home_State_Code__c"].value_counts(normalize=True).reindex(codes, fill_value=0)
    gap = (have - want).abs().max()
    return gap <= 0.03, f"Lagos {have['LA']:.1%} (target {want['LA']:.1%}), largest gap {gap * 100:.1f} points"


# ── NULL handling ────────────────────────────────────────────────────────────
@check("NULL", "No NaN in rows sent to Postgres")
def _(d):
    n = sum(v != v for df in (d.nos, d.rvms) for row in g.to_db_rows(df) for v in row)
    missing = sum(v is None for df in (d.nos, d.rvms) for row in g.to_db_rows(df) for v in row)
    return n == 0 and missing > 0, f"{n:,} NaN values, {missing:,} proper NULLs"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--only", help="Run one group, e.g. B4")
    args = parser.parse_args()
    sys.stdout.reconfigure(encoding="utf-8")
    logging.getLogger().setLevel(logging.WARNING)

    selected = [c for c in CHECKS if not args.only or c[0] == args.only]
    if not selected:
        parser.error(f"unknown group {args.only}; choose from {sorted({c[0] for c in CHECKS})}")

    data = Data(g.build_all())
    failed = 0
    for fix_id, name, fn in selected:
        try:
            ok, measured = fn(data)
        except (KeyError, AttributeError) as e:
            # The column or function this check needs doesn't exist yet
            ok, measured = False, f"missing {e}"
        failed += not ok
        print(f"{'PASS' if ok else 'FAIL'}  {fix_id:<6} {name:<58} {measured}")
    print(f"\n{len(selected) - failed} passed, {failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
