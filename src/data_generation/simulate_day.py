"""
Adds one day of source data after the backfill, the way a live network would.

  python src/data_generation/simulate_day.py --date 2026-02-11          generate and check, load nothing
  python src/data_generation/simulate_day.py --date 2026-02-11 --load   then load it into Neon, Salesforce and BRMS

  python src/data_generation/simulate_day.py --load                     every day missing up to yesterday (nightly run)

Run the days in order. On top of ordinary traffic, some days carry planted cases:
  11 February  a dormant SIM of a fraudulent dealer gets a top-up dated 20 January
  12 February  that top-up is reversed, one customer changes plan, and one number passes to a new customer
  13 February  an ordinary SIM in Kano starts working as a SIM box
  24 February  the three honest business lines get busier, and make over 200 calls a day from then on
Loading a day twice changes nothing. Afterwards run the exports with --date.
The nightly run follows KAELO_DAYS_BEHIND, and catches up by itself after a missed night.
"""
import argparse
import os
import sys
from datetime import date, datetime, timedelta
from types import SimpleNamespace

import pandas as pd
import psycopg2
from simple_salesforce import Salesforce

import generate_all as g
from brms_dropoff import deliver
from validate_generator import voice_days

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "ingestion"))
from landing import yesterday
from neon import fetch

FIRST_DAY, CHANGE_DAY, NEW_BOX_DAY = date(2026, 2, 11), date(2026, 2, 12), date(2026, 2, 13)

PLAN_CHANGE = ("SUB000562", "TP005", "TP001")          # subscriber, old plan, new plan
LEAVING = "SUB000780"                                   # gives up the number ...
NEW_CUSTOMER = {"Name": "SUB001021", "Tariff_Plan_ID__c": "TP004", "Subscriber_Segment__c": "POSTPAID",
                "Activation_Date__c": str(CHANGE_DAY)}  # ... which passes to this one
TOPPED_UP_DORMANT = "SUB000445"                         # activated 1 January by DLR0007, never used
TOP_UP_AT = datetime(2026, 1, 20, 14, 5, 0)
NEW_SIM_BOX = "SUB000043"                               # prepaid, in use since 2022

NEON_STOP_MB = 450   # the free plan ends at 512MB; a day adds about 5MB
MAX_CATCH_UP = 7     # more missing days than this means a wrong setting, not a missed night


def crm_on(day):
    """Subscribers as CRM shows them at the end of a day."""
    crm = g.build_crm()
    subscribers = [dict(s) for s in crm["subscribers"]]
    if day >= CHANGE_DAY:
        by_name = {s["Name"]: s for s in subscribers}
        subscriber, old, new = PLAN_CHANGE
        assert by_name[subscriber]["Tariff_Plan_ID__c"] == old
        by_name[subscriber]["Tariff_Plan_ID__c"] = new
        subscribers.append({**by_name[LEAVING], **NEW_CUSTOMER})
        by_name[LEAVING]["Status__c"] = "TERMINATED"
    truth = crm["ground_truth"]
    if day >= NEW_BOX_DAY:
        number = next(s["MSISDN__c"] for s in subscribers if s["Name"] == NEW_SIM_BOX)
        assert number not in truth["dormant"] + truth["heavy_users"] + truth["sim_boxes"]
        truth = {**truth, "sim_boxes": truth["sim_boxes"] + [number]}
    return subscribers, truth


def generate(day):
    subscribers, truth = crm_on(day)
    # The generator starts usage the day after activation. The new customer uses
    # the number at once, so give the generator (not CRM) an earlier date.
    users = [{**s, "Activation_Date__c": str(day - timedelta(days=1))} if s["Name"] == NEW_CUSTOMER["Name"]
             and s["Activation_Date__c"] == str(day) else s for s in subscribers]
    network = g.generate_network_events(users, truth, only_day=day)
    return SimpleNamespace(
        subscribers=subscribers, truth=truth, network=network,
        recharges=g.generate_recharge_events(users, truth, only_day=day),
        bills=g.generate_billing_records(network, users, only_day=day),
    )


def check(day, d):
    current = {g.hash_msisdn(s["MSISDN__c"]): s for s in g.current_subscribers(d.subscribers)}
    billable = d.network[d.network["call_direction"] == "MO"]
    lost = billable[~billable["cdr_id"].isin(d.bills["cdr_id"])]
    rates = {(r["tariff_plan_id"], r["service_type"]): r for r in g.tariff_reference_rows()}
    leakage = sum(g.rated_amount(rates[current[e.msisdn_hash]["Tariff_Plan_ID__c"], e.event_type],
                                 e.duration_seconds, e.data_volume_kb) for e in lost.itertuples())
    signals = voice_days(SimpleNamespace(nos=d.network))
    flagged = set(signals.index[signals["all_four"]].get_level_values("msisdn_hash"))
    dormant = {g.hash_msisdn(m) for m in d.truth["dormant"]}
    active = pd.concat([d.network["msisdn_hash"], d.recharges["msisdn_hash"]])
    results = [
        ("volume", len(d.network) == g.EVENTS_PER_DAY and len(d.recharges) == g.RECHARGE_PER_DAY,
         f"{len(d.network):,} events, {len(d.recharges):,} recharges, {len(d.bills):,} bills"),
        ("IDs unique", d.network["cdr_id"].is_unique and d.recharges["event_id"].is_unique, ""),
        ("one day only", set(d.network["event_date"]) | set(d.recharges["event_date"]) == {str(day)}, str(day)),
        ("active CRM subscribers only", all(current[h]["Status__c"] == "ACTIVE" for h in active.unique()), ""),
        ("dormant SIMs stay unused", not active.isin(dormant).any(), ""),
        ("unbilled share is 7-9%", 0.07 <= len(lost) / len(billable) <= 0.09, f"{len(lost) / len(billable):.2%}"),
        ("SIM boxes flagged, nobody else", flagged == {g.hash_msisdn(m) for m in d.truth["sim_boxes"]}, f"{len(flagged)} SIMs"),
    ]
    if day == CHANGE_DAY:
        for name in (PLAN_CHANGE[0], NEW_CUSTOMER["Name"]):
            h = next(h for h, s in current.items() if s["Name"] == name)
            used = int((billable["msisdn_hash"] == h).sum())
            results.append((f"{name} has billable usage", used > 0, f"{used} events"))
    if day == NEW_BOX_DAY:
        h = next(h for h, s in current.items() if s["Name"] == NEW_SIM_BOX)
        calls_made = int((d.network["msisdn_hash"] == h).sum())
        states = sorted(d.network.loc[d.network["msisdn_hash"] == h, "state_code"].unique())
        results.append((f"{NEW_SIM_BOX} is flagged for the first time", h in flagged, f"{calls_made} calls in {', '.join(states)}"))
    if day >= g.HEAVY_USERS_BUSIER_FROM:
        busy = set(signals.index[signals["high_volume"]].get_level_values("msisdn_hash")) - flagged
        honest = {g.hash_msisdn(m) for m in d.truth["heavy_users"]}
        results.append(("volume alone would flag honest lines", busy == honest, f"{len(busy)} lines"))
    for name, ok, measured in results:
        print(f"{'PASS' if ok else 'FAIL'}  {name:<34} {measured}")
    calls = d.network[(d.network["event_type"] == "VOICE_CALL") & (d.network["call_direction"] == "MO")]
    print(f"Silver should find for {day}: {len(billable):,} billable, {len(lost):,} unbilled, ₦{leakage:,.2f} lost, "
          f"{int(calls['msisdn_hash'].isin(flagged).sum()):,} SIM box calls costing "
          f"₦{calls.loc[calls['msisdn_hash'].isin(flagged), 'duration_seconds'].sum() * 42 / 60:,.2f}")
    return all(ok for _, ok, _ in results)


# ── Loading ───────────────────────────────────────────────────────────────────
def load_top_up(day, subscribers):
    """The top-up arrives late on the first day and is reversed on the second."""
    number = next(s["MSISDN__c"] for s in subscribers if s["Name"] == TOPPED_UP_DORMANT)
    event_id = "RCH" + g.sha256("planted-top-up")[:12].upper()
    cell = next(t for t in g.tower_reference_rows() if t["state_code"] == "LA")
    conn = psycopg2.connect(host=os.getenv("NEON_HOST"), database=os.getenv("NEON_DATABASE"), user=os.getenv("NEON_USER"),
                            password=os.getenv("NEON_PASSWORD"), port=int(os.getenv("NEON_PORT", 5432)), sslmode="require")
    with conn, conn.cursor() as cur:
        if day == FIRST_DAY:
            cur.execute("""INSERT INTO ncon_rvms.recharge_events (event_id, op_type, msisdn_hash, event_type, voucher_pin_hash,
                redemption_cell_id, amount_ngn, bundle_type, event_date, event_ts, state_code)
                VALUES (%s, 'INSERT', %s, 'VOUCHER_REDEEMED', %s, %s, 200, NULL, %s, %s, %s) ON CONFLICT (event_id) DO NOTHING""",
                (event_id, g.hash_msisdn(number), g.sha256("planted-pin"), cell["cell_id"], TOP_UP_AT.date(), TOP_UP_AT,
                 cell["state_code"]))
        else:
            cur.execute("UPDATE ncon_rvms.recharge_events SET op_type = 'DELETE' WHERE event_id = %s", (event_id,))
        print(f"Top-up of {TOPPED_UP_DORMANT} on {TOP_UP_AT:%d %B}: {'added' if day == FIRST_DAY else 'reversed'}, {cur.rowcount} row")
    conn.close()


def load_crm_changes(subscribers):
    token, instance_url = g.get_salesforce_jwt_token()
    sf = Salesforce(instance_url=instance_url, session_id=token)

    def find(name):
        found = sf.query(f"SELECT Id FROM NC_Subscriber__c WHERE Name = '{name}'")["records"]
        return found[0]["Id"] if found else None

    sf.NC_Subscriber__c.update(find(PLAN_CHANGE[0]), {"Tariff_Plan_ID__c": PLAN_CHANGE[2]})
    sf.NC_Subscriber__c.update(find(LEAVING), {"Status__c": "TERMINATED"})
    if not find(NEW_CUSTOMER["Name"]):
        sf.NC_Subscriber__c.create(next(s for s in subscribers if s["Name"] == NEW_CUSTOMER["Name"]))
    print("CRM: plan changed, one customer left, one joined")


def missing_days():
    last = fetch("SELECT max(event_date) AS day FROM ncon_nos.network_events")[0]["day"]
    days = [last + timedelta(days=n) for n in range(1, (yesterday() - last).days + 1)]
    if len(days) > MAX_CATCH_UP:
        sys.exit(f"{len(days)} days are missing between {last} and {yesterday()}. Is KAELO_DAYS_BEHIND set correctly?")
    print(f"Sources end on {last}, yesterday is {yesterday()}: {len(days)} days to add")
    return days


def load(day, d):
    size = fetch("SELECT pg_database_size(current_database()) / 1048576 AS mb")[0]["mb"]
    if size >= NEON_STOP_MB:
        sys.exit(f"Neon holds {size}MB and the simulator stops at {NEON_STOP_MB}MB. Nothing loaded for {day}.")
    # Bills first. Neon takes the whole day or nothing, and missing_days() looks at Neon, so a
    # failure at any point leaves the day on the list and the next run repeats it.
    g.write_billing_files(d.bills)
    deliver(day)
    g.push_to_neon(d.network, d.recharges)
    if day in (FIRST_DAY, CHANGE_DAY):
        load_top_up(day, d.subscribers)
    if day == CHANGE_DAY:
        load_crm_changes(d.subscribers)


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description="Add one day of source data after the backfill")
    parser.add_argument("--date", type=date.fromisoformat,
                        help="one day. Default: every day missing up to yesterday")
    parser.add_argument("--load", action="store_true", help="load the day into the sources after checking it")
    args = parser.parse_args()
    if args.date and args.date <= g.END_DATE:
        parser.error(f"the backfill already covers days up to {g.END_DATE}")

    for day in [args.date] if args.date else missing_days():
        data = generate(day)
        if not check(day, data):
            sys.exit(f"Checks failed: nothing loaded for {day}")
        if args.load:
            load(day, data)
