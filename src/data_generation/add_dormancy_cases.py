"""
Adds two events that make a dormant SIM look alive (E8): an incoming call to one
SIM, and a top-up of another. Neither SIM was ever used by a customer, so both
must stay dormant in Silver.

  python src/data_generation/add_dormancy_cases.py          show the events, load nothing
  python src/data_generation/add_dormancy_cases.py --load   add them to Neon
  python src/data_generation/add_dormancy_cases.py --undo   remove the call and reverse the top-up

Loading twice changes nothing. Afterwards send the two days again:
  python src/ingestion/export_nos.py --date 2026-01-20
  python src/ingestion/export_rvms.py --date 2026-01-21
"""
import argparse
import os
import sys
from datetime import datetime, timedelta

import psycopg2

import generate_all as g

CALLED, CALLED_AT = "SUB000006", datetime(2026, 1, 20, 15, 12, 0)
TOPPED_UP, TOPPED_UP_AT = "SUB000177", datetime(2026, 1, 21, 11, 30, 0)
SESSION_ID = "SES" + g.sha256("planted-incoming-call")[:12].upper()
EVENT_ID = "RCH" + g.sha256("planted-dormant-top-up")[:12].upper()


def build():
    crm = g.build_crm()
    subscribers = {s["Name"]: s for s in crm["subscribers"]}
    activations = {a["Subscriber_ID__c"]: a for a in crm["activations"]}
    towers = g.tower_reference_rows()
    sims = {}
    for name, at in ((CALLED, CALLED_AT), (TOPPED_UP, TOPPED_UP_AT)):
        subscriber, activation = subscribers[name], activations[name]
        activated = datetime.fromisoformat(activation["Activation_Timestamp__c"][:10])
        if subscriber["MSISDN__c"] not in crm["ground_truth"]["dormant"]:
            sys.exit(f"{name} is not a dormant SIM")
        if not activated <= at < activated + timedelta(days=g.DORMANCY_DAYS + 1):
            sys.exit(f"{at} is outside the first {g.DORMANCY_DAYS} days of {name}")
        cell = next(t for t in towers if t["state_code"] == subscriber["Home_State_Code__c"])
        sims[name] = (g.hash_msisdn(subscriber["MSISDN__c"]), cell["cell_id"], cell["state_code"])
        print(f"{name}: dealer {activation['Dealer_ID__c']}, activated {activated:%d %B}, cell in {cell['state_code']}")
    print(f"  {CALLED} receives a 45-second call on {CALLED_AT:%d %B at %H:%M} ({SESSION_ID})")
    print(f"  {TOPPED_UP} gets a 200 naira top-up on {TOPPED_UP_AT:%d %B at %H:%M} ({EVENT_ID})")
    return sims


def change(sims, undo):
    conn = psycopg2.connect(host=os.getenv("NEON_HOST"), database=os.getenv("NEON_DATABASE"), user=os.getenv("NEON_USER"),
                            password=os.getenv("NEON_PASSWORD"), port=int(os.getenv("NEON_PORT", 5432)), sslmode="require")
    with conn, conn.cursor() as cur:
        if undo:
            cur.execute("DELETE FROM ncon_nos.network_events WHERE session_id = %s", (SESSION_ID,))
            calls = cur.rowcount
            # Reversed, not deleted: the export doesn't notice a deleted row.
            cur.execute("UPDATE ncon_rvms.recharge_events SET op_type = 'DELETE' WHERE event_id = %s", (EVENT_ID,))
        else:
            number, cell, state = sims[CALLED]
            cur.execute("""INSERT INTO ncon_nos.network_events (session_id, cdr_id, msisdn_hash, event_type, call_direction,
                origin_cell_id, destination_msisdn_hash, event_date, event_start_ts, duration_seconds, data_volume_kb,
                state_code, is_sim_box, firmware_version)
                VALUES (%s, %s, %s, 'VOICE_CALL', 'MT', %s, %s, %s, %s, 45, NULL, %s, false, 'v24.2')
                ON CONFLICT (session_id) DO NOTHING""",
                (SESSION_ID, f"CDR{SESSION_ID[3:]}", number, cell, g.sha256("planted-caller"), CALLED_AT.date(), CALLED_AT, state))
            calls = cur.rowcount
            number, cell, state = sims[TOPPED_UP]
            cur.execute("""INSERT INTO ncon_rvms.recharge_events (event_id, op_type, msisdn_hash, event_type, voucher_pin_hash,
                redemption_cell_id, amount_ngn, bundle_type, event_date, event_ts, state_code)
                VALUES (%s, 'INSERT', %s, 'VOUCHER_REDEEMED', %s, %s, 200, NULL, %s, %s, %s)
                ON CONFLICT (event_id) DO UPDATE SET op_type = 'INSERT' WHERE recharge_events.op_type = 'DELETE'""",
                (EVENT_ID, number, g.sha256("planted-dormant-pin"), cell, TOPPED_UP_AT.date(), TOPPED_UP_AT, state))
        print(f"{'Undone' if undo else 'Loaded'}: {calls} call, {cur.rowcount} top-up")
    conn.close()


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description="Add an incoming call and a top-up to two dormant SIMs")
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--load", action="store_true")
    action.add_argument("--undo", action="store_true")
    args = parser.parse_args()
    planned = build()
    if args.load or args.undo:
        change(planned, args.undo)
    else:
        print("Nothing loaded. Use --load to add them.")
