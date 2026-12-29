"""
Adds ten events from a cell that missed the 2024 firmware upgrade, so they carry old session IDs (E3).
Eight are billable, and two of those never reach billing. Silver must keep all ten and find exactly those two.

The brief says the format changed but not what it was. NCON-<date>-<number> is our assumption.

  python src/data_generation/add_old_session_ids.py          show the events, load nothing
  python src/data_generation/add_old_session_ids.py --load   add them to Neon and to the local BRMS file
  python src/data_generation/add_old_session_ids.py --undo   take them out again

Loading twice changes nothing. Afterwards deliver the bills and send the day again:
  python src/data_generation/brms_dropoff.py
  python src/ingestion/export_nos.py --date 2026-02-14
  python src/ingestion/export_brms.py --date 2026-02-14
"""
import argparse
import os
import sys
from datetime import date, datetime, time

import psycopg2
from psycopg2.extras import execute_values

import generate_all as g

DAY = date(2026, 2, 14)
STATE, FIRMWARE = "KN", "v22.6"   # v23.1 and later write the new IDs
BILLS = os.path.join(g.OUTPUT_DIR, "brms", f"brms_billing_{DAY:%Y%m%d}.txt")

# number, time, type, direction, seconds, KB, billed
EVENTS = [
    (411, time(8, 14), "VOICE_CALL", "MO", 95, None, True),
    (412, time(8, 52), "SMS", "MO", 0, None, True),
    (413, time(9, 30), "VOICE_CALL", "MT", 140, None, False),     # incoming, so never billed
    (414, time(10, 5), "DATA_SESSION", "MO", 600, 20480.0, True),
    (415, time(11, 41), "VOICE_CALL", "MO", 300, None, False),    # leaked
    (416, time(13, 20), "SMS", "MT", 0, None, False),             # incoming
    (417, time(15, 2), "VOICE_CALL", "MO", 60, None, True),
    (418, time(16, 45), "DATA_SESSION", "MO", 900, 40960.0, False),  # leaked
    (419, time(18, 10), "SMS", "MO", 0, None, True),
    (420, time(20, 33), "VOICE_CALL", "MO", 210, None, True),
]
NOS_COLUMNS = ["session_id", "cdr_id", "msisdn_hash", "event_type", "call_direction", "origin_cell_id", "destination_msisdn_hash",
               "event_date", "event_start_ts", "duration_seconds", "data_volume_kb", "state_code", "is_sim_box", "firmware_version"]


def old_id(prefix, number):
    return f"{prefix}-{DAY:%Y%m%d}-{number:06d}"


def ordinary_customers(crm, state, count):
    """Long-standing customers of a state who play no part in any planted fraud."""
    truth = crm["ground_truth"]
    not_ordinary = set(truth["dormant"]) | set(truth["sim_boxes"]) | set(truth["heavy_users"])
    return [s for s in g.current_subscribers(crm["subscribers"])
            if s["Status__c"] == "ACTIVE" and s["Home_State_Code__c"] == state
            and s["Activation_Date__c"] < str(g.START_DATE) and s["MSISDN__c"] not in not_ordinary
            and s["Name"] != "SUB000043"][:count]   # SUB000043 becomes a SIM box in February


def build():
    customers = ordinary_customers(g.build_crm(), STATE, 5)
    cell = next(t["cell_id"] for t in g.tower_reference_rows() if t["state_code"] == STATE)
    rates = {(r["tariff_plan_id"], r["service_type"]): r for r in g.tariff_reference_rows()}
    events, bills, leaked = [], [], 0
    for i, (number, at, kind, direction, seconds, kb, billed) in enumerate(EVENTS):
        customer = customers[i % len(customers)]
        msisdn, plan = g.hash_msisdn(customer["MSISDN__c"]), customer["Tariff_Plan_ID__c"]
        price = g.rated_amount(rates[plan, kind], seconds, kb or 0)
        events.append(dict(zip(NOS_COLUMNS, (
            old_id("NCON", number), old_id("CDR", number), msisdn, kind, direction, cell,
            None if kind == "DATA_SESSION" else g.sha256(f"planted-old-id-{number}"),
            DAY, datetime.combine(DAY, at), seconds, kb, STATE, False, FIRMWARE))))
        if billed:
            bills.append([old_id("INV", number), old_id("CDR", number), msisdn, kind, str(price), str(DAY), plan, "RATED"])
        elif direction == "MO":
            leaked += price
        meaning = "billed" if billed else "incoming, never billed" if direction == "MT" else "NOT BILLED"
        print(f"{old_id('NCON', number)}  {at:%H:%M}  {kind:<12} {direction}  {customer['Name']}  {plan}  "
              f"{f'₦{price:.2f}' if direction == 'MO' else '-':>7}  {meaning}")
    print(f"Silver should find 10 more events: 8 billable, 2 of them unbilled, worth ₦{leaked:.2f}")
    return events, bills


def change_nos(events, undo):
    conn = psycopg2.connect(host=os.getenv("NEON_HOST"), database=os.getenv("NEON_DATABASE"), user=os.getenv("NEON_USER"),
                            password=os.getenv("NEON_PASSWORD"), port=int(os.getenv("NEON_PORT", 5432)), sslmode="require")
    with conn, conn.cursor() as cur:
        if undo:
            cur.execute("DELETE FROM ncon_nos.network_events WHERE session_id = ANY(%s)", ([e["session_id"] for e in events],))
        else:
            execute_values(cur, f"INSERT INTO ncon_nos.network_events ({', '.join(NOS_COLUMNS)}) VALUES %s "
                                "ON CONFLICT (session_id) DO NOTHING", [[e[c] for c in NOS_COLUMNS] for e in events])
        print(f"NOS: {cur.rowcount} events {'removed' if undo else 'added'}")
    conn.close()


def change_bills(bills, undo):
    with open(BILLS, encoding="utf-8", newline="") as f:
        text = f.read()
    newline = "\r\n" if "\r\n" in text else "\n"
    planted = {b[0] for b in bills}
    kept = [line for line in text.splitlines() if line.split("|", 1)[0] not in planted]
    added = [] if undo else ["|".join(b) for b in bills]
    with open(BILLS, "w", encoding="utf-8", newline="") as f:
        f.write(newline.join(kept + added) + newline)
    print(f"{os.path.basename(BILLS)}: {len(text.splitlines()) - 1:,} lines before, {len(kept) + len(added) - 1:,} now")


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description="Add ten events with session IDs from before the 2024 upgrade")
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--load", action="store_true")
    action.add_argument("--undo", action="store_true")
    args = parser.parse_args()
    planned = build()
    if not (args.load or args.undo):
        sys.exit("Nothing loaded. Use --load to add them.")
    change_nos(planned[0], args.undo)
    change_bills(planned[1], args.undo)
