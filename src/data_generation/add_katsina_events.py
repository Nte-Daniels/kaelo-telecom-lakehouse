"""
Adds three events on 14 February at a Katsina cell, which only the tower list of 1 February knows (E11).
Two are billable and one of those never reaches billing, so Katsina gets its first unbilled usage.

  python src/data_generation/add_katsina_events.py          show the events, load nothing
  python src/data_generation/add_katsina_events.py --load   add them to Neon and to the local BRMS file
  python src/data_generation/add_katsina_events.py --undo   take them out again

Loading twice changes nothing. Afterwards deliver the bills and send 14 February again, as in add_old_session_ids.py.
"""
import argparse
import sys
from datetime import datetime, time

import generate_all as g
from add_old_session_ids import DAY, NOS_COLUMNS, change_bills, change_nos, ordinary_customers

EVENTS = [  # time, type, direction, seconds, KB, billed
    (time(9, 15), "VOICE_CALL", "MO", 120, None, True),
    (time(12, 40), "VOICE_CALL", "MT", 75, None, False),       # incoming, so never billed
    (time(17, 5), "DATA_SESSION", "MO", 480, 30720.0, False),  # leaked
]


def build():
    customers = ordinary_customers(g.build_crm(), "KD", len(EVENTS))  # visitors from Kaduna, next door
    cell = next(t["cell_id"] for t in g.tower_reference_rows(DAY) if t["state_code"] == "KT")
    rates = {(r["tariff_plan_id"], r["service_type"]): r for r in g.tariff_reference_rows()}
    events, bills = [], []
    for customer, (at, kind, direction, seconds, kb, billed) in zip(customers, EVENTS):
        code = g.sha256(f"katsina-{DAY}-{at}")[:12].upper()
        msisdn, plan = g.hash_msisdn(customer["MSISDN__c"]), customer["Tariff_Plan_ID__c"]
        price = g.rated_amount(rates[plan, kind], seconds, kb or 0)
        events.append(dict(zip(NOS_COLUMNS, (
            f"SES{code}", f"CDR{code}", msisdn, kind, direction, cell,
            None if kind == "DATA_SESSION" else g.sha256(f"planted-katsina-{at}"),
            DAY, datetime.combine(DAY, at), seconds, kb, "KT", False, "v23.1"))))
        if billed:
            bills.append([f"INV{code}", f"CDR{code}", msisdn, kind, str(price), str(DAY), plan, "RATED"])
        meaning = f"₦{price:.2f} billed" if billed else "incoming" if direction == "MT" else f"₦{price:.2f} NOT BILLED"
        print(f"SES{code}  {cell}  {at:%H:%M}  {kind:<12} {direction}  {customer['Name']}  {plan}  {meaning}")
    return events, bills


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description="Add three events in Katsina")
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--load", action="store_true")
    action.add_argument("--undo", action="store_true")
    args = parser.parse_args()
    planned = build()
    if not (args.load or args.undo):
        sys.exit("Nothing loaded. Use --load to add them.")
    change_nos(planned[0], args.undo)
    change_bills(planned[1], args.undo)
