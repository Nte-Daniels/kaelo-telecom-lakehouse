"""
Adds credit notes, a correction and a tax line to the billing file of 12 February
(E5, D9), the way BRMS would deliver them.

  python src/data_generation/add_billing_corrections.py          show the lines, change nothing
  python src/data_generation/add_billing_corrections.py --load   add them to the local BRMS file
  python src/data_generation/add_billing_corrections.py --undo   take them out again

Loading twice changes nothing. Afterwards deliver the file and send it again:
  python src/data_generation/brms_dropoff.py
  python src/ingestion/export_brms.py --date 2026-02-12
"""
import argparse
import csv
import os
import sys

from generate_all import OUTPUT_DIR, sha256

BRMS_DIR = os.path.join(OUTPUT_DIR, "brms")
FILE, OLDER_FILE = (os.path.join(BRMS_DIR, f"brms_billing_{day}.txt") for day in ("20260212", "20260120"))
OLD_CALL, PART_CREDIT, CORRECTED, NEVER_BILLED = "CDR0001F61E69D9", "CDR003982E34677", "CDR002F8B4EB2FD", "CDR00D233511B9F"

# name, CDR, type, amount, what it tests
LINES = [
    ("full-credit", OLD_CALL, "CREDIT_NOTE", "-12.80", "refunds all of a call on 20 January"),
    ("part-credit", PART_CREDIT, "CREDIT_NOTE", "-100.00", "refunds part of a 269.70 naira call"),
    ("correction", CORRECTED, "ADJUSTED", "-5.00", "lowers a 37.50 naira charge"),
    ("credit-without-charge", NEVER_BILLED, "CREDIT_NOTE", "-6.20", "refunds a call that was never billed"),
    ("credit-without-cdr", "", "CREDIT_NOTE", "-50.00", "names no call"),
    ("tax", "", "TAX", "150.00", "names no call"),
]


def line_id(name):
    return "INV" + sha256(f"planted-{name}")[:12].upper()


def read(path):
    with open(path, encoding="utf-8", newline="") as f:
        text = f.read()
    rows = list(csv.DictReader(text.splitlines(), delimiter="|"))
    return text, rows


def build(rows, older_rows):
    bills = {r["cdr_id"]: r for r in older_rows + rows if r["rating_status"] in ("RATED", "ADJUSTED")
             and r["invoice_line_id"] not in {line_id(line[0]) for line in LINES}}
    for cdr, amount in ((OLD_CALL, "12.8"), (PART_CREDIT, "269.7"), (CORRECTED, "37.5")):
        if cdr not in bills or float(bills[cdr]["rated_amount_ngn"]) != float(amount):
            sys.exit(f"{cdr} is not billed at {amount}. Stopped.")
    if NEVER_BILLED in bills:
        sys.exit(f"{NEVER_BILLED} has a bill. Stopped.")
    # The call that was never billed, and the lines without a call, belong to the customer of the first one.
    customer = bills[OLD_CALL]
    new = []
    for name, cdr, kind, amount, _ in LINES:
        bill = bills.get(cdr, {**customer, "service_type": "VOICE_CALL" if cdr else ""})
        new.append({**bill, "invoice_line_id": line_id(name), "cdr_id": cdr, "rated_amount_ngn": amount,
                    "billing_date": "2026-02-12", "rating_status": kind})
    return new


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description="Add credit notes, a correction and a tax line to one billing file")
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--load", action="store_true")
    action.add_argument("--undo", action="store_true")
    args = parser.parse_args()

    text, rows = read(FILE)
    planned = build(rows, read(OLDER_FILE)[1])
    for (_, cdr, kind, amount, meaning), row in zip(LINES, planned):
        print(f"{row['invoice_line_id']}  {kind:<11} {amount:>8}  {cdr or 'no cdr_id':<16} {meaning}")
    if not (args.load or args.undo):
        sys.exit("Nothing changed. Use --load to add them.")

    newline = "\r\n" if "\r\n" in text else "\n"
    planted = {row["invoice_line_id"] for row in planned}
    kept = [line for line in text.splitlines() if line.split("|", 1)[0] not in planted]
    added = [] if args.undo else ["|".join(row[c] for c in rows[0]) for row in planned]
    with open(FILE, "w", encoding="utf-8", newline="") as f:
        f.write(newline.join(kept + added) + newline)
    print(f"{os.path.basename(FILE)}: {len(rows):,} lines before, {len(kept) + len(added) - 1:,} now")
