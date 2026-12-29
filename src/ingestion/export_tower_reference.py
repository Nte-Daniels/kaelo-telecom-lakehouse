"""
Lands the monthly cell tower list: every cell with its state and LGA, in force from the first of the month.

  python src/ingestion/export_tower_reference.py                       this month's list and last month's, if not sent yet
  python src/ingestion/export_tower_reference.py --month 2026-01       one month
  python src/ingestion/export_tower_reference.py --month 2026-01 --resend   again, even if nothing changed

The rows come from generate_all.tower_reference_rows(), which also places the events, so the two can't disagree.
"""
import argparse
import csv
import io
import os
import sys
from datetime import datetime, timedelta

from landing import Extract, land, yesterday

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data_generation"))
from generate_all import tower_reference_rows  # noqa: E402


def extract_month(month):
    rows = tower_reference_rows(month)
    text = io.StringIO()
    writer = csv.DictWriter(text, fieldnames=rows[0].keys(), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    header, *lines = text.getvalue().splitlines()
    return [Extract("tower_reference", "reference/towers", f"tower_reference_{month:%Y%m%d}", "csv", lines, header=header)]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Land the monthly cell tower list")
    parser.add_argument("--month", type=lambda text: datetime.strptime(text, "%Y-%m").date(), help="for example 2026-02")
    parser.add_argument("--resend", action="store_true", help="with --month: send it again even if nothing changed")
    args = parser.parse_args()
    if args.resend and not args.month:
        parser.error("--resend needs --month")
    this_month = yesterday().replace(day=1)
    months = [args.month] if args.month else [(this_month - timedelta(days=1)).replace(day=1), this_month]
    for first_day in months:
        land(extract_month(first_day), first_day, args.resend)  # any error ends the program with exit code 1
