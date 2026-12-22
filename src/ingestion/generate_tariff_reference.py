"""
Writes the tariff reference CSV: the naira rate for each tariff plan and
service, used to price unbilled usage (Q1).

The rows come from generate_all.tariff_reference_rows(), which BRMS billing
amounts also use, so a rate change can never leave the two out of step.
Lands in the Volume's reference/ folder, like tower_reference.csv.
"""
import csv
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "data_generation"))
from generate_all import OUTPUT_DIR, tariff_reference_rows


def generate_tariff_reference():
    rows = tariff_reference_rows()
    filepath = os.path.join(OUTPUT_DIR, "tariff_reference.csv")
    with open(filepath, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)

    print(f"Generated {len(rows)} tariff rates -> {filepath}")
    return filepath


if __name__ == "__main__":
    generate_tariff_reference()
