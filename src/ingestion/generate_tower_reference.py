"""
Writes the static cell tower reference CSV: maps each cell_id
(CELL1000-CELL9999) to a fixed LGA/State, matching the brief's requirement
to resolve origin_cell_id/redemption_cell_id to a geographic location via a
reference table join.

The rows come from generate_all.tower_reference_rows(), which the generator
also uses to place events, so the two can never disagree.
"""
import csv
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "data_generation"))
from generate_all import OUTPUT_DIR, tower_reference_rows


def generate_tower_reference():
    rows = tower_reference_rows()
    filepath = os.path.join(OUTPUT_DIR, "tower_reference.csv")
    with open(filepath, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)

    print(f"Generated {len(rows)} tower reference records -> {filepath}")
    return filepath


if __name__ == "__main__":
    generate_tower_reference()
