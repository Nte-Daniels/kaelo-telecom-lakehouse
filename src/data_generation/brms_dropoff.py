"""
Plays the billing system: puts its daily files in the drop folder, where export_brms.py collects them.

  python src/data_generation/brms_dropoff.py     deliver every file in the local output folder

A file delivered again replaces the earlier one, as a corrected bill run would.
"""
import os
import sys

from generate_all import OUTPUT_DIR

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "ingestion"))
from landing import brms_drop_folder, databricks

BRMS_DIR = os.path.join(OUTPUT_DIR, "brms")


def deliver(day):
    name = f"brms_billing_{day:%Y%m%d}.txt"
    databricks("fs", "cp", os.path.join(BRMS_DIR, name), f"{brms_drop_folder()}/{name}", "--overwrite")
    print(f"BRMS delivered {name}")


if __name__ == "__main__":
    databricks("fs", "cp", BRMS_DIR, brms_drop_folder(), "--recursive", "--overwrite")
    print(f"BRMS delivered {len(os.listdir(BRMS_DIR))} files to {brms_drop_folder()}")
