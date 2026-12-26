"""
Lands the daily BRMS billing files (pipe-delimited).

  python src/ingestion/export_brms.py                     yesterday, plus files that arrived late in the 3 days before
  python src/ingestion/export_brms.py --date 2026-02-10   one day
"""
import os

from landing import Extract, run

LOCAL_BRMS_DIR = "src/data_generation/output/brms"


def extract_day(day):
    name = f"brms_billing_{day:%Y%m%d}"
    path = os.path.join(LOCAL_BRMS_DIR, f"{name}.txt")
    header, lines = "", []
    if os.path.exists(path):  # a missing file is reported by run() as a day with no records
        with open(path, encoding="utf-8") as f:
            header, *lines = f.read().splitlines()
    return [[Extract("brms", "brms", name, "txt", lines, header=header)]]


if __name__ == "__main__":
    run(extract_day, "Land BRMS billing files")
