"""
Collects the daily BRMS billing files (pipe-delimited) from the drop folder and lands them.

  python src/ingestion/export_brms.py                     yesterday, plus files that arrived late in the 3 days before
  python src/ingestion/export_brms.py --date 2026-02-10   one day
"""
from landing import Extract, brms_drop_folder, databricks, run


def extract_day(day):
    name = f"brms_billing_{day:%Y%m%d}"
    header, lines = "", []
    # A missing file is reported by run() as a day with no records. A folder that can't be read is an error.
    if f"{name}.txt" in databricks("fs", "ls", brms_drop_folder()).split():
        header, *lines = databricks("fs", "cat", f"{brms_drop_folder()}/{name}.txt").splitlines() or [""]
    return [[Extract("brms", "brms", name, "txt", lines, header=header)]]


if __name__ == "__main__":
    run(extract_day, "Land BRMS billing files")
