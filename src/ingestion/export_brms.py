# src/ingestion/export_brms.py
"""
Exports BRMS billing files to the Bronze Volume landing zone.
Parameterized by date so this can run as a scheduled daily job.
Uses the Databricks CLI (already authenticated via ~/.databrickscfg)
to copy files into a Unity Catalog Volume.
"""
import os
import subprocess
import argparse
from datetime import date, datetime

LOCAL_BRMS_DIR = "src/data_generation/output/brms"
VOLUME_BRMS_PATH = "dbfs:/Volumes/kaelo_dev/bronze/raw_landing/brms"


def export_brms_for_date(target_date: date) -> bool:
    filename = f"brms_billing_{target_date.strftime('%Y%m%d')}.txt"
    local_path = os.path.join(LOCAL_BRMS_DIR, filename)

    if not os.path.exists(local_path):
        print(f"No BRMS file found for {target_date}: {local_path}")
        return False

    remote_path = f"{VOLUME_BRMS_PATH}/{filename}"

    result = subprocess.run(
        ["databricks", "fs", "cp", local_path, remote_path],
        capture_output=True,
        text=True,
    )

    if result.returncode != 0:
        print(f"FAILED to export {filename}: {result.stderr.strip()}")
        return False

    print(f"Exported {filename} to {VOLUME_BRMS_PATH}")
    return True


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--date", type=str, default=None,
        help="Target date (YYYY-MM-DD). Defaults to today."
    )
    parser.add_argument(
        "--backfill", action="store_true",
        help="Export ALL files currently in the local BRMS output directory, ignoring --date."
    )
    args = parser.parse_args()

    if args.backfill:
        files = sorted(os.listdir(LOCAL_BRMS_DIR))
        success_count = 0
        for f in files:
            if f.startswith("brms_billing_") and f.endswith(".txt"):
                file_date = datetime.strptime(
                    f.replace("brms_billing_", "").replace(".txt", ""), "%Y%m%d"
                ).date()
                if export_brms_for_date(file_date):
                    success_count += 1
        print(f"Backfill complete: {success_count}/{len(files)} files exported")
    else:
        target_date = (
            datetime.strptime(args.date, "%Y-%m-%d").date()
            if args.date else date.today()
        )
        export_brms_for_date(target_date)