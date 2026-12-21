# src/ingestion/export_rvms.py
"""
Exports RVMS (recharge events) from Neon to daily files, uploaded to the
Bronze Volume landing zone. Matches the brief's stated RVMS pattern:
CDC-style export (changed records only) — for this backfill, exported
by day since no watermark/updated_at column exists yet. True CDC
tracking is a known gap, to be added when daily injection scripts are built.
"""
import os
import subprocess
import argparse
import json
from datetime import date, datetime, timedelta
from dotenv import load_dotenv
import psycopg2

load_dotenv()

VOLUME_RVMS_PATH = "dbfs:/Volumes/kaelo_dev/bronze/raw_landing/rvms"
LOCAL_TMP_DIR = "src/data_generation/output/rvms_tmp"


def get_neon_connection():
    return psycopg2.connect(
        host=os.getenv("NEON_HOST"),
        database=os.getenv("NEON_DATABASE"),
        user=os.getenv("NEON_USER"),
        password=os.getenv("NEON_PASSWORD"),
        port=int(os.getenv("NEON_PORT", 5432)),
        sslmode="require",
    )


def export_rvms_for_date(target_date: date) -> bool:
    day_start = datetime.combine(target_date, datetime.min.time())
    day_end = day_start + timedelta(days=1)

    conn = get_neon_connection()
    cur = conn.cursor()
    cur.execute(
        """
        SELECT event_id, op_type, msisdn_hash, event_type, voucher_pin_hash,
               redemption_cell_id, amount_ngn, bundle_type, event_date,
               event_ts, state_code
        FROM ncon_rvms.recharge_events
        WHERE event_ts >= %s AND event_ts < %s
        """,
        (day_start, day_end),
    )
    columns = [desc[0] for desc in cur.description]
    rows = cur.fetchall()
    cur.close()
    conn.close()

    if not rows:
        print(f"No RVMS events for {target_date} — skipping")
        return False

    records = [dict(zip(columns, row)) for row in rows]
    for r in records:
        r["event_date"] = str(r["event_date"])
        r["event_ts"] = r["event_ts"].isoformat()
        if r["amount_ngn"] is not None:
            r["amount_ngn"] = float(r["amount_ngn"])

    os.makedirs(LOCAL_TMP_DIR, exist_ok=True)
    filename = f"rvms_events_{target_date.strftime('%Y%m%d')}.json"
    local_path = os.path.join(LOCAL_TMP_DIR, filename)

    with open(local_path, "w") as f:
        for r in records:
            f.write(json.dumps(r, default=str) + "\n")

    remote_path = f"{VOLUME_RVMS_PATH}/{filename}"
    result = subprocess.run(
        ["databricks", "fs", "cp", local_path, remote_path],
        capture_output=True, text=True,
    )
    os.remove(local_path)

    if result.returncode != 0:
        print(f"FAILED to export {filename}: {result.stderr.strip()}")
        return False

    print(f"Exported {filename} ({len(records)} events)")
    return True


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", type=str, default=None,
                         help="Target date (YYYY-MM-DD). Defaults to today.")
    parser.add_argument("--backfill-start", type=str, default=None)
    parser.add_argument("--backfill-end", type=str, default=None)
    args = parser.parse_args()

    if args.backfill_start and args.backfill_end:
        start = datetime.strptime(args.backfill_start, "%Y-%m-%d").date()
        end = datetime.strptime(args.backfill_end, "%Y-%m-%d").date()
        current = start
        success_count = 0
        total_days = 0
        while current <= end:
            total_days += 1
            if export_rvms_for_date(current):
                success_count += 1
            current += timedelta(days=1)
        print(f"Backfill complete: {success_count}/{total_days} daily files exported")
    else:
        target_date = (
            datetime.strptime(args.date, "%Y-%m-%d").date()
            if args.date else date.today()
        )
        export_rvms_for_date(target_date)