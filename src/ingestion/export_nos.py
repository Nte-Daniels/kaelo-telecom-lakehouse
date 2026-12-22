# src/ingestion/export_nos.py
"""
Exports NOS (network events) from Neon to hourly files, uploaded to the
Bronze Volume landing zone. Matches the brief's stated NOS pattern:
hourly incremental files.
"""
import os
import subprocess
import argparse
import json
from datetime import date, datetime, timedelta
from dotenv import load_dotenv
import psycopg2

load_dotenv()

VOLUME_NOS_PATH = "dbfs:/Volumes/kaelo_dev/bronze/raw_landing/nos"
LOCAL_TMP_DIR = "src/data_generation/output/nos_tmp"


def get_neon_connection():
    return psycopg2.connect(
        host=os.getenv("NEON_HOST"),
        database=os.getenv("NEON_DATABASE"),
        user=os.getenv("NEON_USER"),
        password=os.getenv("NEON_PASSWORD"),
        port=int(os.getenv("NEON_PORT", 5432)),
        sslmode="require",
    )


def export_nos_hour(target_date: date, hour: int) -> bool:
    hour_start = datetime.combine(target_date, datetime.min.time()) + timedelta(hours=hour)
    hour_end = hour_start + timedelta(hours=1)

    conn = get_neon_connection()
    cur = conn.cursor()
    cur.execute(
        """
        SELECT session_id, cdr_id, msisdn_hash, event_type, call_direction, origin_cell_id,
               destination_msisdn_hash, event_date, event_start_ts,
               duration_seconds, data_volume_kb, state_code, is_sim_box,
               firmware_version
        FROM ncon_nos.network_events
        WHERE event_start_ts >= %s AND event_start_ts < %s
        """,
        (hour_start, hour_end),
    )
    columns = [desc[0] for desc in cur.description]
    rows = cur.fetchall()
    cur.close()
    conn.close()

    if not rows:
        print(f"No NOS events for {target_date} hour {hour:02d} — skipping")
        return False

    records = [dict(zip(columns, row)) for row in rows]
    for r in records:
        r["event_date"] = str(r["event_date"])
        r["event_start_ts"] = r["event_start_ts"].isoformat()

    os.makedirs(LOCAL_TMP_DIR, exist_ok=True)
    filename = f"nos_events_{target_date.strftime('%Y%m%d')}_{hour:02d}.json"
    local_path = os.path.join(LOCAL_TMP_DIR, filename)

    with open(local_path, "w") as f:
        for r in records:
            f.write(json.dumps(r, default=str) + "\n")

    remote_path = f"{VOLUME_NOS_PATH}/{filename}"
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


def export_nos_for_date(target_date: date) -> int:
    success_count = 0
    for hour in range(24):
        if export_nos_hour(target_date, hour):
            success_count += 1
    return success_count


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", type=str, default=None,
                         help="Target date (YYYY-MM-DD). Defaults to today.")
    parser.add_argument("--backfill-start", type=str, default=None,
                         help="Start date for backfill (YYYY-MM-DD)")
    parser.add_argument("--backfill-end", type=str, default=None,
                         help="End date for backfill (YYYY-MM-DD)")
    args = parser.parse_args()

    if args.backfill_start and args.backfill_end:
        start = datetime.strptime(args.backfill_start, "%Y-%m-%d").date()
        end = datetime.strptime(args.backfill_end, "%Y-%m-%d").date()
        current = start
        total_hours_exported = 0
        while current <= end:
            print(f"--- Exporting {current} ---")
            total_hours_exported += export_nos_for_date(current)
            current += timedelta(days=1)
        print(f"Backfill complete: {total_hours_exported} hourly files exported")
    else:
        target_date = (
            datetime.strptime(args.date, "%Y-%m-%d").date()
            if args.date else date.today()
        )
        export_nos_for_date(target_date)