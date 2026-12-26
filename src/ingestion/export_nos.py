"""
Exports NOS network events from Neon to hourly files, as the brief describes.

  python src/ingestion/export_nos.py                     yesterday, plus late data from the 3 days before
  python src/ingestion/export_nos.py --date 2026-02-10   one day
"""
import json

from landing import Extract, run
from neon import fetch_day

SQL = """
    SELECT session_id, cdr_id, msisdn_hash, event_type, call_direction, origin_cell_id,
           destination_msisdn_hash, event_date, event_start_ts,
           duration_seconds, data_volume_kb, state_code, is_sim_box,
           firmware_version
    FROM ncon_nos.network_events
    WHERE event_start_ts >= %s AND event_start_ts < %s
    ORDER BY event_start_ts, session_id
"""


def extract_day(day):
    hours = [[] for _ in range(24)]
    for row in fetch_day(SQL, day):
        hour = row["event_start_ts"].hour
        row["event_date"] = str(row["event_date"])
        row["event_start_ts"] = row["event_start_ts"].isoformat()
        hours[hour].append(json.dumps(row, default=str))
    # All 24 hours are listed, so a quiet hour can be told apart from a missing one
    return [[Extract("nos", "nos", f"nos_events_{day:%Y%m%d}_{hour:02d}", "json", lines, hour=hour)
             for hour, lines in enumerate(hours)]]


if __name__ == "__main__":
    run(extract_day, "Export NOS network events")
