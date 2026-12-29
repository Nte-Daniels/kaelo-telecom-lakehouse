"""
Shared by every export: lands files in the Bronze Volume so that a broken or
partial delivery can never pass as a good one.

- Data files go up first and the manifest last. The manifest lists each file's
  record count. Silver ignores a file until its manifest and count agree.
- File names carry the export time, so a correction never overwrites the original.
- An unchanged period is skipped, so running an export twice is safe. If a file was
  damaged after it was sent, --date with --resend sends that day again.
- Any failure ends the program with exit code 1, which is what a scheduler sees.
"""
import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone

from dotenv import load_dotenv

load_dotenv()  # here, so that all four exports see the same settings

CATALOG = os.getenv("KAELO_CATALOG", "kaelo_dev")
LANDING_ROOT = f"dbfs:/Volumes/{CATALOG}/bronze/raw_landing"
LAGOS = timezone(timedelta(hours=1))  # WAT has no daylight saving
LOOKBACK_DAYS = 3
# A change can be saved in the source while its day is being read, and clocks differ a little.
# Changes this close to a delivery are looked at again. If they were included, nothing is sent.
DELIVERY_OVERLAP = timedelta(minutes=10)


class ExportError(Exception):
    pass


@dataclass
class Extract:
    """The records of one source for one day, or one hour of it."""
    source: str           # name used in the manifest, e.g. nos or crm_dealers
    folder: str           # folder under raw_landing
    name: str             # file name without the export time or extension
    extension: str
    lines: list           # one record per line
    header: str = ""      # for CSV files; not counted as a record
    hour: int | None = None

    @property
    def checksum(self):
        """Changes if any record changes. Row order doesn't matter."""
        return hashlib.sha256("\n".join([self.header, *sorted(self.lines)]).encode()).hexdigest()


def databricks(*args):
    done = subprocess.run(["databricks", *args], capture_output=True, text=True, encoding="utf-8")
    if done.returncode != 0:
        raise ExportError(f"databricks {' '.join(args[:2])} failed: {done.stderr.strip()}")
    return done.stdout


def brms_drop_folder():
    """Where the billing system leaves its files. Each environment has its own unless BRMS_DROP_FOLDER names another."""
    return os.getenv("BRMS_DROP_FOLDER") or f"dbfs:/Volumes/{CATALOG}/bronze/brms_dropoff"


def days_behind():
    """0 for a live network. This project's data is from early 2026, so its clock runs a fixed number of days late."""
    value = os.getenv("KAELO_DAYS_BEHIND") or "0"
    if not value.isdigit():
        raise ExportError(f"KAELO_DAYS_BEHIND must be a whole number of days, not {value!r}")
    return int(value)


def yesterday(now=None):
    """The last complete day in Lagos. The run starts at 02:20, so today has barely begun."""
    return (now or datetime.now(timezone.utc)).astimezone(LAGOS).date() - timedelta(days=1 + days_behind())


def landed_checksums(source, day):
    """What was last delivered for a day: {extract name: checksum}."""
    folder = f"{LANDING_ROOT}/manifests/{source}"
    databricks("fs", "mkdir", folder)
    prefix = f"{source}_{day:%Y%m%d}__"
    checksums = {}
    for name in sorted(n for n in databricks("fs", "ls", folder).split() if n.startswith(prefix)):
        for line in databricks("fs", "cat", f"{folder}/{name}").splitlines():
            entry = json.loads(line)
            checksums[entry["extract_name"]] = entry["content_sha256"]
    return checksums


def days_changed_since_delivery(source, last_changes):
    """Days whose newest change is later than their last delivery, or that were never delivered.

    last_changes is {day: time of the newest change in the source}. Works for a
    change of any age, and a day that failed before stays on the list until it lands.
    """
    folder = f"{LANDING_ROOT}/manifests/{source}"
    databricks("fs", "mkdir", folder)
    delivered = {}
    for name in databricks("fs", "ls", folder).split():
        found = re.fullmatch(rf"{source}_(\d{{8}})__(\d{{8}}T\d{{6}}Z)\.json", name)
        if found:
            day = datetime.strptime(found[1], "%Y%m%d").date()
            sent = datetime.strptime(found[2], "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc)
            delivered[day] = max(sent, delivered.get(day, sent))
    return sorted(day for day, changed in last_changes.items()
                  if day not in delivered or changed > delivered[day] - DELIVERY_OVERLAP)


def manifest_entry(extract, day, file_name, exported_at):
    return {
        "record_type": "MANIFEST",
        "source": extract.source,
        "extract_name": extract.name,
        "file_name": file_name,  # None when there was nothing to send
        "period_date": str(day),
        "period_hour": extract.hour,
        "record_count": len(extract.lines),
        "content_sha256": extract.checksum,
        "exported_at": exported_at.isoformat(),
    }


def land(extracts, day, resend=False):
    """Upload what is new or changed for one source and day, or all of it. Returns the number of files sent."""
    source = extracts[0].source
    already = {} if resend else landed_checksums(source, day)
    changed = [e for e in extracts if already.get(e.name) != e.checksum]
    if not changed:
        print(f"{source} {day}: unchanged, nothing to send")
        return 0

    exported_at = datetime.now(timezone.utc).replace(microsecond=0)
    stamp = f"{exported_at:%Y%m%dT%H%M%SZ}"
    entries, uploads = [], []
    # The folder deletes itself even after an error: CRM files hold raw phone numbers.
    with tempfile.TemporaryDirectory() as tmp:
        for e in changed:
            file_name = f"{e.name}__{stamp}.{e.extension}" if e.lines else None
            entries.append(manifest_entry(e, day, file_name, exported_at))
            if file_name:
                path = os.path.join(tmp, file_name)
                with open(path, "w", encoding="utf-8", newline="\n") as f:
                    f.writelines(f"{line}\n" for line in ([e.header] if e.header else []) + e.lines)
                uploads.append((path, f"{LANDING_ROOT}/{e.folder}/{file_name}"))
        for folder in {e.folder for e in changed if e.lines}:
            databricks("fs", "mkdir", f"{LANDING_ROOT}/{folder}")  # the first delivery of a new feed has no folder yet
        with ThreadPoolExecutor(4) as pool:
            list(pool.map(lambda u: databricks("fs", "cp", *u), uploads))  # raises if any upload failed

        manifest = f"{source}_{day:%Y%m%d}__{stamp}.json"
        path = os.path.join(tmp, manifest)
        with open(path, "w", encoding="utf-8", newline="\n") as f:
            f.writelines(json.dumps(entry) + "\n" for entry in entries)
        databricks("fs", "cp", path, f"{LANDING_ROOT}/manifests/{source}/{manifest}")

    records = sum(len(e.lines) for e in changed)
    print(f"{source} {day}: sent {len(uploads)} files, {records:,} records")
    return len(uploads)


def run(extract_day, description, lookback=LOOKBACK_DAYS, changed_days=None):
    """Command line for an export. extract_day(day) returns a list of extract lists, one per source.

    changed_days() returns older days that need sending again. Only a scheduled run asks for them.
    """
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--date", type=date.fromisoformat,
                        help=f"one day only. Default: yesterday in Lagos, plus a recheck of the {lookback} days before")
    parser.add_argument("--backfill-start", type=date.fromisoformat)
    parser.add_argument("--backfill-end", type=date.fromisoformat)
    parser.add_argument("--resend", action="store_true",
                        help="with --date: send the day again even if nothing changed, to replace a held file")
    args = parser.parse_args()
    if args.resend and not args.date:
        parser.error("--resend needs --date")
    if bool(args.backfill_start) != bool(args.backfill_end):
        parser.error("--backfill-start and --backfill-end go together")

    if args.backfill_start:
        days = [args.backfill_start + timedelta(days=n)
                for n in range((args.backfill_end - args.backfill_start).days + 1)]
        rechecks = set()
    elif args.date:
        days, rechecks = [args.date], set()
    else:
        days = [yesterday() - timedelta(days=n) for n in range(lookback, -1, -1)]
        if days_behind():
            print(f"Working {days_behind()} days behind: yesterday is {days[-1]}")
        rechecks = set(days[:-1])

    failed = 0
    if changed_days and not (args.backfill_start or args.date):
        try:
            older = [day for day in changed_days() if day < days[0]]
            if older:
                print(f"Changed since they were last sent: {', '.join(map(str, older))}")
            days = older + days
        except Exception as error:  # the recent days still go out, but the run counts as failed
            failed += 1
            print(f"FAILED to look for older changes: {error}", file=sys.stderr)

    failed_days = 0
    for day in days:
        try:
            sources = extract_day(day)
            # A quiet hour is normal, a day with nothing is not: more likely the source is broken.
            empty = [s[0].source for s in sources if not any(e.lines for e in s)]
            for extracts in sources:
                if extracts[0].source not in empty:
                    land(extracts, day, args.resend)
            if empty:
                raise ExportError(f"no records at all from {', '.join(empty)}")
        except Exception as error:  # reported below and in the exit code; other days still get their chance
            if day in rechecks and isinstance(error, ExportError) and "no records at all" in str(error):
                print(f"WARNING {day}: {error} (still missing)")
                continue
            failed_days += 1
            print(f"FAILED {day}: {error}", file=sys.stderr)
    print(f"{len(days) - failed_days} of {len(days)} days OK")
    sys.exit(1 if failed or failed_days else 0)
