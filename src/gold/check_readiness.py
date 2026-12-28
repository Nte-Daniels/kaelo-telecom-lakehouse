"""
Are yesterday's figures ready, and is any file waiting for a person?

  python src/gold/check_readiness.py               everything
  python src/gold/check_readiness.py --yesterday   only: is yesterday finished? (nightly.yml asks this before it runs again)

Runs by itself at 05:00 Lagos time, an hour before the figures are due. It doesn't
depend on the nightly run, so it also notices a night when nothing started at all.
Read-only. Exits 1 if anything is late, missing or held, which sends the alert.
"""
import inspect
import os
import sys
from datetime import datetime, timedelta, timezone

# Databricks jobs don't define __file__, so ask the running code where it is.
HERE = os.path.dirname(os.path.abspath(inspect.currentframe().f_code.co_filename))
sys.path.insert(0, os.path.join(HERE, "..", "silver"))
from check_silver import CATALOG, S, run_checks, setting  # noqa: E402

G = f"{CATALOG}.gold"
LAGOS = timezone(timedelta(hours=1))
DAYS_BEHIND = int(setting("--days-behind", "KAELO_DAYS_BEHIND", "0"))  # the same setting as in src/ingestion/landing.py
YESTERDAY = datetime.now(LAGOS).date() - timedelta(days=1 + DAYS_BEHIND)

CHECKS = [
    (f"yesterday ({YESTERDAY}) is in Gold, for all three questions",
     f"SELECT count(*) FROM {G}.leakage_daily WHERE loss_date = DATE'{YESTERDAY}'", ["3"]),
    (f"all three CRM snapshots of {YESTERDAY} are in use",
     f"""SELECT count(DISTINCT source) FROM {S}.landing_audit WHERE source LIKE 'crm%' AND status = 'ACCEPTED'
         AND period_date = DATE'{YESTERDAY}'""", ["3"]),
    ("days without all 24 network hours, the recharge file and the billing file",
     f"""SELECT count(*), array_join(sort_array(collect_list(string(day))), ', ')
         FROM (SELECT explode(sequence(min(period_date), greatest(max(period_date), DATE'{YESTERDAY}'))) AS day
             FROM {S}.landing_audit WHERE source = 'nos')
         LEFT JOIN (SELECT period_date, count_if(source = 'nos') AS n, count_if(source = 'rvms') AS r, count_if(source = 'brms') AS b
             FROM {S}.landing_audit WHERE status = 'ACCEPTED' GROUP BY 1) ON day = period_date
         WHERE NOT coalesce(n = 24 AND r = 1 AND b = 1, false)""", ["0", ""]),
    # A held file stays in the audit for good. Once a newer delivery of the same period is in use, nobody needs to act on it.
    ("held files with no good delivery after them",
     f"""WITH files AS (SELECT *, coalesce(exported_at, to_timestamp(regexp_extract(file_name, '__([0-9]{{8}}T[0-9]{{6}})Z', 1),
             "yyyyMMdd'T'HHmmss")) AS sent_at FROM {S}.landing_audit)
         SELECT count(*), array_join(sort_array(collect_list(concat(h.file_name, ' (', h.hold_reason, ')'))), ', ')
         FROM files h LEFT ANTI JOIN files a ON a.status = 'ACCEPTED' AND a.source = h.source AND a.period_date = h.period_date
             AND (a.period_hour <=> h.period_hour OR h.period_hour IS NULL) AND a.sent_at > h.sent_at
         WHERE h.status = 'HELD'""", ["0", ""]),
]

# Leaves out older problems, which running the night again wouldn't solve.
FINISHED = [
    (f"yesterday ({YESTERDAY}) is in Gold and complete, for all three questions",
     f"SELECT count_if(is_complete) FROM {G}.leakage_daily WHERE loss_date = DATE'{YESTERDAY}'", ["3"]),
    CHECKS[1],
]

if __name__ == "__main__":
    run_checks(FINISHED if "--yesterday" in sys.argv else CHECKS)
