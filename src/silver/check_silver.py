"""
Checks the Silver tables in Databricks against docs/SILVER_DESIGN.md.

  python src/silver/check_silver.py

Read-only. Needs the Databricks CLI to be logged in. Prints PASS or FAIL with
the measured value and exits 1 on any failure.
"""
import json
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor

B, S = "kaelo_dev.bronze", "kaelo_dev.silver"

# name, SQL returning one row, expected row (values compared as text)
CHECKS = [
    ("subscribers: 1,000 rows, one per ID and per number",
     f"SELECT count(*), count(DISTINCT subscriber_id), count(DISTINCT msisdn_hash) FROM {S}.subscribers",
     ["1000", "1000", "1000"]),
    ("subscribers: 20 duplicated numbers resolved, all 1,020 records accounted for",
     f"SELECT count_if(crm_record_count > 1), sum(crm_record_count) FROM {S}.subscribers", ["20", "1020"]),
    ("subscribers: the kept record is never older than one it replaced",
     f"""SELECT count(*) FROM {S}.subscribers s JOIN {B}.crm_subscribers_raw r
         ON s.msisdn_hash = sha2(r.MSISDN__c, 256) WHERE r.Activation_Date__c > string(s.activation_date)""", ["0"]),
    ("subscribers: no raw phone number in any column",
     f"SELECT count(*) FROM {S}.subscribers s WHERE to_json(struct(s.*)) RLIKE '\"0[789][01][0-9]{{8}}\"'", ["0"]),
    ("subscribers: every network and recharge number matches exactly one subscriber",
     f"""SELECT count(*), count(s.subscriber_id) FROM
         (SELECT msisdn_hash FROM {B}.network_events_raw UNION ALL SELECT msisdn_hash FROM {B}.recharge_events_raw) e
         LEFT JOIN {S}.subscribers s USING (msisdn_hash)""", ["697000", "697000"]),
    ("sim_activations: 500 rows, one per ID, typed",
     f"SELECT count(*), count(DISTINCT activation_id), count(activated_at), count(commission_ngn) FROM {S}.sim_activations",
     ["500", "500", "500", "500"]),
    ("sim_activations: dates and commission unchanged from Bronze",
     f"""SELECT count(*) FROM {S}.sim_activations a JOIN {B}.crm_activations_raw r ON a.activation_id = r.Name
         WHERE string(a.activation_date) = substr(r.Activation_Timestamp__c, 1, 10)
         AND a.commission_ngn = double(r.Activation_Commission_NGN__c)""", ["500"]),
    ("cell_towers: 9,000 rows, one per cell",
     f"SELECT count(*), count(DISTINCT cell_id) FROM {S}.cell_towers", ["9000", "9000"]),
    ("tariff_rates: one rate for each of 15 plan and service pairs",
     f"SELECT count(*), count(DISTINCT tariff_plan_id, service_type), count(rate_ngn) FROM {S}.tariff_rates",
     ["15", "15", "15"]),
    ("tariff_rates: every subscriber plan has all three services",
     f"""SELECT count(*) FROM (SELECT s.subscriber_id FROM {S}.subscribers s LEFT JOIN {S}.tariff_rates t
         USING (tariff_plan_id) GROUP BY 1 HAVING count(t.rate_ngn) <> 3)""", ["0"]),
]


def cli(*args):
    done = subprocess.run(["databricks", *args], capture_output=True, text=True, encoding="utf-8")
    if done.returncode:
        raise SystemExit(done.stderr.strip())
    return json.loads(done.stdout)


def query(warehouse, sql):
    body = {"warehouse_id": warehouse, "statement": sql, "wait_timeout": "50s"}
    reply = cli("api", "post", "/api/2.0/sql/statements", "--json", json.dumps(body))
    while reply["status"]["state"] in ("PENDING", "RUNNING"):
        time.sleep(2)
        reply = cli("api", "get", f"/api/2.0/sql/statements/{reply['statement_id']}")
    if reply["status"]["state"] != "SUCCEEDED":
        return [reply["status"].get("error", {}).get("message", "query failed")[:300]]
    return reply["result"]["data_array"][0]


def main():
    warehouse = cli("warehouses", "list", "-o", "json")[0]["id"]
    with ThreadPoolExecutor(4) as pool:
        results = list(pool.map(lambda check: query(warehouse, check[1]), CHECKS))
    failed = 0
    for (name, _, expected), got in zip(CHECKS, results):
        ok = got == expected
        failed += not ok
        print(f"{'PASS' if ok else 'FAIL'}  {name}: {', '.join(map(str, got))}" + ("" if ok else f"  (expected {', '.join(expected)})"))
    print(f"{len(CHECKS) - failed} passed, {failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
