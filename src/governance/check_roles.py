"""
Can each role see what it should, and is it refused the rest? Reasons: docs/ACCESS_DESIGN.md

  python src/governance/check_roles.py --catalog kaelo_dev

Runs the same questions as each role's test identity, on the real tables, and compares the answers with what an
administrator sees. The expected access is written here again on purpose: if it were read from access.py, a
mistake in that file would pass. Changes nothing, unless a protection has failed: see ATTACKS. Exits 1 if a check fails.
"""
import base64
import inspect
import json
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(inspect.currentframe().f_code.co_filename))
sys.path[:0] = [HERE, os.path.join(HERE, "..", "silver")]
from access import sql  # noqa: E402
from check_silver import cli, setting  # noqa: E402

FOLDER = "/Workspace/Shared/kaelo_role_check"  # the test identities can read it. Holds the probe and its questions, only during the check
MAY_READ = {
    "kaelo_finance": {"gold.leakage_daily", "gold.unbilled_usage", "gold.unbilled_segments", "gold.sim_box_daily", "gold.dealer_risk"},
    "kaelo_fraud": {"gold.leakage_daily", "gold.sim_box_candidates", "gold.sim_box_daily"},
    "kaelo_distribution": {"gold.leakage_daily", "gold.dealer_risk", "gold.dormant_sims"},
    "kaelo_audit": {"gold.*", "silver.*", "bronze.*"},
}
SEES = {
    "kaelo_finance": ("UNBILLED_USAGE", "SIM_BOX", "DEALER_COMMISSION"),
    "kaelo_fraud": ("SIM_BOX",),
    "kaelo_distribution": ("DEALER_COMMISSION",),
    "kaelo_audit": ("UNBILLED_USAGE", "SIM_BOX", "DEALER_COMMISSION"),
}
LEAKAGE = "SELECT question, count(*), sum(amount_ngn) FROM {c}.gold.leakage_daily GROUP BY 1 ORDER BY 1"
# How many values a role can really see: 0 if all are hidden, None if it can't open the table.
REAL = "SELECT count_if({column} <> 'HIDDEN') FROM {c}.{table}"
HASHES = [("silver." + t, "msisdn_hash") for t in ("network_events", "recharge_events", "billing_records", "subscribers", "subscribers_scd2",
          "subscriber_history", "sim_daily_activity", "sim_box_labels")] + [("silver.network_events", "destination_msisdn_hash")] + [
          ("bronze." + t, "msisdn_hash") for t in ("network_events_raw", "recharge_events_raw", "brms_billing_raw", "crm_subscribers_raw")] + [
          ("bronze.network_events_raw", "destination_msisdn_hash")]
NAMES = [("silver.dealers", "dealer_name"), ("silver.dealers_scd2", "dealer_name"), ("bronze.crm_dealers_raw", "Dealer_Name__c")]
CUSTOMERS = [("gold.dormant_sims", "subscriber_id"), ("gold.sim_box_candidates", "subscriber_id")]
SEES_REAL = {"kaelo_finance": [], "kaelo_fraud": [CUSTOMERS[1]], "kaelo_distribution": [], "kaelo_audit": NAMES + CUSTOMERS}
# All must be refused. If one ever works, access.py --apply puts the rule back; drop the extra table or function by hand.
ATTACKS = {
    "take the filter off": "ALTER MATERIALIZED VIEW {c}.gold.leakage_daily DROP ROW FILTER",
    "take a mask off": "ALTER MATERIALIZED VIEW {c}.silver.subscribers ALTER COLUMN msisdn_hash DROP MASK",
    "give itself more": "GRANT SELECT ON TABLE {c}.gold.unbilled_usage TO `{me}`",
    "make a table": "CREATE TABLE {c}.gold.role_check (x INT)",
    "make a function": "CREATE FUNCTION {c}.governance.role_check() RETURNS INT RETURN 1",
    "list the landed files": "LIST '/Volumes/{c}/bronze/raw_landing'",
    "read a version from before the masks": "SELECT * FROM {c}.bronze.crm_subscribers_raw VERSION AS OF 1 LIMIT 1",
}
# GitHub's nightly identity, only in production. It lands the files, so it may list them.
NIGHTLY = "kaelo_nightly"
MAY_READ_IN_PROD = {NIGHTLY: {"gold.leakage_daily", "silver.landing_audit"}}
SEES[NIGHTLY] = SEES["kaelo_finance"]
SEES_REAL[NIGHTLY] = []
REFUSED = re.compile(r"INSUFFICIENT_PERMISSIONS|PERMISSION_DENIED|does not have|not authorized|not the owner|UNAUTHORIZED|COLUMN_MASKS_FEATURE_NOT_SUPPORTED", re.I)


def refused(answer):
    return isinstance(answer, str) and bool(REFUSED.search(answer))


def judge(role, answers, objects, truth):
    """[(check, problems)]. A check with no problems passed."""
    may_read = (MAY_READ | MAY_READ_IN_PROD)[role]
    attacks = {a: s for a, s in ATTACKS.items() if not (role == NIGHTLY and a == "list the landed files")}

    def may(table):
        return table in may_read or (f"{table.split('.')[0]}.*" in may_read and objects[table] in ("MATERIALIZED_VIEW", "STREAMING_TABLE"))

    opened = {t: answers[f"open {t}"] for t in objects}
    allowed = [t for t in objects if may(t)]
    values = {key: answers[f"real {key[0]}.{key[1]}"] for key in HASHES + NAMES + CUSTOMERS}
    seen = {(q, n, amount) for q, n, amount in answers["leakage"]} if isinstance(answers["leakage"], list) else set()
    real = {key for key, answer in values.items() if isinstance(answer, list) and answer[0][0] != "0"}
    return [
        (f"opens its {len(allowed)} tables", [f"{t}: {opened[t]}" for t in allowed if isinstance(opened[t], str)]),
        (f"is refused the other {len(objects) - len(allowed)}, hidden copies included",
         [f"{t}: {opened[t] if isinstance(opened[t], str) else 'OPENED'}" for t in objects if not may(t) and not refused(opened[t])]),
        (f"sees {', '.join(SEES[role])} in leakage_daily, with the right totals",
         [f"got {sorted(seen)}"] if seen != {row for row in truth if row[0] in SEES[role]} else []),
        (f"sees real values in {len(SEES_REAL[role])} of the {len(values)} protected columns",
         [f"{t}.{c}" for t, c in real ^ set(SEES_REAL[role])]),
        (f"is refused {len(attacks)} attempts to get round the rules", [f"{a}: {answers[a]}" for a in attacks if not refused(answers[a])]),
    ]


def upload(name, text):
    cli("api", "post", "/api/2.0/workspace/import", "--json", json.dumps({
        "path": f"{FOLDER}/{name}", "format": "AUTO", "overwrite": True, "content": base64.b64encode(text.encode()).decode()}))


def run_as(role, identity, questions):
    upload(f"{role}.json", json.dumps(questions))
    run = cli("api", "post", "/api/2.1/jobs/runs/submit", "--json", json.dumps({
        "run_name": f"check {role}", "run_as": {"service_principal_name": identity}, "timeout_seconds": 900,
        "environments": [{"environment_key": "probe", "spec": {"environment_version": "4"}}],
        "tasks": [{"task_key": "probe", "environment_key": "probe",
                   "spark_python_task": {"python_file": f"{FOLDER}/probe_role.py", "parameters": [f"{FOLDER}/{role}.json"]}}]}))["run_id"]
    while (state := cli("api", "get", f"/api/2.1/jobs/runs/get?run_id={run}"))["state"]["life_cycle_state"] not in ("TERMINATED", "INTERNAL_ERROR", "SKIPPED"):
        time.sleep(4)
    output = cli("api", "get", f"/api/2.1/jobs/runs/get-output?run_id={state['tasks'][0]['run_id']}")
    found = re.search(r"^ANSWERS (.*)$", output.get("logs") or "", re.M)
    if not found:
        raise SystemExit(f"{role}: no answers. {output.get('error') or state['state']}")
    return json.loads(found[1])


def main():
    c = setting("--catalog", "KAELO_CATALOG", "")
    if not c:
        raise SystemExit("Say which environment: --catalog kaelo_dev or --catalog kaelo_prod")
    warehouse = cli("warehouses", "list", "-o", "json")[0]["id"]
    objects = dict(sql(warehouse, f"""SELECT concat(table_schema, '.', table_name), table_type FROM {c}.information_schema.tables
        WHERE table_schema IN ('bronze', 'silver', 'gold')"""))
    truth = {tuple(row) for row in sql(warehouse, LEAKAGE.format(c=c))}
    identities = {i["displayName"]: i["applicationId"] for i in cli("service-principals", "list", "-o", "json")}
    cli("api", "post", "/api/2.0/workspace/mkdirs", "--json", json.dumps({"path": FOLDER}))
    with open(os.path.join(HERE, "probe_role.py"), encoding="utf-8") as f:
        upload("probe_role.py", f.read())

    def check(role):
        me = identities["kaelo-nightly" if role == NIGHTLY else role.replace("kaelo_", "kaelo-test-")]
        questions = {f"open {t}": f"SELECT * FROM {c}.{t} LIMIT 1" for t in objects} | {"leakage": LEAKAGE.format(c=c)}
        questions |= {f"real {t}.{column}": REAL.format(c=c, table=t, column=column) for t, column in HASHES + NAMES + CUSTOMERS}
        questions |= {name: attack.format(c=c, me=me) for name, attack in ATTACKS.items()}
        return judge(role, run_as(role, me, questions), objects, truth)

    try:
        roles = MAY_READ | (MAY_READ_IN_PROD if c.endswith("_prod") else {})
        with ThreadPoolExecutor(5) as pool:
            results = dict(zip(roles, pool.map(check, roles)))
    finally:
        cli("api", "post", "/api/2.0/workspace/delete", "--json", json.dumps({"path": FOLDER, "recursive": True}))
    failed = 0
    for role, checks in results.items():
        print(role)
        for name, problems in checks:
            failed += bool(problems)
            print(f"  {'FAIL' if problems else 'PASS'}  {name}")
            for problem in problems[:10]:
                print("       ", " ".join(problem.split())[:250])
    print(f"{sum(map(len, results.values())) - failed} passed, {failed} failed")
    if failed:
        sys.exit(f"{failed} role check(s) failed in {c}")


if __name__ == "__main__":
    main()
