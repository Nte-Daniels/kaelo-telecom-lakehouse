"""
Do the dashboards show the right figures, to the right people? Reasons: docs/DASHBOARD_DESIGN.md

  python src/dashboards/check_dashboards.py --catalog kaelo_dev

Runs every query of each dashboard as the test identity of each role that may open it, and compares the rows with what
an administrator gets. Compares the headline figures with totals worked out from Silver. Then looks at the published
dashboards: they must use each reader's own rights and be open to the right roles only. Changes nothing. Exits 1 if a check fails.
"""
import inspect
import json
import os
import re
import sys
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(inspect.currentframe().f_code.co_filename))
sys.path[:0] = [os.path.join(HERE, "..", "governance"), os.path.join(HERE, "..", "silver")]
import check_roles  # noqa: E402
from check_roles import cli, setting, sql, upload  # noqa: E402

# Written here again on purpose: read from databricks.yml, a mistake in that file would pass.
READERS = {
    "revenue_leakage": ("Kaelo Revenue Leakage", {"kaelo_finance", "kaelo_audit"}),
    "sim_box_fraud": ("Kaelo SIM Box Fraud", {"kaelo_fraud", "kaelo_audit"}),
    "dealer_fraud": ("Kaelo Dealer Fraud", {"kaelo_distribution", "kaelo_audit"}),
}
# The same headline figures, worked out from Silver. In the order of the "headline" query.
FROM_SILVER = {
    "revenue_leakage": """SELECT sum(expected_amount_ngn) FILTER (WHERE status = 'UNBILLED' AND event_date = last_day),
            sum(expected_amount_ngn) FILTER (WHERE status = 'UNBILLED'),
            sum(expected_amount_ngn) FILTER (WHERE status = 'UNBILLED') / sum(expected_amount_ngn)
        FROM {s}.billing_reconciliation CROSS JOIN (SELECT max(event_date) AS last_day FROM {s}.network_events)
        WHERE datediff(last_day, event_date) < 30""",
    "sim_box_fraud": """SELECT count_if(event_date = last_day), sum(revenue_impact_ngn) FILTER (WHERE event_date = last_day), sum(revenue_impact_ngn),
            count_if(event_date = last_day AND event_date = first_day),
            round(count_if(event_date = first_day AND datediff(last_day, event_date) BETWEEN 1 AND 7) / 7, 2)
        FROM (SELECT *, min(event_date) OVER (PARTITION BY msisdn_hash) AS first_day FROM {s}.sim_daily_activity WHERE is_suspected_sim_box)
        CROSS JOIN (SELECT max(event_date) AS last_day FROM {s}.network_events) WHERE datediff(last_day, event_date) < 30""",
    "dealer_fraud": """SELECT count_if(dormant * 10 > judged * 3), sum(commission), sum(commission) FILTER (WHERE dormant * 10 > judged * 3),
            sum(dormant) / sum(judged)
        FROM (SELECT dealer_id, count_if(is_judgeable) AS judged, count_if(is_judgeable AND is_dormant) AS dormant,
              coalesce(sum(commission_ngn) FILTER (WHERE is_judgeable AND is_dormant), 0) AS commission FROM {s}.sim_dormancy GROUP BY 1)""",
}
# Every SIM flagged in the last 30 days, with its own loss and days. The dashboard's list must hold exactly these.
LOSS_PER_SIM = """SELECT subscriber_id, sum(revenue_impact_ngn), count(*)
    FROM {s}.sim_daily_activity CROSS JOIN (SELECT max(event_date) AS last_day FROM {s}.network_events)
    WHERE is_suspected_sim_box AND datediff(last_day, event_date) < 30 GROUP BY 1"""


def queries(name, catalog):
    """{query name: SQL}, with the catalog that databricks.yml adds when it publishes."""
    with open(os.path.join(HERE, f"{name}.lvdash.json"), encoding="utf-8") as f:
        datasets = json.load(f)["datasets"]
    return {d["name"]: re.sub(r"\b(FROM|JOIN) (\w+)", rf"\1 {catalog}.gold.\2", "".join(d["queryLines"])) for d in datasets}


def rows(answer):
    """Same rows, whatever their order and however many decimals the two ways of asking return."""
    if isinstance(answer, str):
        return answer
    return sorted([[neat(v) for v in row] for row in answer], key=str)


def neat(value):
    try:
        return f"{float(value):.4f}"
    except (TypeError, ValueError):
        return value


def main():
    c = setting("--catalog", "KAELO_CATALOG", "")
    if c not in ("kaelo_dev", "kaelo_prod"):
        raise SystemExit("--catalog must be kaelo_dev or kaelo_prod")
    warehouse = cli("warehouses", "list", "-o", "json")[0]["id"]
    identities = {i["displayName"]: i["applicationId"] for i in cli("service-principals", "list", "-o", "json")}
    published = {d["display_name"]: d["dashboard_id"] for d in cli("lakeview", "list", "-o", "json")}
    asked = {f"{d}.{q}": s for d in READERS for q, s in queries(d, c).items()}
    with ThreadPoolExecutor(6) as pool:
        truth = dict(zip(asked, pool.map(lambda s: sql(warehouse, s), asked.values())))
        per_sim = pool.submit(sql, warehouse, LOSS_PER_SIM.format(s=f"{c}.silver"))
        silver = dict(zip(FROM_SILVER, pool.map(lambda s: sql(warehouse, s.format(s=f"{c}.silver")), FROM_SILVER.values())))

    check_roles.FOLDER = "/Workspace/Shared/kaelo_dashboard_check"
    cli("api", "post", "/api/2.0/workspace/mkdirs", "--json", json.dumps({"path": check_roles.FOLDER}))
    try:
        with open(os.path.join(HERE, "..", "governance", "probe_role.py"), encoding="utf-8") as f:
            upload("probe_role.py", f.read())
        roles = sorted(set().union(*(who for _, who in READERS.values())))
        mine = {r: {q: s for q, s in asked.items() if r in READERS[q.split(".")[0]][1]} for r in roles}
        with ThreadPoolExecutor(4) as pool:
            answers = dict(zip(roles, pool.map(
                lambda r: check_roles.run_as(r, identities[r.replace("kaelo_", "kaelo-test-")], mine[r]), roles)))
    finally:
        cli("api", "post", "/api/2.0/workspace/delete", "--json", json.dumps({"path": check_roles.FOLDER, "recursive": True}))

    failed = 0

    def report(check, problems):
        nonlocal failed
        failed += bool(problems)
        print(f"  {'FAIL' if problems else 'PASS'}  {check}" + "".join(f"\n        {p}" for p in problems))

    for name, (title, readers) in READERS.items():
        title += "" if c.endswith("_prod") else " (dev)"
        print(title)
        ours = [q for q in asked if q.startswith(f"{name}.")]
        report("every query returns rows", [q for q in ours if not truth[q]])
        headline = truth[f"{name}.headline"]
        report("headline figures equal Silver", [] if [[neat(v) for v in r] for r in headline] == [[neat(v) for v in r] for r in silver[name]]
               else [f"dashboard {headline}, Silver {silver[name]}"])
        if name == "sim_box_fraud":
            listed = rows([row[:3] for row in truth[f"{name}.candidates"]])
            report(f"each of the {len(listed)} SIMs flagged in the last 30 days has its own loss, equal to Silver",
                   [] if listed == rows(per_sim.result()) else [f"dashboard {listed}, Silver {rows(per_sim.result())}"])
        for role in sorted(readers):
            report(f"{role} gets all {len(ours)} queries with the same rows as an administrator",
                   [f"{q}: {str(answers[role][q])[:200]}" for q in ours if rows(answers[role][q]) != rows(truth[q])])
        if title not in published:
            report("is published", ["not found"])
            continue
        live = cli("lakeview", "get-published", published[title], "-o", "json")
        report("uses each reader's own rights", [] if live.get("embed_credentials") is False else [str(live.get("embed_credentials"))])
        access = cli("api", "get", f"/api/2.0/permissions/dashboards/{published[title]}")["access_control_list"]
        groups = {a["group_name"] for a in access if a.get("group_name")} - {"admins"}
        others = [a for a in access if a.get("service_principal_name")]
        report(f"is open to {', '.join(sorted(readers))} only", [] if groups == readers and not others else [f"{sorted(groups)}, {len(others)} identities"])
    print("all passed" if not failed else f"{failed} failed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
