"""
Who may read which table, and what they see inside it. Reasons: docs/ACCESS_DESIGN.md

  python src/governance/access.py --catalog kaelo_dev            show what differs from this file, change nothing
  python src/governance/access.py --catalog kaelo_dev --apply    make Databricks match this file, then check again

This file is the only place for these rules: a permission, mask, filter or tag that isn't in it is removed.
Exits 1 if Databricks doesn't match it. The roles are groups; scripts/create_roles.py makes them.

Permissions go table by table, never to a whole schema: that would also open every
other table in it, and each one added later.
"""
import inspect
import json
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(inspect.currentframe().f_code.co_filename))
sys.path.insert(0, os.path.join(HERE, "..", "silver"))
from check_silver import cli, setting  # noqa: E402

ROLES = ("kaelo_finance", "kaelo_fraud", "kaelo_distribution", "kaelo_audit")
FINANCE, FRAUD, DISTRIBUTION, AUDIT = ROLES
# GitHub's nightly run. It lands files, starts the daily job (databricks.yml lets it), and asks whether yesterday is complete.
# It can read the files it lands, but no table with customers in it. Only in production: it has no business in dev.
NIGHTLY = "kaelo_nightly"
NIGHTLY_NEEDS = [("TABLE", "gold.leakage_daily", "SELECT"), ("TABLE", "silver.landing_audit", "SELECT")] + [
    ("VOLUME", f"bronze.{volume}", f"{action} VOLUME") for volume in ("raw_landing", "brms_dropoff") for action in ("READ", "WRITE")]

# table: (questions it helps answer, who owns the data, roles that may read it). Audit reads all of them.
ALL = "Q1 Q2 Q3"
TABLES = {
    "gold.leakage_daily": (ALL, "Finance", (FINANCE, FRAUD, DISTRIBUTION)),
    "gold.unbilled_usage": ("Q1", "Finance", (FINANCE,)),
    "gold.unbilled_segments": ("Q1", "Finance", (FINANCE,)),
    "gold.sim_box_daily": ("Q2", "Network Operations", (FINANCE, FRAUD)),
    "gold.sim_box_candidates": ("Q2", "Network Operations", (FRAUD,)),
    "gold.dealer_risk": ("Q3", "Distribution", (FINANCE, DISTRIBUTION)),
    "gold.dormant_sims": ("Q3", "Distribution", (DISTRIBUTION,)),
} | {f"silver.{table}": (questions, "Data Engineering", ()) for table, questions in {
    "landing_audit": ALL, "subscribers": ALL, "subscribers_scd2": ALL, "subscriber_history": ALL, "cell_towers": ALL,
    "network_events": ALL, "tariff_rates": "Q1", "billing_records": "Q1", "billing_reconciliation": "Q1",
    "sim_daily_activity": "Q2", "sim_box_labels": "Q2", "recharge_events": "Q3", "sim_activations": "Q3", "port_events": "Q3",
    "sim_dormancy": "Q3", "dealers": "Q3", "dealers_scd2": "Q3"}.items()} | {
    f"bronze.{table}": (questions, "Data Engineering", ()) for table, questions in {  # so audit can follow a figure to the record it came from
    "landing_manifests_raw": ALL, "crm_subscribers_raw": ALL, "network_events_raw": ALL, "tower_reference_raw": ALL,
    "brms_billing_raw": "Q1", "tariff_reference_raw": "Q1", "recharge_events_raw": "Q3", "crm_activations_raw": "Q3",
    "crm_port_events_raw": "Q3", "crm_dealers_raw": "Q3"}.items()}

# Tag personal_data: pseudonym (stands for one customer), business (a dealer), staff, or none.
PERSONAL = {
    "msisdn_hash": "pseudonym", "destination_msisdn_hash": "pseudonym", "subscriber_id": "pseudonym", "activation_id": "pseudonym",
    "port_event_id": "pseudonym",
    "dealer_id": "business", "activating_dealer_id": "business", "dealer_name": "business", "approved_by": "staff",
    "plan_name": "none", "state_name": "none", "file_name": "none", "_source_file_name": "none",
    # As the CRM names them. "Name" is a record number there: of a customer, an activation, a port request or a dealer.
    "Subscriber_ID__c": "pseudonym", "Dealer_ID__c": "business", "Dealer_Name__c": "business", "Name": "pseudonym",
    ("bronze.crm_dealers_raw", "Name"): "business", "lga_name": "none", "extract_name": "none",
}
# A column with a name like these must be in the list above, so a new one can't slip in unnoticed.
LOOKS_PERSONAL = re.compile(r"name|number|phone|msisdn|hash|email|address|imei|imsi|nin$|bvn|birth|gender|_by$"
                            r"|(subscriber|customer|dealer|activation)_id(__c)?$", re.I)


def personal(table, column):
    return PERSONAL.get((table, column)) or PERSONAL.get(column)


def member(role):
    return f"is_member('{role}')"


# The pipelines run as an administrator. If that ever changes, let their new identity
# through here first: their joins would find only 'HIDDEN' and quietly match nothing.
ENGINEERING = member("admins")


def hide_unless(*who):
    # NULL stays NULL, so a missing value can still be told apart from a hidden one.
    return f"CASE WHEN value IS NULL OR {' OR '.join(who)} THEN value ELSE 'HIDDEN' END"


# name: (parameter, returns, body). Someone in no role gets no rows and only hidden values.
FUNCTIONS = {
    "mask_number": ("value STRING", "STRING", hide_unless(ENGINEERING)),
    "mask_dealer_name": ("value STRING", "STRING", hide_unless(ENGINEERING, member(AUDIT))),
    "mask_subscriber": ("value STRING", "STRING", hide_unless(ENGINEERING, member(AUDIT))),
    "see_question": ("question STRING", "BOOLEAN", f"""{ENGINEERING} OR {member(FINANCE)} OR {member(AUDIT)} OR {member(NIGHTLY)}
        OR ({member(FRAUD)} AND question = 'SIM_BOX') OR ({member(DISTRIBUTION)} AND question = 'DEALER_COMMISSION')"""),
}
# In every table that has the column, so a new table is covered too. _rescued_data holds whatever a file had that
# we didn't expect, so it could hold a number one day.
MASK_EVERYWHERE = {"msisdn_hash": "mask_number", "destination_msisdn_hash": "mask_number", "_rescued_data": "mask_number",
                   "dealer_name": "mask_dealer_name", "Dealer_Name__c": "mask_dealer_name"}
MASK_ONE = {("gold.dormant_sims", "subscriber_id"): "mask_subscriber"}
ROW_FILTERS = {"gold.leakage_daily": ("see_question", "question")}

KINDS = {"MATERIALIZED_VIEW": "MATERIALIZED VIEW", "STREAMING_TABLE": "STREAMING TABLE"}
# Databricks gives this to everyone in the account: they see that the catalog exists, not what is in its tables.
DEFAULT_GRANTS = {("CATALOG", "", "BROWSE", "account users")}


def same_text(a, b):
    return re.sub(r"\s+", " ", a or "").strip() == re.sub(r"\s+", " ", b or "").strip()


def mistakes(found):
    """Things only a person can settle: a rule that protects nothing, or a table or column nobody has thought about."""
    built, columns = found["tables"], found["columns"]
    ruled = set(MASK_ONE) | {(t, c) for t, (_, c) in ROW_FILTERS.items()}
    return ([f"{t}.{c} has a rule, but the column doesn't exist" for t, c in sorted(ruled) if t in built and (t, c) not in columns]
            + [f"{t} isn't listed in TABLES" for t in sorted(built.keys() - TABLES.keys())]
            + [f"{t}.{c} looks personal. Add it to PERSONAL" for t, c in sorted(columns)
               if LOOKS_PERSONAL.search(c) and not personal(t, c)])


def wanted_grants(catalog, found):
    """(kind, object, privilege, person or service identity)"""
    needs = [(role, "TABLE", table, "SELECT") for table, (_, _, readers) in TABLES.items() for role in {*readers, AUDIT}]
    if catalog.endswith("_prod"):
        needs += [(NIGHTLY, *need) for need in NIGHTLY_NEEDS]
    grants = set(DEFAULT_GRANTS)
    for role, kind, name, privilege in needs:
        if kind != "TABLE" or name in found["tables"]:
            for who in found["members"][role]:
                grants |= {("CATALOG", "", "USE CATALOG", who), ("SCHEMA", name.split(".")[0], "USE SCHEMA", who), (kind, name, privilege, who)}
    return grants


def changes(catalog, found):
    """The statements that make Databricks match this file, as stages. Within a stage, each group can run by itself.

    found: tables {name: kind}, columns {(table, column)}, functions {name: body}, masks {(table, column): function},
           filters {table: (function, column)}, members {role: [identity]}, grants {(kind, object, privilege, identity)},
           tags {(table, column or None): {tag: value}}
    """
    def full(kind, name):
        return f"{kind} {catalog}.{name}" if name else f"{kind} {catalog}"

    functions = [f"CREATE OR REPLACE FUNCTION {catalog}.governance.{name}({parameter}) RETURNS {returns} RETURN {body}"
                 for name, (parameter, returns, body) in FUNCTIONS.items() if not same_text(found["functions"].get(name), body)]

    built, by_table = found["tables"], {}
    masks = {(t, c): MASK_EVERYWHERE[c] for t, c in found["columns"] if c in MASK_EVERYWHERE}
    masks |= {key: mask for key, mask in MASK_ONE.items() if key[0] in built}
    for table, column in sorted(masks.keys() | found["masks"].keys()):
        want, have = masks.get((table, column)), found["masks"].get((table, column))
        if want != have:
            by_table.setdefault(table, []).append(f"ALTER COLUMN {column} " + (
                f"SET MASK {catalog}.governance.{want}" if want else "DROP MASK"))
    for table in sorted(built.keys() & (ROW_FILTERS.keys() | found["filters"].keys())):
        want, have = ROW_FILTERS.get(table), found["filters"].get(table)
        if want != have:
            by_table.setdefault(table, []).append(
                f"SET ROW FILTER {catalog}.governance.{want[0]} ON ({want[1]})" if want else "DROP ROW FILTER")

    tags = {(t, None): {"question": TABLES[t][0], "owner": TABLES[t][1]} for t in built if t in TABLES}
    tags |= {(t, c): {"personal_data": personal(t, c)} for t, c in found["columns"] if personal(t, c)}
    for table, column in sorted(tags.keys() | found["tags"].keys(), key=str):
        want, have = tags.get((table, column), {}), found["tags"].get((table, column), {})
        where = f"ALTER COLUMN {column} " if column else ""
        if extra := sorted(have.keys() - want.keys()):
            by_table.setdefault(table, []).append(f"{where}UNSET TAGS ({', '.join(map(repr, extra))})")
        if new := {tag: value for tag, value in want.items() if have.get(tag) != value}:
            by_table.setdefault(table, []).append(f"{where}SET TAGS ({', '.join(f'{t!r} = {v!r}' for t, v in new.items())})")

    want, have = wanted_grants(catalog, found), found["grants"]
    # Protection before permission: a table is masked before anyone new may open it.
    return [
        [[s] for s in functions],
        [[f"REVOKE {privilege} ON {full(kind, name)} FROM `{who}`"] for kind, name, privilege, who in sorted(have - want)],
        [[f"ALTER {KINDS[built[table]]} {catalog}.{table} {change}" for change in todo] for table, todo in by_table.items()],
        [[f"GRANT {privilege} ON {full(kind, name)} TO `{who}`"] for kind, name, privilege, who in sorted(want - have)],
    ]


def sql(warehouse, statement):
    """All rows. Unlike the checks, a statement that fails here stops the program."""
    reply = cli("api", "post", "/api/2.0/sql/statements", "--json",
                json.dumps({"warehouse_id": warehouse, "statement": statement, "wait_timeout": "50s"}))
    while reply["status"]["state"] in ("PENDING", "RUNNING"):
        time.sleep(2)
        reply = cli("api", "get", f"/api/2.0/sql/statements/{reply['statement_id']}")
    if reply["status"]["state"] != "SUCCEEDED":
        raise SystemExit(f"{readable(statement)}\n{reply['status'].get('error', {}).get('message', 'failed')}")
    return reply.get("result", {}).get("data_array", [])


def read_members():
    """Who is in each role. Permissions go to each of them, because Free Edition refuses them for a workspace group."""
    groups = {g["displayName"]: g for g in cli("groups", "list", "--attributes", "displayName,members", "-o", "json")}
    if missing := [role for role in (*ROLES, NIGHTLY) if role not in groups]:
        raise SystemExit(f"No such group: {', '.join(missing)}. Run scripts/create_roles.py first")
    identities = {i["id"]: i["applicationId"] for i in cli("service-principals", "list", "-o", "json")}
    identities |= {u["id"]: u["userName"] for u in cli("users", "list", "--attributes", "id,userName", "-o", "json")}
    members = {role: [identities.get(m["value"]) for m in groups[role].get("members", [])] for role in (*ROLES, NIGHTLY)}
    if nested := [role for role, who in members.items() if None in who]:
        raise SystemExit(f"{', '.join(nested)}: a group inside a role isn't supported. Add its people directly")
    return members


def read(warehouse, catalog):
    """What is really in Databricks now."""
    info, ours = f"{catalog}.information_schema", "IN ('bronze', 'silver', 'gold')"

    def short(function):  # one from another schema keeps its full name, so it never looks like ours
        return function.removeprefix(f"{catalog}.governance.")

    def grants(view, kind, name, where="true"):  # inherited ones are listed again where they were given
        return f"SELECT '{kind}', {name}, replace(privilege_type, '_', ' '), grantee FROM {info}.{view} WHERE inherited_from = 'NONE' AND {where}"

    outside = "<> 'information_schema'"
    queries = {
        "tables": f"""SELECT concat(table_schema, '.', table_name), table_type FROM {info}.tables
            WHERE table_schema {ours} AND table_type IN ('MATERIALIZED_VIEW', 'STREAMING_TABLE')""",
        "columns": f"SELECT concat(table_schema, '.', table_name), column_name FROM {info}.columns WHERE table_schema {ours}",
        "functions": f"SELECT routine_name, routine_definition FROM {info}.routines WHERE routine_schema = 'governance'",
        "masks": f"SELECT concat(table_schema, '.', table_name), column_name, mask_name FROM {info}.column_masks WHERE table_schema {ours}",
        "filters": f"SELECT concat(table_schema, '.', table_name), filter_name, target_columns FROM {info}.row_filters WHERE table_schema {ours}",
        "tags": f"""SELECT concat(schema_name, '.', table_name), NULL, tag_name, tag_value FROM {info}.table_tags WHERE schema_name {ours}
            UNION ALL SELECT concat(schema_name, '.', table_name), column_name, tag_name, tag_value FROM {info}.column_tags WHERE schema_name {ours}""",
        "grants": " UNION ALL ".join([
            grants("catalog_privileges", "CATALOG", "''"),
            grants("schema_privileges", "SCHEMA", "schema_name", f"schema_name {outside}"),
            grants("table_privileges", "TABLE", "concat(table_schema, '.', table_name)", f"table_schema {outside}"),
            grants("volume_privileges", "VOLUME", "concat(volume_schema, '.', volume_name)"),
            grants("routine_privileges", "FUNCTION", "concat(routine_schema, '.', routine_name)", f"routine_schema {outside}")]),
    }
    with ThreadPoolExecutor(4) as pool:
        members = pool.submit(read_members)
        rows = dict(zip(queries, pool.map(lambda q: sql(warehouse, q), queries.values())))
    tables, tags = dict(rows["tables"]), {}
    for table, column, tag, value in rows["tags"]:
        if table in tables:
            tags.setdefault((table, column), {})[tag] = value
    return {
        "tables": tables,
        "columns": {(t, c) for t, c in rows["columns"] if t in tables},
        "functions": dict(rows["functions"]),
        "masks": {(t, c): short(f) for t, c, f in rows["masks"] if t in tables},
        "filters": {t: (short(f), c) for t, f, c in rows["filters"] if t in tables},
        "tags": tags,
        "members": members.result(),
        "grants": {tuple(row) for row in rows["grants"]},
    }


def readable(statement):
    """On one line, and without anybody's email address, because this ends up in logs."""
    return re.sub(r"`[^`@]+@[^`]+`", "`<person>`", " ".join(statement.split()))


def main():
    catalog = setting("--catalog", "KAELO_CATALOG", "")
    if not catalog:
        raise SystemExit("Say which environment: --catalog kaelo_dev or --catalog kaelo_prod")
    warehouse = cli("warehouses", "list", "-o", "json")[0]["id"]

    def look():
        found = read(warehouse, catalog)
        if problems := mistakes(found):
            raise SystemExit("Nothing was changed.\n" + "\n".join(problems))
        for table in sorted(TABLES.keys() - found["tables"].keys()):
            print(f"note  {table} isn't built yet. Run this again once it is")
        return changes(catalog, found)

    def run_in_order(statements):
        for statement in statements:
            sql(warehouse, statement)
            print("done ", readable(statement))

    stages = look()
    if "--apply" in sys.argv:
        for stage in stages:
            with ThreadPoolExecutor(4) as pool:
                list(pool.map(run_in_order, stage))
        stages = look()
    left = [s for stage in stages for group in stage for s in group]
    for statement in left:
        print("differs ", readable(statement))
    if left:
        sys.exit(f"{len(left)} rule(s) in {catalog} differ from src/governance/access.py")
    print(f"PASS  permissions, masks, row filter and tags in {catalog} match src/governance/access.py")


if __name__ == "__main__":
    main()
