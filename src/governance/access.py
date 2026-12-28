"""
Who sees what inside a table: column masks and the row filter. Reasons: docs/ACCESS_DESIGN.md

  python src/governance/access.py --catalog kaelo_dev            show what differs from this file, change nothing
  python src/governance/access.py --catalog kaelo_dev --apply    make the tables match this file, then check again

This file is the only place for these rules. A mask or filter that isn't in it is removed.
Exits 1 if the tables don't match it.

Never give a role SELECT on a whole schema. Behind every pipeline table is an internal
copy (__materialization_...) in the same schema, and a mask does not cover that copy.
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

# The pipelines run as an administrator. If that ever changes, let their new identity
# through here first: their joins would find only 'HIDDEN' and quietly match nothing.
ENGINEERING = "is_member('admins')"
FINANCE, FRAUD, DISTRIBUTION, AUDIT = (f"is_member('kaelo_{role}')" for role in ("finance", "fraud", "distribution", "audit"))


def hide_unless(*who):
    # NULL stays NULL, so a missing value can still be told apart from a hidden one.
    return f"CASE WHEN value IS NULL OR {' OR '.join(who)} THEN value ELSE 'HIDDEN' END"


# name: (parameter, returns, body). Someone in no role gets no rows and only hidden values.
FUNCTIONS = {
    "mask_number": ("value STRING", "STRING", hide_unless(ENGINEERING)),
    "mask_dealer_name": ("value STRING", "STRING", hide_unless(ENGINEERING, AUDIT)),
    "mask_subscriber": ("value STRING", "STRING", hide_unless(ENGINEERING, AUDIT)),
    "see_question": ("question STRING", "BOOLEAN", f"""{ENGINEERING} OR {FINANCE} OR {AUDIT}
        OR ({FRAUD} AND question = 'SIM_BOX') OR ({DISTRIBUTION} AND question = 'DEALER_COMMISSION')"""),
}
# In every Silver and Gold table that has the column, so a new table is covered too.
MASK_EVERYWHERE = {"msisdn_hash": "mask_number", "destination_msisdn_hash": "mask_number", "dealer_name": "mask_dealer_name"}
MASK_ONE = {("gold.dormant_sims", "subscriber_id"): "mask_subscriber"}
ROW_FILTERS = {"gold.leakage_daily": ("see_question", "question")}
KINDS = {"MATERIALIZED_VIEW": "MATERIALIZED VIEW", "STREAMING_TABLE": "STREAMING TABLE"}


def same_text(a, b):
    return re.sub(r"\s+", " ", a or "").strip() == re.sub(r"\s+", " ", b or "").strip()


def changes(catalog, found):
    """The statements that make the tables match this file, grouped so that each group can run by itself.

    found: tables {name: kind}, columns {(table, column)}, functions {name: body},
           masks {(table, column): function}, filters {table: (function, column)}
    """
    gone = [f"{t}.{c}" for t, c in MASK_ONE if (t, c) not in found["columns"]]
    gone += [f"{t}.{c}" for t, (_, c) in ROW_FILTERS.items() if (t, c) not in found["columns"]]
    if gone:  # renamed, or not built yet: its rule would protect nothing
        raise SystemExit(f"These columns have a rule but don't exist in {catalog}: {', '.join(gone)}")

    functions = [f"CREATE OR REPLACE FUNCTION {catalog}.governance.{name}({parameter}) RETURNS {returns} RETURN {body}"
                 for name, (parameter, returns, body) in FUNCTIONS.items() if not same_text(found["functions"].get(name), body)]

    masks = {(t, c): MASK_EVERYWHERE[c] for t, c in found["columns"] if c in MASK_EVERYWHERE} | MASK_ONE
    by_table = {}
    for table, column in sorted(masks.keys() | found["masks"].keys()):
        want, have = masks.get((table, column)), found["masks"].get((table, column))
        if want != have:
            by_table.setdefault(table, []).append(f"ALTER COLUMN {column} " + (
                f"SET MASK {catalog}.governance.{want}" if want else "DROP MASK"))
    for table in sorted(ROW_FILTERS.keys() | found["filters"].keys()):
        want, have = ROW_FILTERS.get(table), found["filters"].get(table)
        if want != have:
            by_table.setdefault(table, []).append(
                f"SET ROW FILTER {catalog}.governance.{want[0]} ON ({want[1]})" if want else "DROP ROW FILTER")
    return functions, [[f"ALTER {KINDS[found['tables'][table]]} {catalog}.{table} {change}" for change in todo]
                       for table, todo in by_table.items()]


def sql(warehouse, statement):
    """All rows. Unlike the checks, a statement that fails here stops the program."""
    reply = cli("api", "post", "/api/2.0/sql/statements", "--json",
                json.dumps({"warehouse_id": warehouse, "statement": statement, "wait_timeout": "50s"}))
    while reply["status"]["state"] in ("PENDING", "RUNNING"):
        time.sleep(2)
        reply = cli("api", "get", f"/api/2.0/sql/statements/{reply['statement_id']}")
    if reply["status"]["state"] != "SUCCEEDED":
        raise SystemExit(f"{statement}\n{reply['status'].get('error', {}).get('message', 'failed')}")
    return reply.get("result", {}).get("data_array", [])


def read(warehouse, catalog):
    """What is really on the tables now."""
    info, ours = f"{catalog}.information_schema", "IN ('silver', 'gold')"

    def short(function):  # one from another schema keeps its full name, so it never looks like ours
        return function.removeprefix(f"{catalog}.governance.")

    queries = [
        f"""SELECT concat(table_schema, '.', table_name), table_type FROM {info}.tables
            WHERE table_schema {ours} AND table_type IN ('MATERIALIZED_VIEW', 'STREAMING_TABLE')""",
        f"SELECT concat(table_schema, '.', table_name), column_name FROM {info}.columns WHERE table_schema {ours}",
        f"SELECT routine_name, routine_definition FROM {info}.routines WHERE routine_schema = 'governance'",
        f"SELECT concat(table_schema, '.', table_name), column_name, mask_name FROM {info}.column_masks WHERE table_schema {ours}",
        f"SELECT concat(table_schema, '.', table_name), filter_name, target_columns FROM {info}.row_filters WHERE table_schema {ours}",
    ]
    with ThreadPoolExecutor(5) as pool:
        tables, columns, functions, masks, filters = pool.map(lambda q: sql(warehouse, q), queries)
    tables = dict(tables)
    return {
        "tables": tables,
        "columns": {(t, c) for t, c in columns if t in tables},
        "functions": dict(functions),
        "masks": {(t, c): short(f) for t, c, f in masks if t in tables},
        "filters": {t: (short(f), c) for t, f, c in filters if t in tables},
    }


def main():
    catalog = setting("--catalog", "KAELO_CATALOG", "")
    if not catalog:
        raise SystemExit("Say which environment: --catalog kaelo_dev or --catalog kaelo_prod")
    warehouse = cli("warehouses", "list", "-o", "json")[0]["id"]
    functions, tables = changes(catalog, read(warehouse, catalog))

    def run_in_order(statements):  # one table's changes
        for statement in statements:
            sql(warehouse, statement)
            print("done ", statement)

    if "--apply" in sys.argv:
        for statement in functions:  # first: a mask can't use a function that isn't there
            sql(warehouse, statement)
            print("done ", statement.split(" RETURNS ")[0])
        with ThreadPoolExecutor(4) as pool:
            list(pool.map(run_in_order, tables))
        functions, tables = changes(catalog, read(warehouse, catalog))
    left = functions + [s for todo in tables for s in todo]
    for statement in left:
        print("differs ", " ".join(statement.split()))
    if left:
        sys.exit(f"{len(left)} rule(s) in {catalog} differ from src/governance/access.py")
    print(f"PASS  masks and row filter in {catalog} match src/governance/access.py")


if __name__ == "__main__":
    main()
