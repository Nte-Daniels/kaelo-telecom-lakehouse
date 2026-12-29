"""
Runs in Databricks, started by test_fraud_limits.py: the real functions of the Silver and Gold pipelines, on made-up tables.
Reads and writes no table: the pipeline library is replaced, and every table the functions ask for comes from the input file.
"""
import json
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock

import pyspark
from databricks.sdk.runtime import spark

with open(sys.argv[1], encoding="utf-8") as f:
    given = json.load(f)
tables = {name: spark.sql(f"SELECT {t['select']} FROM VALUES {t['rows']} AS t({t['columns']})") for name, t in given["tables"].items()}


def functions(source):
    """The functions of one pipeline file. A table that isn't in the input stops the test instead of reading the real one."""
    unchanged = MagicMock()  # dp.anything(...) used as a decorator gives the function back
    for decorator in ("materialized_view", "table", "temporary_view", "view", "expect", "expect_or_drop", "expect_all", "append_flow"):
        getattr(unchanged, decorator).side_effect = lambda *a, **k: lambda function: function
    sys.modules["pyspark.pipelines"] = pyspark.pipelines = unchanged
    fake_spark = SimpleNamespace(conf=SimpleNamespace(get=lambda key: "made_up"), read=SimpleNamespace(table=lambda name: tables[name]))
    found = {"spark": fake_spark}
    exec(compile(source, "pipeline", "exec"), found)
    return found


def rows(frame, columns):
    return [[v if v is None or isinstance(v, bool) else str(v) for v in row] for row in frame.selectExpr(*columns).collect()]


silver, gold = functions(given["silver"]), functions(given["gold"])
sims = silver["sim_dormancy"]()
tables["made_up.silver.sim_dormancy"] = sims
print("ANSWERS " + json.dumps({
    "days": rows(silver["sim_daily_activity"](), given["day_columns"]),
    "sims": rows(sims, given["sim_columns"]),
    "dealers": rows(gold["dealer_risk"](), given["dealer_columns"]),
}))
