"""
Runs the real landing audit statement from silver_pipeline.py on made-up
deliveries. Needs the Databricks CLI logged in. Reads no tables and writes none.

  python -m unittest discover -s tests/databricks
"""
import ast
import json
import os
import subprocess
import unittest

PIPELINE = os.path.join(os.path.dirname(__file__), "..", "..", "src", "silver", "silver_pipeline.py")


def pipeline_constant(name):
    """Read the constant without importing the pipeline, which only runs in Databricks."""
    with open(PIPELINE, encoding="utf-8") as f:
        for node in ast.parse(f.read()).body:
            if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", None) == name:
                return node.value.value
    raise AssertionError(f"{name} not found")


def cli(*args):
    done = subprocess.run(["databricks", *args], capture_output=True, text=True, encoding="utf-8", check=True)
    return json.loads(done.stdout)


# source, date, hour, file, records promised (None = no manifest), rows that arrived, export order, approved
DELIVERIES = [
    ("crm_dealers", "2026-02-10", None, "good", 150, 150, 1, False),
    ("crm_dealers", "2026-02-11", None, "half", 75, 75, 2, False),
    ("crm_dealers", "2026-02-12", None, "half_again", 75, 75, 3, False),
    ("crm_dealers", "2026-02-13", None, "small_drop", 140, 140, 4, False),
    ("crm_activations", "2026-02-10", None, "before_drop", 500, 500, 1, False),
    ("crm_activations", "2026-02-11", None, "approved_drop", 300, 300, 2, True),
    ("crm_activations", "2026-02-12", None, "after_drop", 301, 301, 3, False),
    ("crm_subscribers", "2026-02-10", None, "cut_off", 1020, 600, 1, True),
    ("tower_reference", "2026-01-01", None, "january_list", 9000, 9000, 1, False),
    ("tower_reference", "2026-02-01", None, "half_a_list", 4500, 4500, 2, False),
    ("brms", "2026-02-09", None, "original", 100, 100, 1, False),
    ("brms", "2026-02-09", None, "correction", 98, 98, 2, False),
    ("brms", "2026-02-10", None, "complete", 100, 100, 1, False),
    ("brms", "2026-02-10", None, "broken_correction", 101, 40, 2, False),
    ("brms", "2026-02-11", None, "brms_20260211_no_manifest", None, 100, 1, False),
    ("nos", "2026-02-10", 0, "hour_0", 5, 5, 1, False),
    ("nos", "2026-02-10", 1, "never_arrived", 5, 0, 1, False),
    ("nos", "2026-02-10", 3, None, 0, 0, 1, False),
]
EXPECTED = {
    "good": ("ACCEPTED", None),
    "half": ("HELD", "SHRANK_OVER_10_PERCENT"),
    "half_again": ("HELD", "SHRANK_OVER_10_PERCENT"),  # repeating a bad size doesn't make it good
    "small_drop": ("ACCEPTED", None),
    "before_drop": ("ACCEPTED", None),
    "approved_drop": ("ACCEPTED", None),
    "after_drop": ("ACCEPTED", None),  # the approved size is the new normal
    "cut_off": ("HELD", "COUNT_MISMATCH"),  # approval can't excuse missing rows
    "january_list": ("ACCEPTED", None),
    "half_a_list": ("HELD", "SHRANK_OVER_10_PERCENT"),
    "original": ("SUPERSEDED", None),
    "correction": ("ACCEPTED", None),
    "complete": ("ACCEPTED", None),  # a broken correction doesn't replace a good file
    "broken_correction": ("HELD", "COUNT_MISMATCH"),
    "brms_20260211_no_manifest": ("HELD", "NO_MANIFEST"),
    "hour_0": ("ACCEPTED", None),
    "never_arrived": ("HELD", "COUNT_MISMATCH"),
    None: ("ACCEPTED", None),  # a quiet hour counts as delivered
}


class LandingAuditTest(unittest.TestCase):
    def test_every_scenario(self):
        def text(value):
            return "NULL" if value is None else f"'{value}'"

        manifests, files = [], []
        for source, day, hour, name, promised, arrived, order, approved in DELIVERIES:
            if promised is not None:
                manifests.append(f"('MANIFEST', '{source}', DATE'{day}', {'NULL' if hour is None else hour}, {text(name)}, "
                                 f"{promised}, TIMESTAMP'2026-03-01 00:00:0{order}', NULL)")
            if approved:
                manifests.append(f"('APPROVAL', NULL, NULL, NULL, {text(name)}, NULL, NULL, 'Test Person')")
            if arrived:
                files.append(f"('{source}', {text(name)}, {arrived})")
        sql = pipeline_constant("LANDING_AUDIT_SQL").format(
            manifests=f"(SELECT * FROM VALUES {', '.join(manifests)} AS t(record_type, source, period_date, period_hour, "
                      "file_name, record_count, exported_at, approved_by))",
            files=f"(SELECT * FROM VALUES {', '.join(files)} AS t(source, file_name, actual_count))",
        )
        warehouse = cli("warehouses", "list", "-o", "json")[0]["id"]
        body = {"warehouse_id": warehouse, "statement": f"SELECT file_name, status, hold_reason FROM ({sql})",
                "wait_timeout": "50s", "on_wait_timeout": "CANCEL"}
        reply = cli("api", "post", "/api/2.0/sql/statements", "--json", json.dumps(body))
        self.assertEqual(reply["status"]["state"], "SUCCEEDED", reply["status"])
        rows = reply["result"]["data_array"]
        self.assertEqual(len(rows), len(DELIVERIES))
        self.assertEqual({name: (status, reason) for name, status, reason in rows}, EXPECTED)


if __name__ == "__main__":
    unittest.main()
