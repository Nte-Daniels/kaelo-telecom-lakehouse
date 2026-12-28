"""The dashboard files, without Databricks. src/dashboards/check_dashboards.py checks the figures."""
import json
import os
import re
import sys
import unittest

ROOT = os.path.join(os.path.dirname(__file__), "..")
sys.path[:0] = [os.path.join(ROOT, "src", "dashboards"), os.path.join(ROOT, "src", "governance")]
from access import TABLES  # noqa: E402
from check_dashboards import READERS  # noqa: E402

with open(os.path.join(ROOT, "databricks.yml"), encoding="utf-8") as f:
    BUNDLE = f.read()


def load(name):
    with open(os.path.join(ROOT, "src", "dashboards", f"{name}.lvdash.json"), encoding="utf-8") as f:
        return json.load(f)


class DashboardsTest(unittest.TestCase):
    def test_every_dashboard_file_is_checked(self):
        files = {f.split(".")[0] for f in os.listdir(os.path.join(ROOT, "src", "dashboards")) if f.endswith(".lvdash.json")}
        self.assertEqual(files, set(READERS))

    def test_queries_use_only_gold_tables_their_readers_may_open(self):
        for name, (_, readers) in READERS.items():
            for dataset in load(name)["datasets"]:
                tables = re.findall(r"\b(?:FROM|JOIN)\s+([\w.`]+)", "".join(dataset["queryLines"]))
                self.assertTrue(tables, dataset["name"])
                for table in tables:
                    self.assertIn(f"gold.{table}", TABLES, f"{name}.{dataset['name']}")  # also fails if a catalog or schema is named
                    self.assertLessEqual(readers - {"kaelo_audit"}, set(TABLES[f"gold.{table}"][2]), f"{name}.{dataset['name']}: {table}")

    def test_every_chart_uses_columns_its_query_returns(self):
        for name in READERS:
            dashboard = load(name)
            queries = {d["name"]: "".join(d["queryLines"]) for d in dashboard["datasets"]}
            used = set()
            for item in dashboard["pages"][0]["layout"]:
                for query in item["widget"].get("queries", []):
                    used.add(query["query"]["datasetName"])
                    fields = {f["name"] for f in query["query"]["fields"]}
                    for field in fields:
                        self.assertRegex(queries[query["query"]["datasetName"]], rf"\b{field}\b", name)
                    shown = set(re.findall(r'"fieldName": "(\w+)"', json.dumps(item["widget"]["spec"])))
                    self.assertEqual(shown, fields, item["widget"]["name"])
            self.assertEqual(used, set(queries), f"{name}: a query nobody sees")

    def test_every_number_says_whether_to_shorten_it(self):
        # Without "abbreviation" Databricks drops the whole format, the naira sign included
        for name in READERS:
            for kind, rest in re.findall(r'"type": "(number-(?:plain|currency))"((?:[^{}]|{[^{}]*})*)}', json.dumps(load(name))):
                self.assertIn('"abbreviation": ', rest, f"{name}: {kind}")

    def test_the_missing_file_warning_fits_beside_the_date(self):
        # About 5 characters fit per column of the 12, and the longest text is "15 Feb 2026 (incomplete)"
        for name in READERS:
            dashboard = load(name)
            sql = next("".join(d["queryLines"]) for d in dashboard["datasets"] if d["name"] == "freshness")
            self.assertIn("'d MMM yyyy'), if(is_complete, '', ' (incomplete)')", sql)
            box = next(i for i in dashboard["pages"][0]["layout"] if i["widget"]["name"].startswith("freshness"))
            self.assertGreaterEqual(box["position"]["width"], 5, name)

    def test_the_money_column_is_seen_without_scrolling(self):
        # A wide table hides its last columns, so the amount goes second, right after the name
        for name, widgets in {"dealer_fraud": ("flagged", "region"), "sim_box_fraud": ("candidates",)}.items():
            for item in load(name)["pages"][0]["layout"]:
                if item["widget"]["name"].startswith(widgets):
                    second = item["widget"]["spec"]["encodings"]["columns"][1]
                    self.assertEqual(second.get("format", {}).get("type"), "number-currency", item["widget"]["name"])

    def test_no_dashboard_lends_its_readers_an_administrators_rights(self):
        self.assertEqual(BUNDLE.count("embed_credentials: false"), len(READERS))
        self.assertNotIn("embed_credentials: true", BUNDLE)


if __name__ == "__main__":
    unittest.main()
