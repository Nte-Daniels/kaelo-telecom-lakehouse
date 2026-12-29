"""
Runs the real tower history statement from silver_pipeline.py on made-up monthly lists.
Needs the Databricks CLI logged in. Reads no tables and writes none.
"""
import json
import unittest

from test_landing_audit import cli, pipeline_constant

# list date, cell, state, LGA
LISTS = [
    ("2026-01-01", "SAME", "LA", "Ikeja"), ("2026-02-01", "SAME", "LA", "Ikeja"), ("2026-03-01", "SAME", "LA", "Ikeja"),
    ("2026-01-01", "MOVED", "LA", "Ikeja"), ("2026-02-01", "MOVED", "LA", "Surulere"), ("2026-03-01", "MOVED", "LA", "Surulere"),
    ("2026-02-01", "NEW", "KT", "Daura"), ("2026-03-01", "NEW", "KT", "Daura"),
    ("2026-01-01", "CLOSED", "OY", "North LGA"),
    ("2026-01-01", "RETURNED", "OY", "North LGA"), ("2026-03-01", "RETURNED", "OY", "North LGA"),
    ("2026-01-01", "TWICE", "LA", "Ikeja"), ("2026-01-01", "TWICE", "LA", "Surulere"),
    ("2026-02-01", "TWICE", "LA", "Ikeja"), ("2026-03-01", "TWICE", "LA", "Ikeja"),
]
EXPECTED = [  # cell, LGA, from, until, current
    ["CLOSED", "North LGA", "1900-01-01", "2026-02-01", "false"],
    ["MOVED", "Ikeja", "1900-01-01", "2026-02-01", "false"],
    ["MOVED", "Surulere", "2026-02-01", None, "true"],
    ["NEW", "Daura", "1900-01-01", None, "true"],  # a tower may start work before the next list names it
    ["RETURNED", "North LGA", "1900-01-01", "2026-02-01", "false"],
    ["RETURNED", "North LGA", "2026-03-01", None, "true"],
    ["SAME", "Ikeja", "1900-01-01", None, "true"],
    ["TWICE", "Ikeja", "1900-01-01", None, "true"],  # listed twice by mistake: still one location, or its calls would double
]


class CellHistoryTest(unittest.TestCase):
    def test_every_scenario(self):
        rows = ", ".join(f"(DATE'{day}', '{cell}', '{state}', 'x', '{lga}', '{day}.csv')" for day, cell, state, lga in LISTS)
        lists = f"(SELECT * FROM VALUES {rows} AS t(list_date, cell_id, state_code, state_name, lga, _source_file_name))"
        body = {"warehouse_id": cli("warehouses", "list", "-o", "json")[0]["id"], "wait_timeout": "50s", "on_wait_timeout": "CANCEL",
                "statement": "SELECT cell_id, lga, valid_from, valid_to, is_current FROM "
                             f"({pipeline_constant('CELL_HISTORY_SQL').format(lists=lists)}) ORDER BY 1, 3"}
        reply = cli("api", "post", "/api/2.0/sql/statements", "--json", json.dumps(body))
        self.assertEqual(reply["status"]["state"], "SUCCEEDED", reply["status"])
        self.assertEqual(reply["result"]["data_array"], EXPECTED)


if __name__ == "__main__":
    unittest.main()
