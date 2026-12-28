"""Settings that are written in two places must agree."""
import os
import re
import subprocess
import sys
import unittest

ROOT = os.path.join(os.path.dirname(__file__), "..")


def read(path):
    with open(os.path.join(ROOT, path), encoding="utf-8") as f:
        return f.read()


class SettingsTest(unittest.TestCase):
    def test_exports_and_readiness_check_mean_the_same_yesterday(self):
        nightly = re.search(r"KAELO_DAYS_BEHIND: .*'(\d+)'", read(".github/workflows/nightly.yml"))[1]
        bundle = re.search(r'days_behind:\n(?:    .*\n)*?    default: "(\d+)"', read("databricks.yml"))[1]
        self.assertEqual(nightly, bundle)

    def test_the_checks_refuse_any_other_catalog(self):
        # Whoever may start the daily job can choose this value, and it ends up in SQL.
        for script in ("src/silver/check_silver.py", "src/gold/check_gold.py", "src/gold/check_readiness.py", "src/governance/access.py"):
            done = subprocess.run([sys.executable, os.path.join(ROOT, script), "--catalog", "x.y WHERE 1=1 --"], capture_output=True, text=True)
            self.assertIn("must be kaelo_dev or kaelo_prod", done.stderr, script)


if __name__ == "__main__":
    unittest.main()
