"""Settings that are written in two places must agree."""
import os
import re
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


if __name__ == "__main__":
    unittest.main()
