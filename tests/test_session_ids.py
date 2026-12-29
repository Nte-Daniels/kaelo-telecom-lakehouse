"""Silver tells the two session ID formats apart, and labels anything else instead of guessing."""
import os
import re
import sys
import unittest

ROOT = os.path.join(os.path.dirname(__file__), "..")
sys.path.insert(0, os.path.join(ROOT, "src", "data_generation"))
import add_old_session_ids as old  # noqa: E402

with open(os.path.join(ROOT, "src", "silver", "silver_pipeline.py"), encoding="utf-8") as f:
    FORMATS = {label: pattern for pattern, label in
               re.findall(r'col\("session_id"\)\.rlike\(r?"([^"]+)"\), "(\w+)"\)', f.read())}


def label(session_id):
    return [name for name, pattern in FORMATS.items() if re.search(pattern, session_id)]


class SessionIdTest(unittest.TestCase):
    def test_each_format_has_its_own_label(self):
        self.assertEqual(label("SES00D233511B9F"), ["CURRENT"])
        self.assertEqual(label(old.old_id("NCON", 411)), ["PRE_2024"])

    def test_anything_else_is_not_guessed_at(self):
        for unknown in ("", "SES123", "ses00d233511b9f", "NCON-20260214-411", "NCON-20260214-0004110", "X-20260214-000411"):
            self.assertEqual(label(unknown), [], unknown)


if __name__ == "__main__":
    unittest.main()
