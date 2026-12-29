"""The job that starts the night, against a pretend GitHub."""
import contextlib
import io
import os
import re
import sys
import unittest
import urllib.error

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src", "orchestration"))
from start_nightly import start  # noqa: E402

STARTED = {"workflow_run_id": 7, "html_url": "https://github.com/x/7"}


def http(code):
    return urllib.error.HTTPError("url", code, "", {}, None)


class StartNightlyTest(unittest.TestCase):
    def run_against(self, *answers):
        """Gives the answers one by one, and the last one from then on. Returns (error message or None, calls)."""
        calls, answers = [], list(answers)

        def send(token, method, url, body):
            calls.append((method, url, body))
            answer = answers.pop(0) if len(answers) > 1 else answers[0]
            if isinstance(answer, Exception):
                raise answer
            return answer
        with contextlib.redirect_stdout(io.StringIO()):
            try:
                start("secret-token", send, lambda seconds: None)
                return None, calls
            except SystemExit as stop:
                return stop.code, calls

    def test_waits_until_the_run_begins(self):
        error, calls = self.run_against(STARTED, {"status": "queued"}, {"status": "in_progress"})
        self.assertIsNone(error)
        self.assertEqual([c[0] for c in calls], ["POST", "GET", "GET"])
        self.assertEqual(calls[0][2], {"ref": "master", "inputs": {"only_if_needed": "true"}})
        self.assertTrue(calls[2][1].endswith("/runs/7"))

    def test_a_run_that_never_begins_is_an_error(self):
        self.assertIn("hasn't begun", self.run_against(STARTED, {"status": "queued"})[0])

    def test_tries_again_when_github_is_busy(self):
        error, calls = self.run_against(http(503), urllib.error.URLError("no route"), STARTED, {"status": "completed"})
        self.assertIsNone(error)
        self.assertEqual(len(calls), 4)

    def test_gives_up_when_github_stays_down(self):
        self.assertIn("Gave up", self.run_against(http(503))[0])

    def test_a_refused_token_stops_at_once_and_is_never_shown(self):
        error, calls = self.run_against(http(401))
        self.assertIn("refused the token", error)
        self.assertNotIn("secret-token", error)
        self.assertEqual(len(calls), 1)

    def test_a_second_start_can_still_save_the_night(self):
        """Databricks skips a start while the last one is still going, and a start needs time before the 05:00 check."""
        with open(os.path.join(os.path.dirname(__file__), "..", "databricks.yml"), encoding="utf-8") as f:
            job = f.read().split("        kaelo_start_nightly:\n")[1]
        minute, hours = re.search(r'quartz_cron_expression: "0 (\d+) ([\d,]+) \* \* \?"', job).groups()
        starts = [int(hour) * 60 + int(minute) for hour in hours.split(",")]
        longest = int(re.search(r"timeout_seconds: (\d+)", job)[1]) / 60
        self.assertGreaterEqual(len(starts), 2)
        self.assertTrue(all(later - earlier > longest for earlier, later in zip(starts, starts[1:])))
        self.assertLessEqual(starts[-1], 4 * 60)


if __name__ == "__main__":
    unittest.main()
