"""Starting a job by name: only a real success may end well. Offline."""
import contextlib
import io
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src", "orchestration"))
import run_job  # noqa: E402

JOB = {"job_id": 7, "settings": {"name": "daily"}}


def state(life, result=None):
    s = {"life_cycle_state": life} | ({"result_state": result} if result else {})
    return {"state": s, "tasks": [{"task_key": "bronze", "state": s}]}


class RunJobTest(unittest.TestCase):
    def start(self, answers, jobs=(JOB,)):
        answers = iter(answers)

        def ask(*args):
            if args[1] == "list":
                return list(jobs)
            if args[1] == "run-now":
                return {"run_id": 70}
            answer = next(answers)
            if isinstance(answer, Exception):
                raise answer
            return answer
        with contextlib.redirect_stdout(io.StringIO()):
            run_job.run("daily", ask, lambda _: None)

    def test_success(self):
        self.start([state("RUNNING"), state("TERMINATED", "SUCCESS")])

    def test_a_job_that_ends_in_failure_fails_here_too(self):
        for end in (state("TERMINATED", "FAILED"), state("TERMINATED", "TIMEDOUT"), state("INTERNAL_ERROR"), state("SKIPPED")):
            with self.assertRaises(SystemExit) as stop:
                self.start([end])
            self.assertEqual(stop.exception.code, 1)

    def test_a_dropped_connection_is_not_a_failure_but_a_long_one_is(self):
        self.start([RuntimeError("timeout")] * 9 + [state("TERMINATED", "SUCCESS")])
        with self.assertRaisesRegex(SystemExit, "Lost sight"):
            self.start([RuntimeError("timeout")] * 10)

    def test_a_job_that_is_missing_or_not_allowed(self):
        with self.assertRaisesRegex(SystemExit, "found 0"):
            self.start([], jobs=())


if __name__ == "__main__":
    unittest.main()
