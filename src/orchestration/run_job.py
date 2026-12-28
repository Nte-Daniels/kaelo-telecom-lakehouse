"""
Start a Databricks job by name, wait for it, and exit 1 unless it succeeded.

  python src/orchestration/run_job.py kaelo_daily_prod

For the nightly run. `databricks bundle run` reads the deployment files of whoever deployed, which the nightly identity can't
open. `databricks jobs run-now` waits too, but it doesn't promise a failing exit code when the job fails.
"""
import json
import subprocess
import sys
import time

DONE = ("TERMINATED", "SKIPPED", "INTERNAL_ERROR")


def databricks(*args):
    done = subprocess.run(["databricks", *args, "-o", "json"], capture_output=True, text=True, encoding="utf-8")
    if done.returncode:
        raise RuntimeError(done.stderr.strip())
    return json.loads(done.stdout)


def run(name, ask=databricks, wait=time.sleep):
    jobs = [j for j in ask("jobs", "list", "--name", name) if j["settings"]["name"] == name]
    if len(jobs) != 1:
        sys.exit(f"Expected one job called {name} that this identity may see, found {len(jobs)}")
    run_id = str(ask("jobs", "run-now", str(jobs[0]["job_id"]), "--no-wait")["run_id"])
    print(f"Started {name}, run {run_id}", flush=True)
    seen, errors = {}, 0
    while True:
        try:
            state, errors = ask("jobs", "get-run", run_id), 0
        except RuntimeError as error:  # a dropped connection doesn't stop the job, so keep looking for a while
            errors += 1
            if errors == 10:
                sys.exit(f"Lost sight of run {run_id}: {error}")
            wait(15)
            continue
        for task in state.get("tasks", []):
            now = task["state"].get("result_state") or task["state"]["life_cycle_state"]
            if seen.get(task["task_key"]) != now:
                seen[task["task_key"]] = now
                print(f"  {task['task_key']}: {now}", flush=True)
        if state["state"]["life_cycle_state"] in DONE:
            break
        wait(10)
    result = state["state"].get("result_state") or state["state"]["life_cycle_state"]
    print(f"{name}: {result} {state['state'].get('state_message', '')}".rstrip())
    if result != "SUCCESS":
        sys.exit(1)


if __name__ == "__main__":
    run(sys.argv[1])
