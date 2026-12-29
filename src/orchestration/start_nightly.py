"""
Starts the nightly run on GitHub, and makes sure that it really began.

Runs in Databricks at 02:20 Lagos time (job kaelo_start_nightly), and again at 03:20 as the backup: that run
stops at once if the night is already done, and repeats it if not. GitHub's own timer started its first
night at least 4 hours 47 minutes late, and the figures are due at 06:00. The exports still run on GitHub, so
the phone number key stays out of Databricks. All this job holds is a GitHub token limited to
Actions in this one repo, in the secret kaelo/github_actions_token.

Exits 1 if the run didn't begin, which sends the alert. Whether it then succeeds is not checked
here: GitHub emails about a failed run, and kaelo_readiness checks the figures at 05:00.
"""
import json
import sys
import time
import urllib.error
import urllib.request

REPO = "Nte-Daniels/kaelo-revenue-assurance-lakehouse"
API = f"https://api.github.com/repos/{REPO}/actions"
ATTEMPTS = 4
WAIT_MINUTES = 20  # a run that is still going, or a deployment, makes this one queue


def request(token, method, url, body=None):
    call = urllib.request.Request(url, method=method, data=json.dumps(body).encode() if body else None, headers={
        "Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2026-03-10"})
    with urllib.request.urlopen(call, timeout=30) as reply:
        return json.load(reply)


def call_github(token, method, url, body=None, send=request, sleep=time.sleep):
    """Tries again when GitHub is busy or can't be reached. Sending the start twice is safe: the second run sees there is nothing to do."""
    for attempt in range(1, ATTEMPTS + 1):
        try:
            return send(token, method, url, body)
        except urllib.error.HTTPError as error:
            if error.code in (401, 403, 404):
                sys.exit(f"GitHub refused the token ({error.code}). Has it expired, or lost access to Actions in {REPO}?")
            problem = f"GitHub answered {error.code}"
        except OSError as error:  # no connection, or no answer in time
            problem = f"GitHub can't be reached: {error}"
        print(f"Attempt {attempt} of {ATTEMPTS}: {problem}")
        if attempt < ATTEMPTS:
            sleep(30 * attempt)
    sys.exit(f"Gave up after {ATTEMPTS} attempts. {problem}")


def start(token, send=request, sleep=time.sleep):
    run = call_github(token, "POST", f"{API}/workflows/nightly.yml/dispatches",
                      {"ref": "master", "inputs": {"only_if_needed": "true"}}, send, sleep)
    print(f"Asked GitHub to start {run['html_url']}")
    for _ in range(WAIT_MINUTES * 4):
        state = call_github(token, "GET", f"{API}/runs/{run['workflow_run_id']}", None, send, sleep)
        if state["status"] in ("in_progress", "completed"):
            print(f"It began: {state['status']} {state.get('conclusion') or ''}")
            return
        sleep(15)
    sys.exit(f"The run was accepted but hasn't begun after {WAIT_MINUTES} minutes (status: {state['status']})")


if __name__ == "__main__":
    from databricks.sdk.runtime import dbutils
    start(dbutils.secrets.get("kaelo", "github_actions_token"))
