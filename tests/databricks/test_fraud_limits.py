"""
Every fraud limit just under, exactly on and just over. Runs the real Silver and Gold functions on made-up calls and SIMs.
Needs the Databricks CLI logged in. Reads no tables and writes none.

The expected answers come from the business rules in words, never from the pipeline code: a rule that was
misread once would otherwise be misread here too.
"""
import base64
import json
import os
import re
import time
import unittest
from datetime import datetime, timedelta

from test_landing_audit import PIPELINE, cli

HERE = os.path.dirname(os.path.abspath(__file__))
GOLD = os.path.join(HERE, "..", "..", "src", "gold", "gold_pipeline.py")
FOLDER = "/Workspace/Shared/kaelo_limit_test"
SECONDS = 10  # length of every made-up call


def calls(sim, made, received, hours, close, gap=60):
    """One SIM's calls on one day, spread over so many clock hours. `close` of them start `gap` seconds after the last one ended."""
    total, rows, clock = made + received, [], None
    assert close <= total - hours, "the first call of an hour is never close to the one before"
    for i in range(total):
        hour = i * hours // total
        if i == 0 or hour != (i - 1) * hours // total:
            clock, pause = datetime(2026, 1, 1, hour), 0
        else:
            pause = gap if close > 0 else 61
            close -= 1
        clock += timedelta(seconds=pause)
        rows.append(f"('{sim}', '{sim}', DATE'2026-01-01', 'VOICE_CALL', '{sim}-{i:04}', TIMESTAMP_NTZ'{clock}', {SECONDS}, "
                    f"'{'MO' if i < made else 'MT'}', 'LA', 'Ikeja')")
        clock += timedelta(seconds=SECONDS)
    assert close <= 0
    return rows


# SIM: (calls made, calls received, clock hours, back-to-back calls[, seconds between them])
# then what it must give: over 200 made, under 5% received, tight, over 20 hours
YES, NO = True, False
DAYS = {
    "200 made":                       ((200, 0, 21, 170), (NO, YES, YES, YES)),
    "201 made":                       ((201, 0, 21, 170), (YES, YES, YES, YES)),
    "195 made and 8 received":        ((195, 8, 21, 170), (NO, YES, YES, YES)),  # 203 calls, but only 195 were made
    "200 made and 100 received":      ((200, 100, 21, 240), (NO, NO, YES, YES)),
    "exactly 5% received":            ((209, 11, 21, 180), (YES, NO, YES, YES)),
    "just under 5% received":         ((210, 11, 21, 180), (YES, YES, YES, YES)),
    "20 hours":                       ((201, 0, 20, 170), (YES, YES, YES, NO)),
    "21 hours":                       ((201, 0, 21, 170), (YES, YES, YES, YES)),
    "exactly 80% back to back":       ((205, 0, 21, 164), (YES, YES, YES, YES)),  # 80% and 60 seconds are our own numbers
    "just under 80% back to back":    ((205, 0, 21, 163), (YES, YES, NO, YES)),
    "61 seconds between calls":       ((201, 0, 21, 170, 61), (YES, YES, NO, YES)),
    "a busy office":                  ((240, 160, 13, 80), (YES, NO, NO, NO)),
}

# SIM: (activated, what happened: (day, kind)), then (can be judged, dormant). Network data covers 1 January to 1 February.
SIMS = {
    "never used":                 ("2026-01-01", None, (YES, YES)),
    "used on the first day":      ("2026-01-01", ("2026-01-01", "VOICE_CALL", "MO"), (YES, NO)),
    "first used 30 days later":   ("2026-01-01", ("2026-01-31", "VOICE_CALL", "MO"), (YES, NO)),
    "first used 31 days later":   ("2026-01-01", ("2026-02-01", "VOICE_CALL", "MO"), (YES, YES)),
    "sent an SMS":                ("2026-01-01", ("2026-01-10", "SMS", "MO"), (YES, NO)),
    "used data":                  ("2026-01-01", ("2026-01-10", "DATA_SESSION", "MO"), (YES, NO)),
    "was only called":            ("2026-01-01", ("2026-01-10", "VOICE_CALL", "MT"), (YES, YES)),
    "only got an SMS":            ("2026-01-01", ("2026-01-10", "SMS", "MT"), (YES, YES)),
    "was only topped up":         ("2026-01-01", ("2026-01-10", "TOP_UP", None), (YES, YES)),
    "30 days end today":          ("2026-01-02", None, (YES, YES)),
    "30 days end tomorrow":       ("2026-01-03", None, (NO, None)),
}
# Dealer: (dormant SIMs, used SIMs, SIMs too new to judge), flagged. Over 30% of the SIMs that can be judged.
DEALERS = {
    "exactly 30%, 3 of 10":    ((3, 7, 0), NO),
    "exactly 30%, 9 of 30":    ((9, 21, 0), NO),
    "just over, 31 of 100":    ((31, 69, 0), YES),
    "just over, 4 of 13":      ((4, 9, 0), YES),
    "4 of 10 and 5 too new":   ((4, 6, 5), YES),  # 4 of all 15 would be 27%
    "nobody can be judged":    ((0, 0, 3), NO),
}
COMMISSION = 500


def table(columns, rows, select="*"):
    return {"columns": columns, "rows": ", ".join(rows), "select": select}


def made_up_tables():
    events = [row for sim, (shape, _) in DAYS.items() for row in calls(sim, *shape)]
    activations, top_ups = [], ["(CAST(NULL AS STRING), DATE'2026-01-01', false)"]

    def activate(sim, dealer, day):
        activations.append(f"('{sim}', '{sim}', '{dealer}', 'LA', 'Ikeja', 'NEW', DATE'{day}', CAST({COMMISSION} AS DECIMAL(12,2)), 'x.csv')")

    def use(sim, day, kind, direction):
        if kind == "TOP_UP":
            top_ups.append(f"('{sim}', DATE'{day}', false)")
        else:  # its own number, so these events never mix with the SIM box days above
            events.append(f"('{sim}', 'q3 {sim}', DATE'{day}', '{kind}', 'q3 {sim}', TIMESTAMP_NTZ'{day} 12:00:00', 10, '{direction}', 'LA', 'Ikeja')")

    for sim, (day, happened, _) in SIMS.items():
        activate(sim, "SINGLE", day)
        if happened:
            use(sim, *happened)
    for dealer, ((dormant, used, too_new), _) in DEALERS.items():
        for i in range(dormant + used + too_new):
            sim = f"{dealer} #{i}"
            activate(sim, dealer, "2026-01-01" if i < dormant + used else "2026-01-20")
            if dormant <= i < dormant + used:
                use(sim, "2026-01-05", "VOICE_CALL", "MO")
    known = [f"('{row.split(chr(39))[1]}')" for row in activations]
    dealers = [f"('{d}', 'LA', 'Ikeja', 'RETAIL', 'ACTIVE', 'GOLD', true)" for d in ["SINGLE", *DEALERS]]
    return {
        "network_events": table("subscriber_id, msisdn_hash, event_date, event_type, session_id, event_start_ts, duration_seconds, "
                                "call_direction, state_code, lga", events),
        "recharge_events": table("subscriber_id, event_date, is_reversed", top_ups),
        "landing_audit": table("hour", [f"({hour})" for hour in range(24)], "explode(sequence(DATE'2026-01-01', DATE'2026-02-01')) AS period_date, 'nos' AS source, 'ACCEPTED' AS status"),
        "subscriber_history": table("subscriber_id", known),
        "sim_activations": table("activation_id, subscriber_id, dealer_id, state_code, lga, sim_type, activation_date, commission_ngn, _source_file_name", activations),
        "port_events": table("subscriber_id, direction, status, completed_date", ["('nobody', 'OUT', 'COMPLETED', DATE'2026-01-01')"]),
        "made_up.silver.dealers": table("dealer_id, state_code, lga, dealer_type, status, commission_tier, is_current", dealers),
    }


def run():
    def upload(name, text):
        cli_post("/api/2.0/workspace/import", {"path": f"{FOLDER}/{name}", "format": "AUTO", "overwrite": True,
                                               "content": base64.b64encode(text.encode()).decode()})

    def cli_post(path, body):
        # Through a file: the made-up tables are longer than a command line may be.
        body_file = os.path.join(HERE, ".limit_test.json")
        try:
            with open(body_file, "w", encoding="utf-8") as f:
                json.dump(body, f)
            return cli("api", "post", path, "--json", f"@{body_file}")
        finally:
            os.remove(body_file)

    def text(path):
        with open(path, encoding="utf-8") as f:
            return f.read()

    given = {"tables": made_up_tables(), "silver": text(PIPELINE), "gold": text(GOLD),
             "day_columns": ["msisdn_hash", "is_high_volume", "is_low_incoming", "is_clustered", "is_always_on", "is_suspected_sim_box", "revenue_impact_ngn"],
             "sim_columns": ["activation_id", "is_judgeable", "is_dormant"],
             "dealer_columns": ["dealer_id", "is_flagged", "dormant_commission_ngn"]}
    cli_post("/api/2.0/workspace/mkdirs", {"path": FOLDER})
    try:
        upload("run_rules.py", text(os.path.join(HERE, "run_rules.py")))
        upload("given.json", json.dumps(given))
        started = cli_post("/api/2.1/jobs/runs/submit", {
            "run_name": "test fraud limits", "timeout_seconds": 900,
            "environments": [{"environment_key": "rules", "spec": {"environment_version": "4"}}],
            "tasks": [{"task_key": "rules", "environment_key": "rules",
                       "spark_python_task": {"python_file": f"{FOLDER}/run_rules.py", "parameters": [f"{FOLDER}/given.json"]}}]})["run_id"]
        while (state := cli("api", "get", f"/api/2.1/jobs/runs/get?run_id={started}"))["state"]["life_cycle_state"] not in (
                "TERMINATED", "INTERNAL_ERROR", "SKIPPED"):
            time.sleep(4)
        output = cli("api", "get", f"/api/2.1/jobs/runs/get-output?run_id={state['tasks'][0]['run_id']}")
    finally:
        cli_post("/api/2.0/workspace/delete", {"path": FOLDER, "recursive": True})
    found = re.search(r"^ANSWERS (.*)$", output.get("logs") or "", re.M)
    if not found:
        raise AssertionError(f"no answers: {output.get('error') or state['state']}\n{(output.get('error_trace') or '')[-1500:]}")
    return {name: {row[0]: row[1:] for row in rows} for name, rows in json.loads(found[1]).items()}


class FraudLimitsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.answers = run()

    def test_sim_box_signals(self):
        for sim, (_, signals) in DAYS.items():
            with self.subTest(sim):
                self.assertEqual(tuple(self.answers["days"][sim][:4]), signals)

    def test_a_sim_box_needs_all_four_signals(self):
        for sim, (_, signals) in DAYS.items():
            with self.subTest(sim):
                self.assertEqual(self.answers["days"][sim][4], NO if NO in signals else YES)

    def test_loss_is_42_naira_a_minute_on_calls_made(self):
        for sim, ((made, *_), signals) in DAYS.items():
            with self.subTest(sim):
                self.assertEqual(float(self.answers["days"][sim][5]), 0 if NO in signals else round(made * SECONDS / 60 * (50 - 8), 2))

    def test_dormant_sims(self):
        for sim, (_, _, judged) in SIMS.items():
            with self.subTest(sim):
                self.assertEqual(tuple(self.answers["sims"][sim]), judged)

    def test_flagged_dealers_and_their_commission(self):
        for dealer, ((dormant, _, _), flagged) in DEALERS.items():
            with self.subTest(dealer):
                self.assertEqual(self.answers["dealers"][dealer][0], flagged)
                self.assertEqual(float(self.answers["dealers"][dealer][1]), dormant * COMMISSION)


if __name__ == "__main__":
    unittest.main()
