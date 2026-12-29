"""
Checks the Gold tables in Databricks against Silver and docs/GOLD_DESIGN.md.

  python src/gold/check_gold.py

Read-only. Needs the Databricks CLI to be logged in. Prints PASS or FAIL with
the measured value and exits 1 on any failure. check_silver.py traces Silver
back to Bronze; this traces Gold back to Silver.
"""
import inspect
import os
import sys

# Databricks jobs don't define __file__, so ask the running code where it is.
HERE = os.path.dirname(os.path.abspath(inspect.currentframe().f_code.co_filename))
sys.path.insert(0, os.path.join(HERE, "..", "silver"))
from check_silver import CATALOG, EQUAL, S, run_checks  # noqa: E402

G = f"{CATALOG}.gold"
KEYS = {
    "unbilled_usage": "event_date, segment, state_code, lga, event_type",
    "unbilled_segments": "segment, tariff_plan_id, state_code",
    "sim_box_candidates": "subscriber_id, event_date",
    "sim_box_daily": "event_date",
    "dormant_sims": "activation_id",
    "dealer_risk": "dealer_id",
    "leakage_daily": "loss_date, question",
}
R = f"{S}.billing_reconciliation"
LAST_DAY = f"(SELECT max(event_date) FROM {S}.network_events)"

CHECKS = [
    (f"{table}: one row per key, no key missing",
     f"""SELECT count(*), count(DISTINCT {key}) FROM {G}.{table}""", EQUAL)  # DISTINCT leaves out rows with a NULL in the key
    for table, key in KEYS.items()
] + [
    ("privacy: columns named like a phone number, hash or name",
     f"""SELECT count(*) FROM {CATALOG}.information_schema.columns WHERE table_schema = 'gold'
        AND (column_name RLIKE 'msisdn|hash|phone|imei|label' OR column_name RLIKE '(dealer|subscriber|customer|first|last)_name')""", ["0"]),
    ("privacy: phone numbers or hashes in any value",
     "SELECT sum(n) FROM (" + " UNION ALL ".join(f"""SELECT count(*) AS n FROM {G}.{table} t WHERE to_json(struct(t.*))
         RLIKE '\"([+]?234|0)[789][01][0-9]{{8}}\"|[0-9a-f]{{64}}'""" for table in KEYS) + ")", ["0"]),
    ("privacy: dealer names in any value",
     f"""SELECT count(*) FROM (SELECT to_json(struct(t.*)) AS j FROM {G}.dealer_risk t UNION ALL
         SELECT to_json(struct(t.*)) FROM {G}.dormant_sims t) JOIN (SELECT DISTINCT dealer_name FROM {S}.dealers)
         ON contains(j, dealer_name)""", ["0"]),
    ("Q1: events per status equal Silver",
     f"""SELECT sum(billable_event_count) = (SELECT count(*) FROM {R}),
         sum(billed_event_count) = (SELECT count(*) FROM {R} WHERE status = 'BILLED'),
         sum(credited_event_count) = (SELECT count(*) FROM {R} WHERE status = 'CREDITED'),
         sum(unbilled_event_count) = (SELECT count(*) FROM {R} WHERE status = 'UNBILLED'),
         sum(pending_event_count) = (SELECT count(*) FROM {R} WHERE status = 'PENDING') FROM {G}.unbilled_usage""", ["true"] * 5),
    ("Q1: amounts equal Silver",
     f"""SELECT sum(expected_amount_ngn) = (SELECT sum(expected_amount_ngn) FROM {R}),
         sum(billed_amount_ngn) = (SELECT sum(billed_amount_ngn) FROM {R}),
         sum(credited_amount_ngn) = (SELECT sum(credited_amount_ngn) FROM {R}),
         sum(unbilled_amount_ngn) = (SELECT sum(expected_amount_ngn) FROM {R} WHERE status = 'UNBILLED')
         FROM {G}.unbilled_usage""", ["true"] * 4),
    ("Q1: segments cover exactly the last 30 days, and rank without gaps",
     f"""SELECT sum(unbilled_event_count) = (SELECT count(*) FROM {R} WHERE status = 'UNBILLED' AND event_date > date_sub({LAST_DAY}, 30)),
         sum(unbilled_amount_ngn) = (SELECT sum(expected_amount_ngn) FROM {R} WHERE status = 'UNBILLED'
             AND event_date > date_sub({LAST_DAY}, 30)),
         max(volume_rank) = count(*), min(window_end_date) = {LAST_DAY} FROM {G}.unbilled_segments""", ["true"] * 4),
    ("Q1: segments ranked below one with fewer events",
     f"""SELECT count(*) FROM {G}.unbilled_segments a JOIN {G}.unbilled_segments b
         ON b.volume_rank = a.volume_rank + 1 AND b.unbilled_event_count > a.unbilled_event_count""", ["0"]),
    ("Q2: candidates and loss equal Silver",
     f"""SELECT count(*) = (SELECT count_if(is_suspected_sim_box) FROM {S}.sim_daily_activity),
         sum(loss_ngn) = (SELECT sum(revenue_impact_ngn) FROM {S}.sim_daily_activity) FROM {G}.sim_box_candidates""", ["true"] * 2),
    ("Q2: candidates missing a location, segment or dealer",
     f"""SELECT count(*) FROM {G}.sim_box_candidates WHERE state_code IS NULL OR lga IS NULL OR segment IS NULL
         OR activating_dealer_id IS NULL""", ["0"]),
    ("Q2: every day is present, and daily counts and losses equal the candidates",
     f"""SELECT count(*) = datediff(max(event_date), min(event_date)) + 1, max(event_date) = {LAST_DAY},
         sum(active_candidate_count) = (SELECT count(*) FROM {G}.sim_box_candidates),
         sum(loss_ngn) = (SELECT sum(loss_ngn) FROM {G}.sim_box_candidates) FROM {G}.sim_box_daily""", ["true"] * 4),
    ("Q2: new candidates are the SIMs first flagged that day, straight from Silver",
     f"""SELECT count(*) FROM {G}.sim_box_daily d LEFT JOIN (SELECT first_day, count(*) AS n FROM
             (SELECT msisdn_hash, min(event_date) AS first_day FROM {S}.sim_daily_activity WHERE is_suspected_sim_box GROUP BY 1)
             GROUP BY 1) ON event_date = first_day
         WHERE event_date > (SELECT min(event_date) FROM {G}.sim_box_daily) AND new_candidate_count <> coalesce(n, 0)""", ["0"]),
    ("Q2: 7-day averages that differ when worked out with a join",
     f"""SELECT count(*) FROM (SELECT d.event_date, any_value(d.new_candidates_7d_average) AS shown,
             CASE WHEN count(p.new_candidate_count) = 7 THEN round(sum(p.new_candidate_count) / 7, 2) END AS worked_out
             FROM {G}.sim_box_daily d LEFT JOIN {G}.sim_box_daily p ON datediff(d.event_date, p.event_date) BETWEEN 1 AND 7
             GROUP BY 1) WHERE NOT shown <=> worked_out""", ["0"]),
    ("Q3: dormant SIMs and commission equal Silver",
     f"""SELECT count(*) = (SELECT count_if(is_judgeable AND is_dormant) FROM {S}.sim_dormancy),
         sum(commission_ngn) = (SELECT sum(commission_ngn) FROM {S}.sim_dormancy WHERE is_judgeable AND is_dormant)
         FROM {G}.dormant_sims""", ["true"] * 2),
    ("Q3: dealers cover every activation, and their dormant SIMs and commission equal the evidence",
     f"""SELECT sum(activated_sim_count) = (SELECT count(*) FROM {S}.sim_activations),
         sum(judged_sim_count + not_yet_judged_sim_count + left_unused_sim_count) = sum(activated_sim_count),
         sum(dormant_sim_count) = (SELECT count(*) FROM {G}.dormant_sims),
         sum(dormant_commission_ngn) = (SELECT sum(commission_ngn) FROM {G}.dormant_sims) FROM {G}.dealer_risk""", ["true"] * 4),
    ("Q3: dealers whose flag breaks the 30% rule, or without current details",
     f"""SELECT count(*) FROM {G}.dealer_risk WHERE NOT coalesce(is_flagged = (dormant_sim_count * 10 > judged_sim_count * 3)
         AND is_small_sample = (judged_sim_count < 5) AND dealer_state_code IS NOT NULL AND dealer_status IS NOT NULL, false)""", ["0"]),
    ("Q3: dormant SIMs without the dealer's terms on the activation date",
     f"""SELECT count(*) FROM {G}.dormant_sims g LEFT JOIN {S}.dealers d ON g.dealer_id = d.dealer_id
         AND g.activation_date >= d.valid_from AND (d.valid_to IS NULL OR g.activation_date < d.valid_to)
         WHERE NOT coalesce(dealer_tier_at_activation = d.commission_tier AND dealer_rate_at_activation = d.commission_rate, false)""", ["0"]),
    ("daily leakage: three questions for every day, and totals equal the other tables",
     f"""SELECT count(*) = 3 * (datediff(max(loss_date), min(loss_date)) + 1),
         sum(amount_ngn) FILTER (WHERE question = 'UNBILLED_USAGE') = (SELECT sum(unbilled_amount_ngn) FROM {G}.unbilled_usage),
         sum(amount_ngn) FILTER (WHERE question = 'SIM_BOX') = (SELECT sum(loss_ngn) FROM {G}.sim_box_candidates),
         sum(amount_ngn) FILTER (WHERE question = 'DEALER_COMMISSION') = (SELECT sum(dormant_commission_ngn) FROM {G}.dealer_risk)
         FROM {G}.leakage_daily""", ["true"] * 4),
    ("daily leakage: rolling totals that differ when worked out with a join",
     f"""SELECT count(*) FROM (SELECT a.question, a.loss_date, any_value(a.rolling_30d_amount_ngn) AS shown, sum(b.amount_ngn) AS worked_out
         FROM {G}.leakage_daily a JOIN {G}.leakage_daily b ON a.question = b.question
         AND datediff(a.loss_date, b.loss_date) BETWEEN 0 AND 29 GROUP BY 1, 2) WHERE NOT shown <=> worked_out""", ["0"]),
    ("daily leakage: days marked complete that have a held or missing file",
     f"""SELECT count(*) FROM {G}.leakage_daily LEFT JOIN (SELECT period_date, count_if(source = 'nos') AS n, count_if(source = 'brms') AS b
         FROM {S}.landing_audit WHERE status = 'ACCEPTED' GROUP BY 1) ON loss_date = period_date
         WHERE is_complete AND NOT coalesce(n = 24 AND (question <> 'UNBILLED_USAGE' OR b = 1), false)""", ["0"]),
]

# The generated data up to 12 February 2026. These days are closed.
UNTIL = "<= DATE'2026-02-12'"
BASELINE = [
    ("unbilled usage: events, amount, voice, data, SMS",
     f"""SELECT sum(unbilled_event_count), sum(unbilled_amount_ngn), sum(unbilled_event_count) FILTER (WHERE event_type = 'VOICE_CALL'),
         sum(unbilled_event_count) FILTER (WHERE event_type = 'DATA_SESSION'), sum(unbilled_event_count) FILTER (WHERE event_type = 'SMS')
         FROM {G}.unbilled_usage WHERE event_date {UNTIL}""", ["29881", "1937575.00", "11988", "11551", "6342"]),
    ("30-day rolling totals on 12 February: unbilled usage, dealer commission, and which has 30 full days",
     f"""SELECT max(rolling_30d_amount_ngn) FILTER (WHERE question = 'UNBILLED_USAGE'),
         max(rolling_30d_amount_ngn) FILTER (WHERE question = 'DEALER_COMMISSION'),
         bool_or(has_full_30_days) FILTER (WHERE question = 'UNBILLED_USAGE'),
         bool_or(has_full_30_days) FILTER (WHERE question = 'DEALER_COMMISSION')
         FROM {G}.leakage_daily WHERE loss_date = DATE'2026-02-12'""", ["1345366.24", "55662.00", "true", "false"]),
    ("SIM boxes: loss, fewest and most active in a day, new after 1 January",
     f"""SELECT sum(loss_ngn), min(active_candidate_count), max(active_candidate_count), sum(new_candidate_count)
         FROM {G}.sim_box_daily WHERE event_date {UNTIL}""", ["2016410.20", "5", "5", "0"]),
    ("dormant SIMs, dealers and commission",
     f"""SELECT count(*), count(DISTINCT dealer_id), sum(commission_ngn) FROM {G}.dormant_sims WHERE judged_date {UNTIL}""",
     ["84", "24", "55662.00"]),
    ("13 February: one new SIM box against an average of none, in Kano (simulate_day.py)",
     f"""SELECT any_value(active_candidate_count), any_value(new_candidate_count), any_value(new_candidates_7d_average) = 0,
         any_value(d.loss_ngn), max(CASE WHEN first_flagged_date = d.event_date THEN concat_ws(' ', subscriber_id, state_code) END)
         FROM {G}.sim_box_daily d JOIN {G}.sim_box_candidates c ON d.event_date = c.event_date
         WHERE d.event_date = DATE'2026-02-13'""", ["6", "1", "true", "57467.90", "SUB000043 KN"]),
    # simulate_day.py prints 3 kobo less: it rounds three half-kobo prices down, Silver uses exact decimals and rounds up.
    ("13 February: unbilled events and amount",
     f"""SELECT sum(unbilled_event_count), sum(unbilled_amount_ngn) FROM {G}.unbilled_usage
         WHERE event_date = DATE'2026-02-13'""", ["698", "43977.13"]),
]

if __name__ == "__main__":
    run_checks(CHECKS + [(f"baseline: {name}", sql, expected) for name, sql, expected in BASELINE])
