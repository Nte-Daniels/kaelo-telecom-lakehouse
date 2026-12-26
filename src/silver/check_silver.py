"""
Checks the Silver tables in Databricks against docs/SILVER_DESIGN.md.

  python src/silver/check_silver.py

Read-only. Needs the Databricks CLI to be logged in. Prints PASS or FAIL with
the measured value and exits 1 on any failure.
"""
import json
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor

B, S = "kaelo_dev.bronze", "kaelo_dev.silver"

# name, SQL returning one row, expected row (values compared as text)
CHECKS = [
    ("landing_audit: all 1,072 files accepted, none held, counts equal to the sources",
     f"""SELECT count(*), count_if(status = 'ACCEPTED'), count_if(status = 'HELD'),
         count_if(expected_count = actual_count) FROM {S}.landing_audit""", ["1072", "1072", "0", "1072"]),
    ("subscribers: 1,000 rows, one per ID and per number",
     f"SELECT count(*), count(DISTINCT subscriber_id), count(DISTINCT msisdn_hash) FROM {S}.subscribers",
     ["1000", "1000", "1000"]),
    ("subscribers: 20 duplicated numbers resolved, all 1,020 records accounted for",
     f"SELECT count_if(crm_record_count > 1), sum(crm_record_count) FROM {S}.subscribers", ["20", "1020"]),
    ("subscribers: the kept record is never older than one it replaced",
     f"""SELECT count(*) FROM {S}.subscribers s JOIN {B}.crm_subscribers_raw r
         ON s.msisdn_hash = sha2(r.MSISDN__c, 256) WHERE r.Activation_Date__c > string(s.activation_date)""", ["0"]),
    ("subscribers: no raw phone number in any column",
     f"SELECT count(*) FROM {S}.subscribers s WHERE to_json(struct(s.*)) RLIKE '\"0[789][01][0-9]{{8}}\"'", ["0"]),
    ("subscribers: every network and recharge number matches exactly one subscriber",
     f"""SELECT count(*), count(s.subscriber_id) FROM
         (SELECT msisdn_hash FROM {B}.network_events_raw UNION ALL SELECT msisdn_hash FROM {B}.recharge_events_raw) e
         LEFT JOIN {S}.subscribers s USING (msisdn_hash)""", ["697000", "697000"]),
    ("sim_activations: 500 rows, one per ID, typed",
     f"SELECT count(*), count(DISTINCT activation_id), count(activated_at), count(commission_ngn) FROM {S}.sim_activations",
     ["500", "500", "500", "500"]),
    ("sim_activations: dates and commission unchanged from Bronze",
     f"""SELECT count(*) FROM {S}.sim_activations a JOIN {B}.crm_activations_raw r
         ON a.activation_id = r.Name AND a._source_file_name = r._source_file_name
         WHERE string(a.activation_date) = substr(r.Activation_Timestamp__c, 1, 10)
         AND a.commission_ngn = double(r.Activation_Commission_NGN__c)""", ["500"]),
    ("cell_towers: 9,000 rows, one per cell",
     f"SELECT count(*), count(DISTINCT cell_id) FROM {S}.cell_towers", ["9000", "9000"]),
    ("tariff_rates: one rate for each of 15 plan and service pairs",
     f"SELECT count(*), count(DISTINCT tariff_plan_id, service_type), count(rate_ngn) FROM {S}.tariff_rates",
     ["15", "15", "15"]),
    ("tariff_rates: every subscriber plan has all three services",
     f"""SELECT count(*) FROM (SELECT s.subscriber_id FROM {S}.subscribers s LEFT JOIN {S}.tariff_rates t
         USING (tariff_plan_id) GROUP BY 1 HAVING count(t.rate_ngn) <> 3)""", ["0"]),
    ("network_events: 492,000 rows, one per session, 355,434 billable",
     f"SELECT count(*), count(DISTINCT session_id), count_if(is_billable) FROM {S}.network_events",
     ["492000", "492000", "355434"]),
    ("network_events: times and quantities unchanged from Bronze",
     f"""SELECT count(*) FROM {S}.network_events e JOIN {B}.network_events_raw r USING (session_id)
         WHERE string(e.event_start_ts) = replace(r.event_start_ts, 'T', ' ') AND string(e.event_date) = r.event_date
         AND e.duration_seconds <=> int(r.duration_seconds)
         AND e.data_volume_kb <=> cast(r.data_volume_kb AS DECIMAL(18,3))""", ["492000"]),
    ("network_events: subscriber, location, direction, time or quantity missing or wrong",
     f"""SELECT count(*) FROM {S}.network_events WHERE NOT coalesce(cdr_id IS NOT NULL AND subscriber_id IS NOT NULL
         AND lga IS NOT NULL AND source_state_code = state_code AND is_billable IS NOT NULL
         AND event_date = to_date(event_start_ts) AND session_id_format = 'CURRENT'
         AND (event_type <> 'VOICE_CALL' OR duration_seconds >= 0)
         AND (event_type <> 'DATA_SESSION' OR data_volume_kb >= 0), false)""", ["0"]),
    ("network_events: the SIM box answer is not in it",
     """SELECT count(*) FROM kaelo_dev.information_schema.columns
        WHERE table_schema = 'silver' AND table_name = 'network_events' AND column_name LIKE '%sim_box%'""", ["0"]),
    ("recharge_events: 205,000 rows, one per event",
     f"SELECT count(*), count(DISTINCT event_id) FROM {S}.recharge_events", ["205000", "205000"]),
    ("recharge_events: times and amounts unchanged from Bronze",
     f"""SELECT count(*) FROM {S}.recharge_events e JOIN {B}.recharge_events_raw r USING (event_id)
         WHERE string(e.event_ts) = replace(r.event_ts, 'T', ' ') AND e.amount_ngn = double(r.amount_ngn)""", ["205000"]),
    ("recharge_events: subscriber, location, time or amount missing or wrong",
     f"""SELECT count(*) FROM {S}.recharge_events WHERE NOT coalesce(subscriber_id IS NOT NULL AND lga IS NOT NULL
         AND source_state_code = state_code AND event_date = to_date(event_ts) AND amount_ngn >= 0, false)""", ["0"]),
    ("billing_records: 326,911 rows, one per invoice line and per CDR",
     f"SELECT count(*), count(DISTINCT invoice_line_id), count(DISTINCT cdr_id) FROM {S}.billing_records",
     ["326911", "326911", "326911"]),
    ("billing_records: amounts and dates unchanged from Bronze",
     f"""SELECT count(*) FROM {S}.billing_records b JOIN {B}.brms_billing_raw r USING (invoice_line_id)
         WHERE b.rated_amount_ngn = cast(r.rated_amount_ngn AS DECIMAL(12,2)) AND b.rated_amount_ngn >= 0
         AND string(b.billing_date) = r.billing_date""", ["326911"]),
    ("billing_records: every bill belongs to a billable event of the same subscriber and service",
     f"""SELECT count(*) FROM {S}.billing_records b JOIN {S}.network_events e USING (cdr_id)
         WHERE e.is_billable AND e.msisdn_hash = b.msisdn_hash AND e.event_type = b.service_type""", ["326911"]),
    ("Q1: every billable event appears once: billed, unbilled, pending",
     f"""SELECT count(*), count(DISTINCT session_id), count_if(status = 'BILLED'), count_if(status = 'UNBILLED'),
         count_if(status = 'PENDING') FROM {S}.billing_reconciliation""",
     ["355434", "355434", "326911", "28523", "0"]),
    ("Q1: leakage is within 1 naira of the generator's 1,851,427",
     f"""SELECT abs(sum(expected_amount_ngn) - 1851427) <= 1 FROM {S}.billing_reconciliation
         WHERE status = 'UNBILLED'""", ["true"]),
    ("Q1: the same unbilled events are found straight from Bronze, without Silver",
     f"""SELECT count(*), count(q.session_id) FROM (SELECT session_id FROM {B}.network_events_raw e
         LEFT ANTI JOIN {B}.brms_billing_raw b ON e.cdr_id = b.cdr_id WHERE e.call_direction = 'MO') r
         FULL JOIN (SELECT session_id FROM {S}.billing_reconciliation WHERE status = 'UNBILLED') q USING (session_id)""",
     ["28523", "28523"]),
    ("Q1: missing subscriber, location or price, or more than one bill",
     f"""SELECT count(*) FROM {S}.billing_reconciliation WHERE NOT coalesce(segment IS NOT NULL AND lga IS NOT NULL
         AND expected_amount_ngn >= 0 AND invoice_line_count <= 1, false)""", ["0"]),
    ("Q1: billed amounts more than 1 kobo from the expected price",
     f"SELECT count_if(abs(amount_difference_ngn) > 0.01) FROM {S}.billing_reconciliation", ["0"]),
    ("Q1: billed total equals the BRMS files",
     f"""SELECT (SELECT sum(billed_amount_ngn) FROM {S}.billing_reconciliation)
         = (SELECT sum(cast(rated_amount_ngn AS DECIMAL(12,2))) FROM {B}.brms_billing_raw)""", ["true"]),
    ("Q2: one row per SIM and day, holding every voice call in Bronze",
     f"""SELECT count(*) = count(DISTINCT msisdn_hash, event_date),
         sum(call_count) = (SELECT count(*) FROM {B}.network_events_raw WHERE event_type = 'VOICE_CALL')
         FROM {S}.sim_daily_activity""", ["true", "true"]),
    ("Q2: SIMs over 200 calls, then SIMs and SIM-days flagged by all four signals",
     f"""SELECT count(DISTINCT CASE WHEN is_high_volume THEN msisdn_hash END),
         count(DISTINCT CASE WHEN is_suspected_sim_box THEN msisdn_hash END), count_if(is_suspected_sim_box)
         FROM {S}.sim_daily_activity""", ["8", "5", "205"]),
    ("Q2: impact in naira and outgoing calls behind it",
     f"""SELECT sum(revenue_impact_ngn), sum(outgoing_call_count) FROM {S}.sim_daily_activity
         WHERE is_suspected_sim_box""", ["2096724.00", "49922"]),
    ("Q2: scored against the answers: found, missed, false alarms",
     f"""SELECT count_if(found AND is_sim_box), count_if(NOT found AND is_sim_box), count_if(found AND NOT is_sim_box)
         FROM {S}.sim_box_labels l LEFT JOIN (SELECT msisdn_hash, bool_or(is_suspected_sim_box) AS flagged
         FROM {S}.sim_daily_activity GROUP BY 1) a USING (msisdn_hash)
         LATERAL VIEW explode(array(coalesce(flagged, false))) AS found""", ["5", "0", "0"]),
    ("Q3: one row per activation; judgeable, dormant and judgeable, dormant but too new",
     f"""SELECT count(*), count(DISTINCT activation_id), count_if(is_judgeable), count_if(is_judgeable AND is_dormant),
         count_if(NOT is_judgeable AND is_dormant) FROM {S}.sim_dormancy""", ["500", "500", "400", "85", "0"]),
    ("Q3: dealers over 30% dormant, and their commission is within 1 naira of 49,853",
     f"""SELECT count(*), abs(sum(exposure) - 49853) <= 1 FROM (SELECT dealer_id,
         sum(commission_ngn) FILTER (WHERE is_dormant) AS exposure FROM {S}.sim_dormancy WHERE is_judgeable
         GROUP BY 1 HAVING count_if(is_dormant) / count(*) > 0.30)""", ["15", "true"]),
    ("Q3: the same dormant SIMs are found straight from Bronze, without Silver",
     f"""SELECT count(*), count(b.id), count(q.id) FROM
         (SELECT a.Name AS id FROM (SELECT DISTINCT Name, Subscriber_ID__c, Activation_Timestamp__c FROM {B}.crm_activations_raw) a
          JOIN (SELECT DISTINCT Name, MSISDN__c FROM {B}.crm_subscribers_raw) s ON a.Subscriber_ID__c = s.Name
          LEFT ANTI JOIN (SELECT msisdn_hash, event_date FROM {B}.network_events_raw
                          UNION ALL SELECT msisdn_hash, event_date FROM {B}.recharge_events_raw) e
          ON e.msisdn_hash = sha2(s.MSISDN__c, 256)
          AND datediff(e.event_date, substr(a.Activation_Timestamp__c, 1, 10)) BETWEEN 0 AND 30
          WHERE date_add(substr(a.Activation_Timestamp__c, 1, 10), 30) <= '2026-02-10') b
         FULL JOIN (SELECT activation_id AS id FROM {S}.sim_dormancy WHERE is_judgeable AND is_dormant) q ON b.id = q.id""",
     ["85", "85", "85"]),
    ("Q3: missing subscriber, dealer, window or commission",
     f"""SELECT count(*) FROM {S}.sim_dormancy WHERE NOT coalesce(is_known_subscriber AND dealer_id IS NOT NULL
         AND window_end_date IS NOT NULL AND commission_ngn >= 0, false)""", ["0"]),
    ("subscriber_history: one current version per number, the same as the subscribers table",
     f"""SELECT count(*), count(s.subscriber_id) FROM {S}.subscriber_history h LEFT JOIN {S}.subscribers s
         ON h.msisdn_hash = s.msisdn_hash AND h.subscriber_id = s.subscriber_id AND h.tariff_plan_id = s.tariff_plan_id
         AND h.segment = s.segment AND h.status = s.status WHERE h.is_current""", ["1000", "1000"]),
    ("subscriber_history: no number has two versions on the same day, and no raw phone number is in it",
     f"""SELECT (SELECT count(*) FROM {S}.subscriber_history a JOIN {S}.subscriber_history b
             ON a.msisdn_hash = b.msisdn_hash AND a.valid_from < b.valid_from AND coalesce(a.valid_to, DATE'9999-01-01') > b.valid_from),
         (SELECT count(*) FROM {S}.subscriber_history h WHERE to_json(struct(h.*)) RLIKE '\"0[789][01][0-9]{{8}}\"')""",
     ["0", "0"]),
    ("dealers: 150 current versions, one per dealer",
     f"SELECT count(*), count(DISTINCT dealer_id) FROM {S}.dealers WHERE is_current", ["150", "150"]),
    ("dealers: 154 versions, 4 closed on 11 February, 146 dealers with a single version",
     f"""SELECT count(*), count_if(valid_to = DATE'2026-02-11'), count_if(valid_to IS NOT NULL),
         (SELECT count(*) FROM (SELECT dealer_id FROM {S}.dealers GROUP BY 1 HAVING count(*) = 1)) FROM {S}.dealers""",
     ["154", "4", "4", "146"]),
    ("dealers: every row of every CRM snapshot matches exactly one version valid that day",
     f"""SELECT count(*) = (SELECT count(*) FROM {B}.crm_dealers_raw), count(DISTINCT r.Name, r._source_file_name) = count(*)
         FROM {B}.crm_dealers_raw r JOIN {S}.dealers d ON r.Name = d.dealer_id
         AND to_date(regexp_extract(r._source_file_name, '([0-9]{{8}})', 1), 'yyyyMMdd') >= d.valid_from
         AND (d.valid_to IS NULL OR to_date(regexp_extract(r._source_file_name, '([0-9]{{8}})', 1), 'yyyyMMdd') < d.valid_to)
         AND r.Commission_Tier__c <=> d.commission_tier AND double(r.Commission_Rate__c) <=> double(d.commission_rate)
         AND r.Status__c <=> d.status AND r.State_Code__c <=> d.state_code AND r.LGA_Code__c <=> d.lga
         AND r.Dealer_Type__c <=> d.dealer_type AND r.Dealer_Name__c <=> d.dealer_name
         AND r.Activation_Date__c <=> string(d.activation_date)""", ["true", "true"]),
    ("dealers: every SIM activation finds exactly one version",
     f"""SELECT count(*), count(DISTINCT a.activation_id) FROM {S}.sim_dormancy a JOIN {S}.dealers d
         ON a.dealer_id = d.dealer_id AND a.activation_date >= d.valid_from
         AND (d.valid_to IS NULL OR a.activation_date < d.valid_to)""", ["500", "500"]),
]


def cli(*args):
    done = subprocess.run(["databricks", *args], capture_output=True, text=True, encoding="utf-8")
    if done.returncode:
        raise SystemExit(done.stderr.strip())
    return json.loads(done.stdout)


def query(warehouse, sql):
    body = {"warehouse_id": warehouse, "statement": sql, "wait_timeout": "50s"}
    reply = cli("api", "post", "/api/2.0/sql/statements", "--json", json.dumps(body))
    while reply["status"]["state"] in ("PENDING", "RUNNING"):
        time.sleep(2)
        reply = cli("api", "get", f"/api/2.0/sql/statements/{reply['statement_id']}")
    if reply["status"]["state"] != "SUCCEEDED":
        return [reply["status"].get("error", {}).get("message", "query failed")[:300]]
    return reply["result"]["data_array"][0]


def main():
    warehouse = cli("warehouses", "list", "-o", "json")[0]["id"]
    with ThreadPoolExecutor(4) as pool:
        results = list(pool.map(lambda check: query(warehouse, check[1]), CHECKS))
    failed = 0
    for (name, _, expected), got in zip(CHECKS, results):
        ok = got == expected
        failed += not ok
        print(f"{'PASS' if ok else 'FAIL'}  {name}: {', '.join(map(str, got))}" + ("" if ok else f"  (expected {', '.join(expected)})"))
    print(f"{len(CHECKS) - failed} passed, {failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
