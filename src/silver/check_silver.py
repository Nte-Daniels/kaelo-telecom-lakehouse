"""
Checks the Silver tables in Databricks against docs/SILVER_DESIGN.md.

  python src/silver/check_silver.py

Read-only. Checks kaelo_dev unless --catalog or KAELO_CATALOG names another one.
On a laptop it needs the Databricks CLI to be logged in; the daily job runs it
inside Databricks, between Silver and Gold. Prints PASS or FAIL with
the measured value and exits 1 on any failure.

They ask whether Silver is right about the files it accepted. Whether every file
arrived is a different question, asked by src/gold/check_readiness.py: a late or
held file must raise an alert, not stop the figures for everything else.

CHECKS work on any day: they compare Silver with what Bronze says, worked out
again here without using Silver's own logic. BASELINE holds the known totals of
the generated data up to 10 February 2026. That period is closed, so these only
move if a correction arrives or something breaks.
"""
import json
import os
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor



def setting(option, variable, default):
    """From the command line, which the jobs use, or else from the environment."""
    return sys.argv[sys.argv.index(option) + 1] if option in sys.argv else os.getenv(variable) or default


CATALOG = setting("--catalog", "KAELO_CATALOG", "kaelo_dev")
# It goes straight into SQL that runs with the job owner's rights, and whoever may start the job can choose it.
if CATALOG not in ("kaelo_dev", "kaelo_prod"):
    raise SystemExit("--catalog must be kaelo_dev or kaelo_prod")
IN_DATABRICKS = "DATABRICKS_RUNTIME_VERSION" in os.environ
B, S = f"{CATALOG}.bronze", f"{CATALOG}.silver"

EQUAL = "all equal, above zero"
TABLES = [f"{B}.{t}" for t in ("landing_manifests_raw", "brms_billing_raw", "crm_dealers_raw", "crm_subscribers_raw",
          "crm_activations_raw", "crm_port_events_raw", "network_events_raw", "recharge_events_raw", "tower_reference_raw", "tariff_reference_raw")]
TABLES += [f"{S}.{t}" for t in ("landing_audit", "subscribers", "subscriber_history", "sim_activations", "port_events", "cell_towers",
           "tariff_rates", "network_events", "recharge_events", "billing_records", "billing_reconciliation",
           "sim_daily_activity", "sim_box_labels", "sim_dormancy", "dealers")]
LANDED = ("network_events_raw", "recharge_events_raw", "brms_billing_raw", "crm_dealers_raw", "crm_subscribers_raw", "crm_activations_raw",
          "crm_port_events_raw", "tower_reference_raw")


def usable(table):
    """Bronze rows, without those of held files. The first check confirms that each file was held for a real reason."""
    return f"""(SELECT * FROM {B}.{table} WHERE _source_file_name NOT IN
        (SELECT file_name FROM {S}.landing_audit WHERE status = 'HELD' AND file_name IS NOT NULL))"""


def latest(table):
    """Usable rows from the newest file of each day or hour. A re-sent file has __<time sent> after its name."""
    return f"""(SELECT * FROM {usable(table)} QUALIFY _source_file_name = max(_source_file_name) OVER
        (PARTITION BY split(regexp_replace(_source_file_name, '[.][a-z]+$', ''), '__')[0]))"""


def newest_extract(table):
    """The newest usable full extract in Bronze: a CRM snapshot or a tower list."""
    return f"(SELECT * FROM {usable(table)} QUALIFY _source_file_name = max(_source_file_name) OVER ())"


def complete_days(source, files):
    """Days for which every file of a source is in use. Silver makes no claim about the others."""
    return f"""(SELECT period_date FROM {S}.landing_audit WHERE source = '{source}' AND status = 'ACCEPTED'
        GROUP BY 1 HAVING count(*) = {files})"""


NOS, RVMS, BRMS = latest("network_events_raw"), latest("recharge_events_raw"), latest("brms_billing_raw")
NOS_DAYS, BRMS_DAYS = complete_days("nos", 24), complete_days("brms", 1)
IS_CHARGE = "coalesce(rating_status, '') NOT IN ('CREDIT_NOTE', 'TAX')"
CRM_SUBSCRIBERS, CRM_ACTIVATIONS = newest_extract("crm_subscribers_raw"), newest_extract("crm_activations_raw")
CRM_PORT_EVENTS = newest_extract("crm_port_events_raw")
SNAPSHOT_DATE = "to_date(regexp_extract(_source_file_name, '([0-9]{8})', 1), 'yyyyMMdd')"

# Who held each number according to each CRM snapshot, and the days that snapshot speaks for.
HOLDERS = f"""(SELECT msisdn_hash, Name, Tariff_Plan_ID__c AS plan, Subscriber_Segment__c AS segment,
        if(day = min(day) OVER (), DATE'1900-01-01', day) AS from_day, coalesce(next_day, DATE'9999-01-01') AS until_day
    FROM (SELECT *, {SNAPSHOT_DATE} AS day FROM {latest("crm_subscribers_raw")})
    JOIN (SELECT day AS d, lead(day) OVER (ORDER BY day) AS next_day
          FROM (SELECT DISTINCT {SNAPSHOT_DATE} AS day FROM {usable("crm_subscribers_raw")})) ON day = d
    QUALIFY row_number() OVER (PARTITION BY day, msisdn_hash ORDER BY Activation_Date__c DESC, Name DESC) = 1)"""

# Where each cell was according to each monthly tower list, and the days that list speaks for.
LOCATIONS = f"""(SELECT cell_id, state_code, lga_code, if(day = min(day) OVER (PARTITION BY cell_id), DATE'1900-01-01', day) AS from_day,
        coalesce(next_day, DATE'9999-01-01') AS until_day
    FROM (SELECT *, {SNAPSHOT_DATE} AS day FROM {latest("tower_reference_raw")})
    JOIN (SELECT day AS d, lead(day) OVER (ORDER BY day) AS next_day
          FROM (SELECT DISTINCT {SNAPSHOT_DATE} AS day FROM {usable("tower_reference_raw")})) ON day = d)"""

# name, SQL returning one row, expected row (values compared as text) or EQUAL
CHECKS = [
    ("landing_audit: files used although their record count is wrong, and files held for a count that is right",
     f"""SELECT count_if(status <> 'HELD' AND NOT promised <=> arrived),
         count_if(hold_reason = 'COUNT_MISMATCH' AND promised <=> arrived) + count_if(hold_reason = 'NO_MANIFEST' AND promised IS NOT NULL)
         FROM (SELECT status, hold_reason, promised, coalesce(arrived, 0) AS arrived FROM {S}.landing_audit
         LEFT JOIN (SELECT file_name, record_count AS promised FROM {B}.landing_manifests_raw WHERE record_type = 'MANIFEST'
             AND file_name IS NOT NULL) USING (file_name)
         LEFT JOIN ({" UNION ALL ".join(f"SELECT _source_file_name AS file_name, count(*) AS arrived FROM {B}.{t} GROUP BY 1"
             for t in LANDED)}) USING (file_name) WHERE file_name IS NOT NULL)""", ["0", "0"]),
    ("subscribers: one row per ID and per number, for every number in the newest CRM snapshot",
     f"""SELECT count(*), count(DISTINCT subscriber_id), count(DISTINCT msisdn_hash),
         (SELECT count(DISTINCT msisdn_hash) FROM {CRM_SUBSCRIBERS}) FROM {S}.subscribers""", EQUAL),
    ("subscribers: every CRM record is accounted for, duplicates included",
     f"SELECT sum(crm_record_count), (SELECT count(*) FROM {CRM_SUBSCRIBERS}) FROM {S}.subscribers", EQUAL),
    ("subscribers: the kept record is never older than one it replaced",
     f"""SELECT count(*) FROM {S}.subscribers s JOIN {CRM_SUBSCRIBERS} r
         ON s.msisdn_hash = r.msisdn_hash WHERE r.Activation_Date__c > string(s.activation_date)""", ["0"]),
    ("privacy: raw phone numbers in any column of any Bronze or Silver table",
     "SELECT sum(n) FROM (" + " UNION ALL ".join(f"""SELECT count(*) AS n FROM {table} t
         WHERE to_json(struct(t.*)) RLIKE '\"([+]?234|0)[789][01][0-9]{{8}}\"'""" for table in TABLES) + ")", ["0"]),
    ("events: every event belongs to whoever held the number that day, according to CRM",
     f"""SELECT (SELECT count(*) FROM {S}.network_events) + (SELECT count(*) FROM {S}.recharge_events), count(*),
         count_if(e.subscriber_id = h.Name) FROM (SELECT msisdn_hash, event_date, subscriber_id FROM {S}.network_events
         UNION ALL SELECT msisdn_hash, event_date, subscriber_id FROM {S}.recharge_events) e JOIN {HOLDERS} h
         ON e.msisdn_hash = h.msisdn_hash AND e.event_date >= from_day AND e.event_date < until_day""", EQUAL),
    ("sim_activations: one typed row for every activation in the newest CRM snapshot",
     f"""SELECT count(*), count(DISTINCT activation_id), count(activated_at), count(commission_ngn),
         (SELECT count(*) FROM {CRM_ACTIVATIONS}) FROM {S}.sim_activations""", EQUAL),
    ("sim_activations: dates and commission unchanged from Bronze",
     f"""SELECT count(*), (SELECT count(*) FROM {S}.sim_activations) FROM {S}.sim_activations a
         JOIN {CRM_ACTIVATIONS} r ON a.activation_id = r.Name
         WHERE string(a.activation_date) = substr(r.Activation_Timestamp__c, 1, 10)
         AND a.commission_ngn = double(r.Activation_Commission_NGN__c)""", EQUAL),
    ("port_events: one row for every request in the newest CRM snapshot, for a known customer, unchanged",
     f"""SELECT count(*), count(DISTINCT port_event_id), (SELECT count(*) FROM {CRM_PORT_EVENTS}),
         (SELECT count(*) FROM {S}.port_events p JOIN {CRM_PORT_EVENTS} r ON p.port_event_id = r.Name AND p.subscriber_id = r.Subscriber_ID__c
             AND p.direction = r.Direction__c AND p.status = r.Status__c AND string(p.completed_date) <=> string(r.Completed_Date__c)
             WHERE p.subscriber_id IN (SELECT Name FROM {usable("crm_subscribers_raw")}))
         FROM {S}.port_events""", EQUAL),
    ("cell_towers: every cell in the newest list is current, once and with its location",
     f"""SELECT count(*), count(DISTINCT cell_id), (SELECT count(*) FROM {S}.cell_towers WHERE is_current),
         (SELECT count(*) FROM {S}.cell_towers c JOIN {newest_extract("tower_reference_raw")} r USING (cell_id)
             WHERE c.is_current AND c.state_code = r.state_code AND c.lga = r.lga_code)
         FROM {newest_extract("tower_reference_raw")}""", EQUAL),
    ("events: every event has the location its cell had that day, according to the monthly lists",
     f"""SELECT (SELECT count(*) FROM {S}.network_events) + (SELECT count(*) FROM {S}.recharge_events), count(*),
         count_if(e.state_code = l.state_code AND e.lga = l.lga_code)
         FROM (SELECT origin_cell_id AS cell_id, event_date, state_code, lga FROM {S}.network_events
         UNION ALL SELECT redemption_cell_id, event_date, state_code, lga FROM {S}.recharge_events) e JOIN {LOCATIONS} l
         ON e.cell_id = l.cell_id AND e.event_date >= from_day AND e.event_date < until_day""", EQUAL),
    ("tariff_rates: one rate for each of 15 plan and service pairs",
     f"SELECT count(*), count(DISTINCT tariff_plan_id, service_type), count(rate_ngn) FROM {S}.tariff_rates",
     ["15", "15", "15"]),
    ("tariff_rates: every subscriber plan has all three services",
     f"""SELECT count(*) FROM (SELECT s.subscriber_id FROM {S}.subscribers s LEFT JOIN {S}.tariff_rates t
         USING (tariff_plan_id) GROUP BY 1 HAVING count(t.rate_ngn) <> 3)""", ["0"]),
    ("network_events: one row for every session in Bronze",
     f"""SELECT count(*), count(DISTINCT session_id), (SELECT count(DISTINCT session_id) FROM {NOS})
         FROM {S}.network_events""", EQUAL),
    ("network_events: times and quantities unchanged from Bronze",
     f"""SELECT count(*), (SELECT count(*) FROM {S}.network_events) FROM {S}.network_events e JOIN {NOS} r USING (session_id)
         WHERE string(e.event_start_ts) = replace(r.event_start_ts, 'T', ' ') AND string(e.event_date) = r.event_date
         AND e.duration_seconds <=> int(r.duration_seconds)
         AND e.data_volume_kb <=> cast(r.data_volume_kb AS DECIMAL(18,3))""", EQUAL),
    ("network_events: subscriber, location, direction, time or quantity missing or wrong",
     f"""SELECT count(*) FROM {S}.network_events WHERE NOT coalesce(cdr_id IS NOT NULL AND subscriber_id IS NOT NULL
         AND lga IS NOT NULL AND source_state_code = state_code AND is_billable IS NOT NULL
         AND event_date = to_date(event_start_ts) AND session_id_format IN ('CURRENT', 'PRE_2024')
         AND (event_type <> 'VOICE_CALL' OR duration_seconds >= 0)
         AND (event_type <> 'DATA_SESSION' OR data_volume_kb >= 0), false)""", ["0"]),
    ("network_events: the SIM box answer is not in it",
     f"""SELECT count(*) FROM {CATALOG}.information_schema.columns
        WHERE table_schema = 'silver' AND table_name = 'network_events' AND column_name LIKE '%sim_box%'""", ["0"]),
    ("recharge_events: one row for every recharge in Bronze",
     f"""SELECT count(*), count(DISTINCT event_id), (SELECT count(DISTINCT event_id) FROM {RVMS})
         FROM {S}.recharge_events""", EQUAL),
    ("recharge_events: times, amounts and reversals are those of the newest file",
     f"""SELECT count(*), (SELECT count(*) FROM {S}.recharge_events) FROM {S}.recharge_events e JOIN {RVMS} r USING (event_id)
         WHERE string(e.event_ts) = replace(r.event_ts, 'T', ' ') AND e.amount_ngn = double(r.amount_ngn)
         AND e.is_reversed = (r.op_type = 'DELETE')""", EQUAL),
    ("recharge_events: subscriber, location, time or amount missing or wrong",
     f"""SELECT count(*) FROM {S}.recharge_events WHERE NOT coalesce(subscriber_id IS NOT NULL AND lga IS NOT NULL
         AND source_state_code = state_code AND event_date = to_date(event_ts) AND amount_ngn >= 0, false)""", ["0"]),
    ("billing_records: one row for every invoice line in Bronze",
     f"""SELECT count(*), count(DISTINCT invoice_line_id),
         (SELECT count(DISTINCT invoice_line_id) FROM {BRMS}) FROM {S}.billing_records""", EQUAL),
    ("billing_records: amounts and dates unchanged from Bronze",
     f"""SELECT count(*), (SELECT count(*) FROM {S}.billing_records) FROM {S}.billing_records b JOIN {BRMS} r USING (invoice_line_id)
         WHERE b.rated_amount_ngn = cast(r.rated_amount_ngn AS DECIMAL(12,2)) AND b.rating_status <=> r.rating_status
         AND (b.rated_amount_ngn >= 0 OR b.rating_status IN ('CREDIT_NOTE', 'ADJUSTED'))
         AND string(b.billing_date) = r.billing_date""", EQUAL),
    ("billing_records: every line with a CDR belongs to a billable event of the same subscriber and service",
     f"""SELECT count(*), count_if(e.is_billable AND e.msisdn_hash = b.msisdn_hash AND e.event_type = b.service_type)
         FROM {S}.billing_records b LEFT JOIN {S}.network_events e ON e.cdr_id = b.cdr_id WHERE b.cdr_id IS NOT NULL
         AND (e.cdr_id IS NOT NULL OR b.billing_date IN {NOS_DAYS})""", EQUAL),
    ("Q1: every billable event appears once, as billed, credited, unbilled or pending",
     f"""SELECT count(*), count(DISTINCT session_id), count_if(status IN ('BILLED', 'CREDITED', 'UNBILLED', 'PENDING')),
         (SELECT count(DISTINCT session_id) FROM {NOS} WHERE call_direction = 'MO')
         FROM {S}.billing_reconciliation""", EQUAL),
    ("Q1: every event is priced on the plan and segment its subscriber had that day",
     f"""SELECT (SELECT count(*) FROM {S}.billing_reconciliation), count(*) FROM {S}.billing_reconciliation q
         JOIN {HOLDERS} h ON q.subscriber_id = h.Name AND q.event_date >= from_day AND q.event_date < until_day
         AND q.tariff_plan_id = h.plan AND q.segment = h.segment""", EQUAL),
    ("Q1: the same unbilled events are found straight from Bronze, without Silver",
     f"""SELECT count(*), count(r.session_id), count(q.session_id) FROM (SELECT session_id FROM {NOS} e
         LEFT ANTI JOIN (SELECT cdr_id FROM {BRMS} WHERE {IS_CHARGE}) b ON e.cdr_id = b.cdr_id WHERE e.call_direction = 'MO'
         AND to_date(e.event_date) IN {BRMS_DAYS}) r
         FULL JOIN (SELECT session_id FROM {S}.billing_reconciliation WHERE status = 'UNBILLED') q
         ON r.session_id = q.session_id""", EQUAL),
    ("Q1: missing subscriber, location or price, or more than one bill",
     f"""SELECT count(*) FROM {S}.billing_reconciliation WHERE NOT coalesce(segment IS NOT NULL AND lga IS NOT NULL
         AND expected_amount_ngn >= 0 AND rated_line_count <= 1, false)""", ["0"]),
    ("Q1: billed amounts more than 1 kobo from the expected price, without a correction line to explain it",
     f"SELECT count_if(abs(amount_difference_ngn) > 0.01 AND invoice_line_count = 1) FROM {S}.billing_reconciliation", ["0"]),
    ("Q1: billed and credited totals equal the BRMS files, for lines whose event arrived",
     f"""SELECT sum(billed_amount_ngn) = (SELECT sum(cast(rated_amount_ngn AS DECIMAL(12,2))) FROM {BRMS}
             WHERE cdr_id IN (SELECT cdr_id FROM {S}.network_events) AND {IS_CHARGE}),
         sum(credited_amount_ngn) = (SELECT coalesce(-sum(cast(rated_amount_ngn AS DECIMAL(12,2))), 0) FROM {BRMS}
             WHERE cdr_id IN (SELECT cdr_id FROM {S}.network_events) AND rating_status = 'CREDIT_NOTE') FROM {S}.billing_reconciliation""", ["true", "true"]),
    ("Q1: events called credited whose credit doesn't cover a real charge",
     f"""SELECT count(*) FROM {S}.billing_reconciliation WHERE status = 'CREDITED'
         AND NOT coalesce(invoice_line_count > 0 AND credited_amount_ngn >= billed_amount_ngn, false)""", ["0"]),
    ("Q2: one row per SIM and day, holding every voice call in Bronze",
     f"""SELECT count(*) = count(DISTINCT msisdn_hash, event_date),
         sum(call_count) = (SELECT count(*) FROM {NOS} WHERE event_type = 'VOICE_CALL')
         FROM {S}.sim_daily_activity""", ["true", "true"]),
    ("Q2: SIM-days called high volume are those with over 200 calls made in Bronze",
     f"""SELECT (SELECT count_if(is_high_volume) FROM {S}.sim_daily_activity), (SELECT count(*) FROM (SELECT 1 FROM {NOS}
         WHERE event_type = 'VOICE_CALL' AND call_direction = 'MO' GROUP BY msisdn_hash, event_date HAVING count(*) > 200))""", EQUAL),
    ("Q2: the SIMs flagged each day are the planted SIM boxes, every complete day",
     f"""SELECT count_if(is_suspected_sim_box), count_if(is_suspected_sim_box AND planted), count_if(planted)
         FROM {S}.sim_daily_activity LEFT JOIN (SELECT msisdn_hash, to_date(event_date) AS event_date,
         bool_or(boolean(is_sim_box)) AS planted FROM {NOS} GROUP BY 1, 2) USING (msisdn_hash, event_date)
         WHERE event_date IN {NOS_DAYS}""", EQUAL),
    ("Q2: SIMs whose main location isn't one with the most outgoing calls that day",
     f"""WITH places AS (SELECT msisdn_hash, event_date, state_code, lga, rank() OVER (PARTITION BY msisdn_hash, event_date
             ORDER BY count(*) DESC) AS r FROM {S}.network_events WHERE event_type = 'VOICE_CALL' AND is_billable GROUP BY 1, 2, 3, 4)
         SELECT count(*) FROM {S}.sim_daily_activity a LEFT JOIN places p ON a.msisdn_hash = p.msisdn_hash
         AND a.event_date = p.event_date AND r = 1 AND main_state_code = state_code AND main_lga = lga
         WHERE outgoing_call_count > 0 AND r IS NULL""", ["0"]),
    ("Q2: impact is 42 naira for each outgoing minute of a planted SIM box in Bronze",
     f"""SELECT (SELECT sum(revenue_impact_ngn) FROM {S}.sim_daily_activity WHERE event_date IN {NOS_DAYS}),
         (SELECT cast(sum(int(e.duration_seconds)) * 42 / 60 AS DECIMAL(22,2)) FROM {NOS} e
         WHERE boolean(e.is_sim_box) AND e.event_type = 'VOICE_CALL' AND e.call_direction = 'MO'
         AND to_date(e.event_date) IN {NOS_DAYS})""", EQUAL),
    ("Q3: one row per activation",
     f"""SELECT count(*), count(DISTINCT activation_id), (SELECT count(*) FROM {S}.sim_activations) FROM {S}.sim_dormancy""", EQUAL),
    ("Q3: judgeable SIMs without 31 complete days of data, and others that should have been judged",
     f"""SELECT count_if(is_judgeable AND days < 31), count_if(NOT is_judgeable AND NOT left_unused AND days = 31) FROM
         (SELECT activation_id, any_value(is_judgeable) AS is_judgeable, any_value(left_unused) AS left_unused, count(period_date) AS days FROM {S}.sim_dormancy
         LEFT JOIN {NOS_DAYS} ON period_date BETWEEN activation_date AND window_end_date GROUP BY 1)""", ["0", "0"]),
    ("Q3: the same dormant SIMs, and those that left unused, are found straight from Bronze, without Silver",
     f"""SELECT count(*), count(b.id), count(q.id) FROM
         (SELECT a.Name || if(EXISTS (SELECT 1 FROM {CRM_PORT_EVENTS} p WHERE p.Subscriber_ID__c = a.Subscriber_ID__c AND p.Direction__c = 'OUT'
              AND p.Status__c = 'COMPLETED' AND datediff(p.Completed_Date__c, substr(a.Activation_Timestamp__c, 1, 10)) BETWEEN 0 AND 30),
              ' left', ' dormant') AS id FROM {CRM_ACTIVATIONS} a
          JOIN (SELECT DISTINCT Name, msisdn_hash FROM {usable("crm_subscribers_raw")}) s ON a.Subscriber_ID__c = s.Name
          LEFT ANTI JOIN (SELECT msisdn_hash, event_date FROM {NOS} WHERE call_direction = 'MO') e
          ON e.msisdn_hash = s.msisdn_hash
          AND datediff(e.event_date, substr(a.Activation_Timestamp__c, 1, 10)) BETWEEN 0 AND 30
          WHERE a.Name IN (SELECT Name FROM {CRM_ACTIVATIONS} JOIN {NOS_DAYS} ON datediff(period_date,
              substr(Activation_Timestamp__c, 1, 10)) BETWEEN 0 AND 30 GROUP BY 1 HAVING count(*) = 31)) b
         FULL JOIN (SELECT activation_id || if(left_unused, ' left', ' dormant') AS id FROM {S}.sim_dormancy
             WHERE left_unused OR (is_judgeable AND is_dormant)) q ON b.id = q.id""",
     EQUAL),
    ("Q3: missing subscriber, dealer, window or commission",
     f"""SELECT count(*) FROM {S}.sim_dormancy WHERE NOT coalesce(is_known_subscriber AND dealer_id IS NOT NULL
         AND window_end_date IS NOT NULL AND commission_ngn >= 0, false)""", ["0"]),
    ("subscriber_history: one current version per number, the same as the subscribers table",
     f"""SELECT count(*), count(s.subscriber_id), (SELECT count(*) FROM {S}.subscribers) FROM {S}.subscriber_history h LEFT JOIN {S}.subscribers s
         ON h.msisdn_hash = s.msisdn_hash AND h.subscriber_id = s.subscriber_id AND h.tariff_plan_id = s.tariff_plan_id
         AND h.segment = s.segment AND h.status = s.status WHERE h.is_current""", EQUAL),
    ("subscriber_history: no number has two versions on the same day, and no raw phone number is in it",
     f"""SELECT (SELECT count(*) FROM {S}.subscriber_history a JOIN {S}.subscriber_history b
             ON a.msisdn_hash = b.msisdn_hash AND a.valid_from < b.valid_from AND coalesce(a.valid_to, DATE'9999-01-01') > b.valid_from),
         (SELECT count(*) FROM {S}.subscriber_history h WHERE to_json(struct(h.*)) RLIKE '\"0[789][01][0-9]{{8}}\"')""",
     ["0", "0"]),
    ("dealers: one current version for every dealer in the newest CRM snapshot",
     f"""SELECT count(*), count(DISTINCT dealer_id), (SELECT count(*) FROM {newest_extract("crm_dealers_raw")})
         FROM {S}.dealers WHERE is_current""", EQUAL),
    ("dealers: every row of every CRM snapshot matches exactly one version valid that day",
     f"""SELECT count(*) = (SELECT count(*) FROM {usable("crm_dealers_raw")}), count(DISTINCT r.Name, r._source_file_name) = count(*)
         FROM {usable("crm_dealers_raw")} r JOIN {S}.dealers d ON r.Name = d.dealer_id
         AND to_date(regexp_extract(r._source_file_name, '([0-9]{{8}})', 1), 'yyyyMMdd') >= d.valid_from
         AND (d.valid_to IS NULL OR to_date(regexp_extract(r._source_file_name, '([0-9]{{8}})', 1), 'yyyyMMdd') < d.valid_to)
         AND r.Commission_Tier__c <=> d.commission_tier AND double(r.Commission_Rate__c) <=> double(d.commission_rate)
         AND r.Status__c <=> d.status AND r.State_Code__c <=> d.state_code AND r.LGA_Code__c <=> d.lga
         AND r.Dealer_Type__c <=> d.dealer_type AND r.Dealer_Name__c <=> d.dealer_name
         AND r.Activation_Date__c <=> string(d.activation_date)""", ["true", "true"]),
    ("dealers: every SIM activation finds exactly one version",
     f"""SELECT count(*), count(DISTINCT a.activation_id), (SELECT count(*) FROM {S}.sim_activations)
         FROM {S}.sim_dormancy a JOIN {S}.dealers d
         ON a.dealer_id = d.dealer_id AND a.activation_date >= d.valid_from
         AND (d.valid_to IS NULL OR a.activation_date < d.valid_to)""", EQUAL),
]

UNTIL = "event_date <= DATE'2026-02-10'"
BASELINE = [
    ("events, billable events, recharges that stand, and bills",
     f"""SELECT (SELECT count(*) FROM {S}.network_events WHERE {UNTIL}),
         (SELECT count_if(is_billable) FROM {S}.network_events WHERE {UNTIL}),
         (SELECT count_if(NOT is_reversed) FROM {S}.recharge_events WHERE {UNTIL}),
         (SELECT count(*) FROM {S}.billing_records WHERE billing_date <= DATE'2026-02-10')""",
     ["492001", "355434", "205001", "326911"]),
    ("Q1 unbilled events and leakage",
     f"""SELECT count(*), sum(expected_amount_ngn) FROM {S}.billing_reconciliation WHERE status = 'UNBILLED' AND {UNTIL}""",
     ["28523", "1851427.77"]),
    ("Q2 SIMs that made over 200 calls, SIM boxes, days flagged, impact",
     f"""SELECT count(DISTINCT CASE WHEN is_high_volume THEN msisdn_hash END),
         count(DISTINCT CASE WHEN is_suspected_sim_box THEN msisdn_hash END), count_if(is_suspected_sim_box),
         sum(revenue_impact_ngn) FROM {S}.sim_daily_activity WHERE {UNTIL}""", ["5", "5", "205", "1920602.60"]),
    ("Q3 judged SIMs, dormant SIMs, flagged dealers, exposure within 1 naira of 49,853",
     f"""SELECT sum(judged), sum(dormant), count_if(dormant / judged > 0.30),
         abs(sum(exposure) FILTER (WHERE dormant / judged > 0.30) - 49853) <= 1
         FROM (SELECT dealer_id, count(*) AS judged, count_if(is_dormant) AS dormant,
               sum(commission_ngn) FILTER (WHERE is_dormant) AS exposure FROM {S}.sim_dormancy
               WHERE is_judgeable AND window_end_date <= DATE'2026-02-10' GROUP BY 1)""", ["399", "84", "15", "true"]),
    ("Q3 the dormant SIMs that were only called or only topped up are still dormant (add_dormancy_cases.py)",
     f"""SELECT count_if(subscriber_id = 'SUB000006' AND incoming_in_window = 1 AND top_ups_in_window = 0),
         count_if(subscriber_id = 'SUB000177' AND incoming_in_window = 0 AND top_ups_in_window = 1), count(*)
         FROM {S}.sim_dormancy WHERE is_judgeable AND is_dormant AND incoming_in_window + top_ups_in_window > 0""",
     ["1", "1", "2"]),
    ("Q3 a number that left on day 12 isn't judged; one refused, and one that left on day 31, are still dormant (add_port_events.py)",
     f"""SELECT count_if(subscriber_id = 'SUB000191' AND left_unused AND NOT is_judgeable AND is_dormant IS NULL AND ported_out_date = DATE'2026-01-14'),
         count_if(subscriber_id IN ('SUB000174', 'SUB000198') AND is_judgeable AND is_dormant AND ported_out_date IS NULL), count_if(left_unused)
         FROM {S}.sim_dormancy WHERE window_end_date <= DATE'2026-02-10'""", ["1", "2", "1"]),
    ("Q1 a full credit, a part credit, a correction, and a credit for a call never billed (add_billing_corrections.py)",
     f"""SELECT count_if(cdr_id = 'CDR0001F61E69D9' AND status = 'CREDITED' AND billed_amount_ngn <=> 12.80 AND credited_amount_ngn = 12.80 AND is_credit_without_charge = false),
         count_if(cdr_id = 'CDR003982E34677' AND status = 'BILLED' AND billed_amount_ngn <=> 269.70 AND credited_amount_ngn = 100.00 AND is_credit_without_charge = false),
         count_if(cdr_id = 'CDR002F8B4EB2FD' AND status = 'BILLED' AND billed_amount_ngn <=> 32.50 AND credited_amount_ngn = 0 AND is_credit_without_charge = false AND amount_difference_ngn = -5.00),
         count_if(cdr_id = 'CDR00D233511B9F' AND status = 'UNBILLED' AND billed_amount_ngn <=> NULL AND credited_amount_ngn = 6.20 AND is_credit_without_charge = true)
         FROM {S}.billing_reconciliation""", ["1", "1", "1", "1"]),
    ("a credit note and a tax line without a CDR are kept, and don't hold the file of 12 February",
     f"""SELECT count_if(rating_status = 'CREDIT_NOTE' AND rated_amount_ngn = -50), count_if(rating_status = 'TAX'
         AND rated_amount_ngn = 150), (SELECT count(*) FROM {S}.landing_audit WHERE source = 'brms'
         AND period_date = DATE'2026-02-12' AND status = 'ACCEPTED' AND expected_count = actual_count)
         FROM {S}.billing_records WHERE cdr_id IS NULL AND billing_date = DATE'2026-02-12'""", ["1", "1", "1"]),
    ("dealer versions up to 11 February, and those closed that day",
     f"""SELECT count(*), count_if(valid_to = DATE'2026-02-11') FROM {S}.dealers WHERE valid_from <= DATE'2026-02-11'""",
     ["154", "4"]),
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


def query_in_databricks(_, sql):
    from databricks.sdk.runtime import spark
    try:
        row = spark.sql(sql).first()
    except Exception as error:  # one broken check is reported as a failure; the others still run
        return [str(error)[:300]]
    # As text, written the way the SQL API writes it.
    return [None if v is None else str(v).lower() if isinstance(v, bool) else str(v) for v in row]


def run_checks(checks):
    """Print every result, and end the program with exit code 1 if any check failed."""
    ask = query_in_databricks if IN_DATABRICKS else query
    warehouse = None if IN_DATABRICKS else cli("warehouses", "list", "-o", "json")[0]["id"]
    with ThreadPoolExecutor(4) as pool:
        results = list(pool.map(lambda check: ask(warehouse, check[1]), checks))
    failed = []
    for (name, _, expected), got in zip(checks, results):
        ok = len(set(got)) == 1 and got[0] not in (None, "0") if expected is EQUAL else got == expected
        if not ok:
            failed.append(name)
        print(f"{'PASS' if ok else 'FAIL'}  {name}: {', '.join(map(str, got))}" + ("" if ok else f"  (expected {expected if expected is EQUAL else ', '.join(expected)})"))
    print(f"{len(checks) - len(failed)} passed, {len(failed)} failed")
    if failed:  # the message is what the job page shows. No sys.exit(0): Databricks can report that as a failed task
        sys.exit(f"{len(failed)} of {len(checks)} checks failed. First: {failed[0]}")


if __name__ == "__main__":
    run_checks(CHECKS + [(f"baseline to 10 February: {name}", sql, expected) for name, sql, expected in BASELINE])
