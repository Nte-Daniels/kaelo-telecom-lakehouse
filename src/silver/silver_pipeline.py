# Databricks notebook source
# Silver: clean, typed, joined data. Design and reasons: docs/SILVER_DESIGN.md
#
# Policy, same as Bronze: drop a row only when its key is missing, otherwise
# keep and flag it. try_cast turns a bad value into NULL, which the
# expectations then count, instead of failing the whole run.
from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql.functions import broadcast, col, count, expr, lag, max as max_, regexp_extract, row_number, to_date, when

# dev or prod. Set on the pipeline as kaelo.catalog. No default on purpose: a
# pipeline without the setting must fail, not quietly read the other environment.
CATALOG = spark.conf.get("kaelo.catalog")
BRONZE = f"{CATALOG}.bronze"
SILVER = {"quality": "silver"}
# Source times are Lagos clock times with no zone. TIMESTAMP_NTZ stores them as
# they are, so no session setting can shift them. Delta needs it switched on.
SILVER_WITH_TIMES = {**SILVER, "delta.feature.timestampNtz": "supported"}


# ── Which landed files can be trusted ────────────────────────────────────────
# One row per delivered file:
#   ACCEPTED    use it
#   SUPERSEDED  a newer good delivery covers the same period
#   HELD        do not use it; hold_reason says why
# A CRM snapshot or tower list over 10% smaller than the last good one is held, because every
# missing dealer would be closed, and calls at a missing cell would lose their location. A person can approve it if the drop is real.
# tests/databricks/test_landing_audit.py runs this statement on made-up deliveries.
LANDING_AUDIT_SQL = """
WITH landed AS (
    SELECT source, period_date, period_hour, file_name, record_count AS expected_count, exported_at
    FROM {manifests} WHERE record_type = 'MANIFEST'
),
approvals AS (
    SELECT file_name, max(approved_by) AS approved_by FROM {manifests} WHERE record_type = 'APPROVAL' GROUP BY file_name
),
compared AS (
    SELECT
        coalesce(l.source, f.source) AS source,
        coalesce(l.period_date, to_date(regexp_extract(f.file_name, '([0-9]{{8}})', 1), 'yyyyMMdd')) AS period_date,
        l.period_hour,
        coalesce(l.file_name, f.file_name) AS file_name,
        l.expected_count,
        coalesce(f.actual_count, 0) AS actual_count,
        l.exported_at,
        a.approved_by,
        CASE WHEN l.source IS NULL THEN 'NO_MANIFEST'
             WHEN coalesce(f.actual_count, 0) <> l.expected_count THEN 'COUNT_MISMATCH' END AS problem
    FROM landed l
    FULL JOIN {files} f ON l.source = f.source AND l.file_name = f.file_name
    LEFT JOIN approvals a ON a.file_name = coalesce(l.file_name, f.file_name)
),
shrunk AS (  -- walk through each full extract's deliveries in order, remembering the last good size
    SELECT source, aggregate(
        array_sort(collect_list(struct(period_date, exported_at, file_name, expected_count, approved_by))),
        CAST((NULL, array()) AS STRUCT<last_good: BIGINT, held: ARRAY<STRING>>),
        (acc, x) -> CASE WHEN x.expected_count < 0.9 * acc.last_good AND x.approved_by IS NULL
            THEN CAST(struct(acc.last_good, array_append(acc.held, x.file_name)) AS STRUCT<last_good: BIGINT, held: ARRAY<STRING>>)
            ELSE CAST(struct(x.expected_count, acc.held) AS STRUCT<last_good: BIGINT, held: ARRAY<STRING>>) END,
        acc -> acc.held) AS held_files
    FROM compared WHERE problem IS NULL AND (source LIKE 'crm%' OR source = 'tower_reference') GROUP BY source
),
judged AS (
    SELECT c.*, CASE WHEN problem IS NOT NULL THEN problem
                     WHEN array_contains(s.held_files, c.file_name) THEN 'SHRANK_OVER_10_PERCENT' END AS hold_reason
    FROM compared c LEFT JOIN shrunk s ON c.source = s.source
)
SELECT source, period_date, period_hour, file_name, expected_count, actual_count,
    CASE WHEN hold_reason IS NOT NULL THEN 'HELD'
         WHEN row_number() OVER (PARTITION BY source, period_date, period_hour, hold_reason IS NULL
                                 ORDER BY exported_at DESC) = 1 THEN 'ACCEPTED'
         ELSE 'SUPERSEDED' END AS status,
    hold_reason, approved_by, exported_at
FROM judged
"""

AUDITED_TABLES = {
    "nos": "network_events_raw",
    "rvms": "recharge_events_raw",
    "brms": "brms_billing_raw",
    "crm_dealers": "crm_dealers_raw",
    "crm_subscribers": "crm_subscribers_raw",
    "crm_activations": "crm_activations_raw",
    "crm_port_events": "crm_port_events_raw",
    "tower_reference": "tower_reference_raw",
}


def audit_landing():
    """The audit, worked out from Bronze alone, so any table can use it."""
    files = " UNION ALL ".join(
        f"SELECT '{source}' AS source, _source_file_name AS file_name, count(*) AS actual_count "
        f"FROM {BRONZE}.{table} GROUP BY _source_file_name"
        for source, table in AUDITED_TABLES.items()
    )
    return spark.sql(LANDING_AUDIT_SQL.format(manifests=f"{BRONZE}.landing_manifests_raw", files=f"({files})"))


@dp.materialized_view(
    name="landing_audit",
    comment="Every delivered file, whether Silver used it, and why not if it was held.",
    table_properties=SILVER,
)
@dp.expect("not_held", "status <> 'HELD'")  # a failure here needs a person to look at hold_reason
def landing_audit():
    return audit_landing()


def accepted_rows(source):
    """Bronze rows of one source, from accepted files only."""
    accepted = audit_landing().where((col("source") == source) & (col("status") == "ACCEPTED"))
    return spark.read.table(f"{BRONZE}.{AUDITED_TABLES[source]}").join(
        broadcast(accepted.select(col("file_name").alias("_source_file_name"))), "_source_file_name", "left_semi"
    )


def with_snapshot_date(source):
    """Accepted CRM snapshots with their date, read from the file name (crm_dealers_YYYYMMDD__...)."""
    return accepted_rows(source).withColumn(
        "snapshot_date", to_date(regexp_extract("_source_file_name", r"(\d{8})", 1), "yyyyMMdd")
    )


def latest_snapshot(source):
    """Rows from the newest accepted CRM snapshot. Bronze keeps every daily full extract."""
    df = with_snapshot_date(source)
    newest = df.agg(max_("snapshot_date").alias("snapshot_date"))
    return df.join(newest, "snapshot_date")


def snapshot_feed(source, prepare):
    """Source function for a history table: hands over CRM snapshots one at a time, oldest first.

    prepare(df) picks and types the columns to track. Any difference in them starts
    a new version, so file details must not be among them.
    """
    def next_snapshot(last_version):
        snapshots = with_snapshot_date(source).withColumn("version", expr("string(snapshot_date)"))
        if last_version is not None:
            snapshots = snapshots.where(col("version") > last_version)
        version = snapshots.selectExpr("min(version) AS version").first()["version"]
        if version is None:
            return None  # no more snapshots
        return prepare(snapshots.where(col("version") == version)), version
    return next_snapshot


def with_validity(history_table, source):
    """Add valid_from, valid_to, is_current and the source file to a history table.

    To find the version for a date: date >= valid_from AND (valid_to IS NULL OR date < valid_to)
    """
    files = with_snapshot_date(source).groupBy("snapshot_date").agg(max_("_source_file_name").alias("_source_file_name"))
    first = files.agg(expr("min(snapshot_date)").alias("first_snapshot_date"))
    return (
        spark.read.table(history_table)
            .withColumn("snapshot_date", expr("CAST(__START_AT AS DATE)"))
            .join(files, "snapshot_date", "left")
            .crossJoin(first)
            # History starts at our first snapshot, which is later than most events.
            # Those first versions count as valid from the beginning.
            .withColumn("valid_from", expr(
                "CASE WHEN snapshot_date = first_snapshot_date THEN DATE'1900-01-01' ELSE snapshot_date END"))
            .withColumn("valid_to", expr("CAST(__END_AT AS DATE)"))
            .withColumn("is_current", expr("__END_AT IS NULL"))
            .drop("__START_AT", "__END_AT", "first_snapshot_date")
    )


def latest_per_key(df, key, *tie_breaks):
    """One row per key, from the newest file, so a re-sent file can't count twice.

    Rows without a key are all kept here. They are not copies of each other, and
    the table's own rule decides whether to drop or flag them.
    """
    newest_first = Window.partitionBy(key).orderBy(
        col("_source_file_modification_time").desc_nulls_last(), col("_source_file_name").desc(), *tie_breaks
    )
    return (
        df.withColumn("_rank", row_number().over(newest_first))
            .where(col(key).isNull() | (col("_rank") == 1))
            .drop("_rank")
    )


def subscriber_on_day(columns):
    """Subscriber versions, renamed so they can be joined to events on number and day."""
    return broadcast(spark.read.table("subscriber_history").select(
        col("msisdn_hash").alias("held_number"), "valid_from", "valid_to", *columns
    ))


THAT_DAY = "event_date >= valid_from AND (valid_to IS NULL OR event_date < valid_to)"


def add_subscriber_and_location(events, cell_column):
    """Add whoever held the number that day, and the state and LGA the cell had that day.

    LEFT joins: an event that matches nothing keeps its row with NULLs and is
    flagged. Both lookups match at most one row, so no event can be repeated.
    """
    cells = spark.read.table("cell_towers").select(
        col("cell_id").alias("listed_cell"), "state_code", "lga", "valid_from", "valid_to")
    return (
        events.join(subscriber_on_day(["subscriber_id"]), expr(f"msisdn_hash = held_number AND {THAT_DAY}"), "left")
            .drop("held_number", "valid_from", "valid_to")
            .join(broadcast(cells), expr(f"{cell_column} = listed_cell AND {THAT_DAY}"), "left")
            .drop("listed_cell", "valid_from", "valid_to")
    )


# ── CRM: Subscribers ─────────────────────────────────────────────────────────
def one_record_per_number(snapshots):
    """Resolve CRM duplicates within each snapshot: the latest activation wins.

    Usage joins on msisdn_hash, so a second row for the same number would count
    its usage twice. CRM, NOS, RVMS and BRMS all send the same keyed hash.
    """
    same_number = Window.partitionBy("snapshot_date", "msisdn_hash")
    newest_first = same_number.orderBy(col("activation_date").desc_nulls_last(), col("Name").desc())
    return (
        snapshots
            .withColumn("activation_date", expr("try_cast(Activation_Date__c AS DATE)"))
            .withColumn("crm_record_count", count("*").over(same_number))
            .withColumn("_rank", row_number().over(newest_first))
            .where("_rank = 1")
            .select(
                col("Name").alias("subscriber_id"),
                "msisdn_hash",
                col("Subscriber_Segment__c").alias("segment"),
                col("Tariff_Plan_ID__c").alias("tariff_plan_id"),
                col("Home_State_Code__c").alias("home_state_code"),
                col("Home_LGA_Code__c").alias("home_lga"),
                "activation_date",
                col("Status__c").alias("status"),
                col("Dealer_ID__c").alias("dealer_id"),
                "crm_record_count",  # above 1 means duplicates were resolved
                "snapshot_date",
                "_source_file_name",
            )
    )


@dp.materialized_view(
    name="subscribers",
    comment="Current subscriber per phone number. Duplicate CRM records resolved to the latest activation. MSISDN hashed.",
    table_properties=SILVER,
)
@dp.expect_or_drop("has_subscriber_id", "subscriber_id IS NOT NULL")
@dp.expect("has_tariff_plan", "tariff_plan_id IS NOT NULL")  # without a plan, Q1 cannot price the usage
@dp.expect("valid_segment", "segment IS NOT NULL AND segment IN ('PREPAID', 'POSTPAID', 'ENTERPRISE')")
@dp.expect("valid_status", "status IS NOT NULL AND status IN ('ACTIVE', 'SUSPENDED', 'TERMINATED', 'PORTED_OUT')")
@dp.expect("valid_activation_date", "activation_date IS NOT NULL")
@dp.expect("has_location", "home_state_code IS NOT NULL AND home_lga IS NOT NULL")
def subscribers():
    return one_record_per_number(latest_snapshot("crm_subscribers"))


# History per phone number, not per customer. A plan change must not reprice past
# usage, and when a number is reassigned, each call belongs to whoever held it then.
def subscriber_versions(snapshot):
    return one_record_per_number(snapshot).where("msisdn_hash IS NOT NULL AND subscriber_id IS NOT NULL").drop(
        "crm_record_count", "snapshot_date", "_source_file_name"
    )


dp.create_streaming_table(
    name="subscribers_scd2",
    comment="Subscriber versions as Databricks maintains them from the CRM snapshots. Use subscriber_history instead.",
    table_properties=SILVER,
)
dp.create_auto_cdc_from_snapshot_flow(
    target="subscribers_scd2", source=snapshot_feed("crm_subscribers", subscriber_versions),
    keys=["msisdn_hash"], stored_as_scd_type=2,
)


@dp.materialized_view(
    name="subscriber_history",
    comment="Who held each phone number, on which plan and segment, and when. valid_to is the first day it no longer applies.",
    table_properties=SILVER,
)
@dp.expect("has_tariff_plan", "tariff_plan_id IS NOT NULL")
def subscriber_history():
    return with_validity("subscribers_scd2", "crm_subscribers")


# ── CRM: SIM Activations ─────────────────────────────────────────────────────
@dp.materialized_view(
    name="sim_activations",
    comment="One row per SIM activation from the latest CRM snapshot, with the commission paid.",
    table_properties=SILVER_WITH_TIMES,
)
@dp.expect_or_drop("has_activation_id", "activation_id IS NOT NULL")
@dp.expect("has_subscriber", "subscriber_id IS NOT NULL")
@dp.expect("has_dealer", "dealer_id IS NOT NULL")
@dp.expect("valid_activation_time", "activated_at IS NOT NULL")
@dp.expect("valid_commission", "commission_ngn IS NOT NULL AND commission_ngn >= 0")
def sim_activations():
    return (
        latest_snapshot("crm_activations")
            # Salesforce labels this +0000, but it is Lagos clock time like every
            # other source. Drop the label rather than convert, or activations
            # near midnight would move to the wrong day.
            .withColumn("activated_at", expr("try_cast(substr(Activation_Timestamp__c, 1, 19) AS TIMESTAMP_NTZ)"))
            .select(
                col("Name").alias("activation_id"),
                col("Subscriber_ID__c").alias("subscriber_id"),
                col("Dealer_ID__c").alias("dealer_id"),
                col("State_Code__c").alias("state_code"),
                col("LGA_Code__c").alias("lga"),
                col("SIM_Type__c").alias("sim_type"),
                expr("try_cast(Activation_Commission_NGN__c AS DECIMAL(12,2))").alias("commission_ngn"),
                "activated_at",
                to_date("activated_at").alias("activation_date"),
                "snapshot_date",
                "_source_file_name",
            )
    )


# ── CRM: Port Events ─────────────────────────────────────────────────────────
@dp.materialized_view(
    name="port_events",
    comment="One row per request to bring a number in from another network (IN) or take it to one (OUT). Only COMPLETED ones moved.",
    table_properties=SILVER,
)
@dp.expect_or_drop("has_port_event_id", "port_event_id IS NOT NULL")
@dp.expect("has_subscriber", "subscriber_id IS NOT NULL")
@dp.expect("valid_direction", "direction IS NOT NULL AND direction IN ('IN', 'OUT')")
@dp.expect("valid_status", "status IS NOT NULL AND status IN ('COMPLETED', 'REJECTED', 'PENDING')")
@dp.expect("completed_has_date", "(status <=> 'COMPLETED') = (completed_date IS NOT NULL)")
def port_events():
    return latest_snapshot("crm_port_events").select(
        col("Name").alias("port_event_id"),
        col("Subscriber_ID__c").alias("subscriber_id"),
        col("Direction__c").alias("direction"),
        col("Other_Network__c").alias("other_network"),
        col("Status__c").alias("status"),
        expr("try_cast(Requested_Date__c AS DATE)").alias("requested_date"),
        expr("try_cast(Completed_Date__c AS DATE)").alias("completed_date"),
        "snapshot_date",
        "_source_file_name",
    )


# ── Reference: Cell Towers ───────────────────────────────────────────────────
# LGA names repeat across states, so always join location on state AND LGA.
#
# The network team sends the full list each month. A cell gets a new version when its
# location changes, and is closed when it leaves the list. Its first version counts from
# the beginning, because a new tower may carry calls before the next list names it.
# Worked out from every accepted list each time, so a corrected older list also corrects
# the calls of its month. tests/databricks/test_cell_history.py runs it on made-up lists.
CELL_HISTORY_SQL = """
WITH cells AS (
    SELECT * FROM {lists} JOIN (
        SELECT list_date, lag(list_date) OVER (ORDER BY list_date) AS previous_list, lead(list_date) OVER (ORDER BY list_date) AS next_list
        FROM (SELECT DISTINCT list_date FROM {lists})) USING (list_date)
    QUALIFY row_number() OVER (PARTITION BY list_date, cell_id ORDER BY state_code, lga) = 1
),
compared AS (
    SELECT *, coalesce(lag(list_date) OVER same_cell = previous_list AND lag(state_code) OVER same_cell <=> state_code
                       AND lag(lga) OVER same_cell <=> lga, false) AS is_unchanged
    FROM cells WINDOW same_cell AS (PARTITION BY cell_id ORDER BY list_date)
),
numbered AS (
    SELECT *, count_if(NOT is_unchanged) OVER (PARTITION BY cell_id ORDER BY list_date) AS version FROM compared
)
SELECT cell_id, state_code, max_by(state_name, list_date) AS state_name, lga,
    if(version = 1, DATE'1900-01-01', min(list_date)) AS valid_from,
    max_by(next_list, list_date) AS valid_to,
    max_by(next_list, list_date) IS NULL AS is_current,
    min_by(_source_file_name, list_date) AS _source_file_name
FROM numbered GROUP BY cell_id, version, state_code, lga
"""


@dp.materialized_view(
    name="cell_towers",
    comment="Where each cell was, and when. Gives each event its location. valid_to is the first day it no longer applies.",
    table_properties=SILVER,
)
@dp.expect_or_drop("has_cell_id", "cell_id IS NOT NULL")
@dp.expect("has_location", "state_code IS NOT NULL AND lga IS NOT NULL")
def cell_towers():
    return spark.sql(CELL_HISTORY_SQL.format(lists=f"""(
        SELECT cell_id, state_code, state_name, lga_code AS lga, t._source_file_name, a.period_date AS list_date
        FROM {BRONZE}.tower_reference_raw t JOIN landing_audit a ON a.file_name = t._source_file_name AND a.status = 'ACCEPTED')"""))


# ── Reference: Tariff Rates ──────────────────────────────────────────────────
# Prices Q1. effective_to is NULL for the rate in force now.
@dp.materialized_view(
    name="tariff_rates",
    comment="Naira rate per plan and service, with the dates it applies.",
    table_properties=SILVER,
)
@dp.expect_or_drop("has_key", "tariff_plan_id IS NOT NULL AND service_type IS NOT NULL")
@dp.expect("valid_rate", "rate_ngn IS NOT NULL AND rate_ngn >= 0")
@dp.expect("valid_dates", "effective_from IS NOT NULL AND (effective_to IS NULL OR effective_to >= effective_from)")
def tariff_rates():
    return spark.read.table(f"{BRONZE}.tariff_reference_raw").select(
        "tariff_plan_id",
        "plan_name",
        "service_type",
        "unit",
        expr("try_cast(rate_ngn AS DECIMAL(10,4))").alias("rate_ngn"),
        expr("try_cast(effective_from AS DATE)").alias("effective_from"),
        expr("try_cast(effective_to AS DATE)").alias("effective_to"),
        "_source_file_name",
    )


# ── NOS: Network Events ──────────────────────────────────────────────────────
# is_sim_box is left out on purpose. It is the answer key, so fraud detection
# must not be able to read it.
@dp.materialized_view(
    name="network_events",
    comment="One row per network event, typed, with its subscriber and cell location. is_billable marks outgoing usage.",
    table_properties=SILVER_WITH_TIMES,
)
@dp.expect_or_drop("has_session_id", "session_id IS NOT NULL")
@dp.expect("known_session_id_format", "session_id_format <> 'UNRECOGNISED'")
@dp.expect("has_cdr_id", "cdr_id IS NOT NULL")  # without it, Q1 cannot look for a bill
@dp.expect("has_subscriber", "subscriber_id IS NOT NULL")
@dp.expect("has_location", "state_code IS NOT NULL AND lga IS NOT NULL")
@dp.expect("state_agrees_with_cell", "source_state_code <=> state_code")
@dp.expect("valid_event_type", "event_type IS NOT NULL AND event_type IN ('VOICE_CALL', 'SMS', 'DATA_SESSION')")
@dp.expect("valid_direction", "is_billable IS NOT NULL")
@dp.expect("valid_time", "event_start_ts IS NOT NULL AND event_date <=> to_date(event_start_ts)")
@dp.expect("valid_quantity", """CASE event_type
    WHEN 'VOICE_CALL' THEN coalesce(duration_seconds >= 0, false)
    WHEN 'DATA_SESSION' THEN coalesce(data_volume_kb >= 0, false)
    ELSE true END""")  # the amount Q1 prices: minutes for calls, volume for data
def network_events():
    events = latest_per_key(accepted_rows("nos"), "session_id").select(
        "session_id",
        # The format changed with the 2024 firmware upgrade, and a cell that missed it still writes the old one.
        # Only a label: bills are matched on cdr_id, whatever the format. Anything else isn't guessed at.
        when(col("session_id").rlike("^SES[0-9A-F]{12}$"), "CURRENT")
            .when(col("session_id").rlike("^NCON-[0-9]{8}-[0-9]{6}$"), "PRE_2024")
            .otherwise("UNRECOGNISED").alias("session_id_format"),
        "cdr_id",
        "msisdn_hash",
        "destination_msisdn_hash",
        "event_type",
        "call_direction",
        # Only outgoing (MO) usage is billed. An unknown direction stays NULL,
        # so it is flagged instead of quietly counting as not billable.
        expr("CASE call_direction WHEN 'MO' THEN true WHEN 'MT' THEN false END").alias("is_billable"),
        expr("try_cast(event_start_ts AS TIMESTAMP_NTZ)").alias("event_start_ts"),
        expr("try_cast(event_date AS DATE)").alias("event_date"),
        expr("try_cast(duration_seconds AS INT)").alias("duration_seconds"),
        expr("try_cast(data_volume_kb AS DECIMAL(18,3))").alias("data_volume_kb"),
        "origin_cell_id",
        col("state_code").alias("source_state_code"),
        "firmware_version",
        "_source_file_name",
    )
    return add_subscriber_and_location(events, "origin_cell_id")


# ── RVMS: Recharge Events ────────────────────────────────────────────────────
# Used by Q3: a SIM that is topped up is not dormant.
@dp.materialized_view(
    name="recharge_events",
    comment="One row per recharge, typed, with its subscriber and cell location.",
    table_properties=SILVER_WITH_TIMES,
)
@dp.expect_or_drop("has_event_id", "event_id IS NOT NULL")
@dp.expect("has_subscriber", "subscriber_id IS NOT NULL")
@dp.expect("has_location", "state_code IS NOT NULL AND lga IS NOT NULL")
@dp.expect("state_agrees_with_cell", "source_state_code <=> state_code")
@dp.expect("valid_time", "event_ts IS NOT NULL AND event_date <=> to_date(event_ts)")
@dp.expect("valid_amount", "amount_ngn IS NOT NULL AND amount_ngn >= 0")
@dp.expect("valid_op_type", "op_type IS NOT NULL AND op_type IN ('INSERT', 'UPDATE', 'DELETE')")
def recharge_events():
    # RVMS sends changes, so the last state of each recharge wins. If one file holds
    # several, a delete comes last.
    last_change = expr("CASE op_type WHEN 'DELETE' THEN 0 WHEN 'UPDATE' THEN 1 ELSE 2 END")
    events = latest_per_key(accepted_rows("rvms"), "event_id", last_change).select(
        "event_id",
        "msisdn_hash",
        "event_type",
        "bundle_type",
        "op_type",
        expr("op_type <=> 'DELETE'").alias("is_reversed"),  # kept for the audit trail, never counted as use
        expr("try_cast(amount_ngn AS DECIMAL(12,2))").alias("amount_ngn"),
        expr("try_cast(event_ts AS TIMESTAMP_NTZ)").alias("event_ts"),
        expr("try_cast(event_date AS DATE)").alias("event_date"),
        "redemption_cell_id",
        col("state_code").alias("source_state_code"),
        "_source_file_name",
    )
    return add_subscriber_and_location(events, "redemption_cell_id")


# ── BRMS: Billing Records ────────────────────────────────────────────────────
# A line with no invoice line ID or no CDR ID is kept and flagged. Dropping it would
# hide a billing problem, and usage that was billed could look like leakage.
NOT_A_CHARGE = "('CREDIT_NOTE', 'TAX')"


@dp.materialized_view(
    name="billing_records",
    comment="One row per invoice line, typed: charges, corrections, credit notes and tax. Joins to network_events on cdr_id.",
    table_properties=SILVER,
)
@dp.expect("has_cdr_id", "cdr_id IS NOT NULL OR rating_status <=> 'TAX'")
@dp.expect("has_invoice_line_id", "invoice_line_id IS NOT NULL")
@dp.expect("valid_amount", """rated_amount_ngn IS NOT NULL AND CASE rating_status
    WHEN 'CREDIT_NOTE' THEN rated_amount_ngn <= 0 WHEN 'ADJUSTED' THEN true ELSE rated_amount_ngn >= 0 END""")
@dp.expect("valid_date", "billing_date IS NOT NULL")
@dp.expect("valid_status", "rating_status IS NOT NULL AND rating_status IN ('RATED', 'ADJUSTED', 'CREDIT_NOTE', 'TAX')")
def billing_records():
    return latest_per_key(accepted_rows("brms"), "invoice_line_id").select(
        "invoice_line_id",
        "cdr_id",
        "msisdn_hash",
        "service_type",
        "tariff_plan_id",
        expr("try_cast(rated_amount_ngn AS DECIMAL(12,2))").alias("rated_amount_ngn"),
        expr("try_cast(billing_date AS DATE)").alias("billing_date"),
        "rating_status",
        "_source_file_name",
    )


# ── Q1: Billing Reconciliation ───────────────────────────────────────────────
# Matches on cdr_id, never on subscriber: one subscriber has many events and
# many bills, so that join would multiply rows and hide the gaps.
@dp.materialized_view(
    name="billing_reconciliation",
    comment="One row per billable event: what it should have cost, what was billed and credited, and whether the bill is missing (Q1).",
    table_properties=SILVER,
)
@dp.expect("has_subscriber", "subscriber_id IS NOT NULL AND segment IS NOT NULL")
@dp.expect("has_location", "state_code IS NOT NULL AND lga IS NOT NULL")
@dp.expect("has_price", "expected_amount_ngn IS NOT NULL")  # an unpriced event would make leakage look smaller
@dp.expect("one_bill_per_event", "rated_line_count <= 1")  # a correction may add a line, a second charge may not
@dp.expect("credit_has_charge", "NOT is_credit_without_charge")
def billing_reconciliation():
    billing = spark.read.table("billing_records")

    # One row per CDR, so an event with two invoice lines is not counted twice.
    # Credits are kept apart from the charge, so a refund doesn't look like under-billing.
    # A line of an unknown type counts as a charge: it is flagged, not turned into leakage.
    is_charge = f"coalesce(rating_status, '') NOT IN {NOT_A_CHARGE}"
    bills = billing.where("cdr_id IS NOT NULL").groupBy("cdr_id").agg(
        expr(f"sum(rated_amount_ngn) FILTER (WHERE {is_charge})").alias("billed_amount_ngn"),
        expr("-sum(rated_amount_ngn) FILTER (WHERE rating_status = 'CREDIT_NOTE')").alias("credited_amount_ngn"),
        expr(f"count_if({is_charge})").alias("invoice_line_count"),
        expr("count_if(rating_status = 'RATED')").alias("rated_line_count"),
    )
    # Days whose BRMS file arrived complete. Without this, one late or partial
    # file would look like a whole day of leakage.
    billed_days = spark.read.table("landing_audit").where("source = 'brms' AND status = 'ACCEPTED'").select(
        col("period_date").alias("event_date"), expr("true").alias("bill_file_arrived")
    )

    rates = spark.read.table("tariff_rates").select(
        col("tariff_plan_id").alias("rate_plan_id"), "service_type", "unit", "rate_ngn", "effective_from", "effective_to"
    )
    # The rate in force on the day of the event. effective_to is the last day it applies.
    rate_applies = expr("""tariff_plan_id = rate_plan_id AND event_type = service_type
        AND event_date >= effective_from AND (effective_to IS NULL OR event_date <= effective_to)""")

    return (
        spark.read.table("network_events").where("is_billable")
            .join(subscriber_on_day(["segment", "tariff_plan_id"]), expr(f"msisdn_hash = held_number AND {THAT_DAY}"), "left")  # the plan that day
            .join(broadcast(rates), rate_applies, "left")
            .join(bills, "cdr_id", "left")
            .join(broadcast(billed_days), "event_date", "left")
            .withColumn("expected_amount_ngn", expr("""CAST(round(CASE unit
                WHEN 'MIN' THEN duration_seconds * rate_ngn / 60
                WHEN 'MB' THEN data_volume_kb * rate_ngn / 1024
                WHEN 'SMS' THEN rate_ngn END, 2) AS DECIMAL(12,2))"""))
            .withColumn("invoice_line_count", expr("coalesce(invoice_line_count, 0)"))
            .withColumn("credited_amount_ngn", expr("coalesce(credited_amount_ngn, 0)"))
            # A credit is only a refund if there was a charge. Without one, nothing was
            # collected, so the event stays unbilled and is flagged.
            .withColumn("status", expr("""CASE
                WHEN invoice_line_count > 0 AND credited_amount_ngn > 0 AND credited_amount_ngn >= billed_amount_ngn THEN 'CREDITED'
                WHEN invoice_line_count > 0 THEN 'BILLED'
                WHEN bill_file_arrived THEN 'UNBILLED'
                ELSE 'PENDING' END"""))
            .select(
                "session_id",
                "cdr_id",
                "subscriber_id",
                "segment",
                "tariff_plan_id",
                "event_type",
                "event_date",
                "state_code",  # where the usage happened, not the subscriber's home
                "lga",
                "duration_seconds",
                "data_volume_kb",
                "unit",
                "rate_ngn",
                "status",
                "expected_amount_ngn",
                "billed_amount_ngn",
                # Billed minus expected. Negative means under-billed. NULL if there is no bill.
                expr("billed_amount_ngn - expected_amount_ngn").alias("amount_difference_ngn"),
                "credited_amount_ngn",
                expr("credited_amount_ngn > 0 AND invoice_line_count = 0").alias("is_credit_without_charge"),
                "invoice_line_count",
                expr("coalesce(rated_line_count, 0)").alias("rated_line_count"),
                "_source_file_name",
            )
    )


# ── Q2: SIM Daily Activity ───────────────────────────────────────────────────
# Each signal has its own column, so an analyst can see why a SIM was flagged. All
# four must hold: volume alone also flags legitimate heavy callers.
# tests/databricks/test_fraud_limits.py tries every limit just under, on and just over.
# From the brief:
MAX_OUTGOING_CALLS_PER_DAY = 200  # calls made. Incoming calls have their own signal
MIN_INCOMING_SHARE = 0.05
MAX_ACTIVE_HOURS = 20
LOSS_PER_MINUTE_NGN = 50 - 8      # international rate minus the local rate, both as the brief names them
# Ours, because the brief gives no numbers for "tight". The gap is wide: SIM boxes
# have about 90% of their calls back to back, busy ordinary lines under 20%.
MAX_GAP_SECONDS = 60
MIN_CLUSTERED_SHARE = 0.80


@dp.materialized_view(
    name="sim_daily_activity",
    comment="One row per SIM per day with voice calls: the four SIM box signals, the combined flag and the revenue lost (Q2).",
    table_properties=SILVER,
)
@dp.expect_or_drop("has_key", "msisdn_hash IS NOT NULL AND event_date IS NOT NULL")
@dp.expect("has_subscriber", "subscriber_id IS NOT NULL")
def sim_daily_activity():
    # Per SIM, not per subscriber: SIMs missing from CRM would otherwise all
    # share one NULL subscriber and look like a single very busy SIM.
    in_call_order = Window.partitionBy("msisdn_hash", "event_date").orderBy("event_start_ts", "session_id")
    calls = (
        spark.read.table("network_events").where("event_type = 'VOICE_CALL'")
            .withColumn("ended_at", expr("event_start_ts + make_dt_interval(0, 0, 0, duration_seconds)"))
            .withColumn("previous_ended_at", lag("ended_at").over(in_call_order))
            .withColumn("gap_seconds", expr("timestampdiff(SECOND, previous_ended_at, event_start_ts)"))
    )
    return (
        calls.groupBy("msisdn_hash", "event_date").agg(
                max_("subscriber_id").alias("subscriber_id"),
                count("*").alias("call_count"),
                expr("count_if(call_direction = 'MO')").alias("outgoing_call_count"),
                expr("coalesce(sum(duration_seconds) FILTER (WHERE call_direction = 'MO'), 0)").alias("outgoing_seconds"),
                expr("count_if(call_direction = 'MT') / count(*)").alias("incoming_share"),
                expr(f"count_if(gap_seconds BETWEEN 0 AND {MAX_GAP_SECONDS}) / count(*)").alias("clustered_share"),
                expr("count(DISTINCT hour(event_start_ts))").alias("active_hours"),
                # Where the SIM made most of its calls: where to look for the box.
                expr("mode(struct(state_code, lga), true) FILTER (WHERE call_direction = 'MO' AND lga IS NOT NULL)").alias("main_place"),
            )
            .withColumn("main_state_code", expr("main_place.state_code"))
            .withColumn("main_lga", expr("main_place.lga"))
            .drop("main_place")
            .withColumn("is_high_volume", expr(f"outgoing_call_count > {MAX_OUTGOING_CALLS_PER_DAY}"))
            .withColumn("is_low_incoming", expr(f"incoming_share < {MIN_INCOMING_SHARE}"))
            .withColumn("is_clustered", expr(f"clustered_share >= {MIN_CLUSTERED_SHARE}"))
            .withColumn("is_always_on", expr(f"active_hours > {MAX_ACTIVE_HOURS}"))
            .withColumn("is_suspected_sim_box", expr("is_high_volume AND is_low_incoming AND is_clustered AND is_always_on"))
            # Outgoing calls only: incoming calls are not bypassed traffic. Charged by the second.
            .withColumn("revenue_impact_ngn", expr(
                f"CAST(CASE WHEN is_suspected_sim_box THEN outgoing_seconds * {LOSS_PER_MINUTE_NGN} / 60 ELSE 0 END AS DECIMAL(12,2))"
            ))
    )


# ── Q2: SIM Box Labels (answer key) ──────────────────────────────────────────
# Only for scoring the detection above. No other table may read this one.
@dp.materialized_view(
    name="sim_box_labels",
    comment="Ground truth from the synthetic data: which SIMs are SIM boxes. For scoring only, never a detection input.",
    table_properties=SILVER,
)
@dp.expect_or_drop("has_msisdn_hash", "msisdn_hash IS NOT NULL")
def sim_box_labels():
    return spark.read.table(f"{BRONZE}.network_events_raw").groupBy("msisdn_hash").agg(
        expr("bool_or(try_cast(is_sim_box AS BOOLEAN))").alias("is_sim_box")
    )


# ── Q3: SIM Dormancy ─────────────────────────────────────────────────────────
# Was each activated SIM used in its first 30 days? Gold flags dealers with more
# than 30% of their judgeable SIMs dormant.
DORMANCY_DAYS = 30


@dp.materialized_view(
    name="sim_dormancy",
    comment="One row per SIM activation: whether it was used within 30 days, and the commission paid on it (Q3).",
    table_properties=SILVER,
)
@dp.expect("has_known_subscriber", "is_known_subscriber")
@dp.expect("has_dealer", "dealer_id IS NOT NULL")
@dp.expect("has_window", "window_end_date IS NOT NULL")
@dp.expect("has_commission", "commission_ngn IS NOT NULL")
def sim_dormancy():
    network = spark.read.table("network_events")
    recharges = spark.read.table("recharge_events")

    # Days with all 24 NOS hours. A missing hour could hold a SIM's only call.
    complete_days = spark.read.table("landing_audit").where("status = 'ACCEPTED'").groupBy("period_date").agg(
        expr("count_if(source = 'nos')").alias("nos_hours")
    ).where("nos_hours = 24").select("period_date")

    # The brief's rule: a SIM is used when it makes a call, sends an SMS or uses data.
    # Incoming calls and top-ups are only counted, not treated as use: a dealer can
    # ring or top up a SIM to make it look alive. An event with no direction counts
    # as use, because missing data must not count against a dealer.
    activity = network.select(
        "subscriber_id", "event_date", expr("CASE WHEN call_direction <=> 'MT' THEN 'incoming' ELSE 'used' END").alias("kind")
    ).unionByName(
        recharges.where("NOT is_reversed").select("subscriber_id", "event_date", expr("'top_up'").alias("kind"))
    ).groupBy("subscriber_id", "event_date", "kind").agg(count("*").alias("events"))

    # From the history, so a SIM whose number was later reassigned still counts as known.
    known = spark.read.table("subscriber_history").select("subscriber_id", expr("true").alias("is_known")).distinct()
    activations = (
        spark.read.table("sim_activations")
            .withColumn("window_end_date", expr(f"date_add(activation_date, {DORMANCY_DAYS})"))
            .join(known, "subscriber_id", "left")
            .withColumn("is_known_subscriber", expr("coalesce(is_known, false)"))
    )
    used = (
        activations.select("activation_id", "subscriber_id", "activation_date", "window_end_date")
            .join(activity, "subscriber_id")
            .where("event_date BETWEEN activation_date AND window_end_date")
            .groupBy("activation_id")
            .agg(
                expr("sum(events) FILTER (WHERE kind = 'used')").alias("events_in_window"),
                expr("min(event_date) FILTER (WHERE kind = 'used')").alias("first_activity_date"),
                expr("sum(events) FILTER (WHERE kind = 'incoming')").alias("incoming_in_window"),
                expr("sum(events) FILTER (WHERE kind = 'top_up')").alias("top_ups_in_window"),
            )
    )
    covered = (
        activations.select("activation_id", "activation_date", "window_end_date")
            .join(broadcast(complete_days), expr("period_date BETWEEN activation_date AND window_end_date"))
            .groupBy("activation_id").agg(count("*").alias("complete_days"))
    )
    # The number went to another network before the 30 days were over.
    left = (
        activations.select("activation_id", "subscriber_id", "activation_date", "window_end_date")
            .join(spark.read.table("port_events").where("direction = 'OUT' AND status = 'COMPLETED'")
                      .select("subscriber_id", "completed_date"), "subscriber_id")
            .where("completed_date BETWEEN activation_date AND window_end_date")
            .groupBy("activation_id").agg(expr("min(completed_date)").alias("ported_out_date"))
    )
    return (
        activations.join(used, "activation_id", "left").join(covered, "activation_id", "left").join(left, "activation_id", "left")
            # Every day of the window must be complete. That leaves out SIMs that are
            # too new, and SIMs whose usage may be in a file we don't have.
            .withColumn("has_all_days", expr(f"is_known_subscriber AND coalesce(complete_days = {DORMANCY_DAYS + 1}, false)"))
            # The customer took the number away before using it here, so nobody can say what the
            # SIM would have done. A SIM that was used first is judged as usual: it was not dormant.
            .withColumn("left_unused", expr("has_all_days AND ported_out_date IS NOT NULL AND events_in_window IS NULL"))
            .withColumn("is_judgeable", expr("has_all_days AND NOT left_unused"))
            # NULL means unknown. Missing data must not count against a dealer.
            .withColumn("is_dormant", expr("CASE WHEN events_in_window > 0 THEN false WHEN is_judgeable THEN true END"))
            .select(
                "activation_id",
                "subscriber_id",
                "dealer_id",
                "state_code",
                "lga",
                "sim_type",
                "activation_date",
                "window_end_date",
                "is_known_subscriber",
                "is_judgeable",
                "is_dormant",
                "left_unused",
                "ported_out_date",
                expr("coalesce(events_in_window, 0)").alias("events_in_window"),
                "first_activity_date",
                expr("coalesce(incoming_in_window, 0)").alias("incoming_in_window"),
                expr("coalesce(top_ups_in_window, 0)").alias("top_ups_in_window"),
                "commission_ngn",
                "_source_file_name",
            )
    )


# ── CRM: Dealers (full history, SCD type 2) ──────────────────────────────────
# A dealer's tier and commission rate can change. Keeping each version means a
# commission is judged against the terms on the day, not today's terms.
def dealer_versions(snapshot):
    # Typed here, so a formatting change (0.03 to 0.0300) is not a new version.
    return snapshot.where("Name IS NOT NULL").select(
        col("Name").alias("dealer_id"),
        col("Dealer_Name__c").alias("dealer_name"),
        col("Dealer_Type__c").alias("dealer_type"),
        col("State_Code__c").alias("state_code"),
        col("LGA_Code__c").alias("lga"),
        col("Commission_Tier__c").alias("commission_tier"),
        expr("try_cast(Commission_Rate__c AS DECIMAL(6,4))").alias("commission_rate"),
        col("Status__c").alias("status"),
        expr("try_cast(Activation_Date__c AS DATE)").alias("activation_date"),
    )


dp.create_streaming_table(
    name="dealers_scd2",
    comment="Dealer versions as Databricks maintains them from the daily CRM snapshots. Use the dealers table instead.",
    table_properties=SILVER,
)
dp.create_auto_cdc_from_snapshot_flow(
    target="dealers_scd2", source=snapshot_feed("crm_dealers", dealer_versions), keys=["dealer_id"], stored_as_scd_type=2
)


@dp.materialized_view(
    name="dealers",
    comment="One row per dealer version. valid_to is the first day the version no longer applies, NULL if it still does.",
    table_properties=SILVER,
)
@dp.expect("valid_rate", "commission_rate IS NOT NULL AND commission_rate BETWEEN 0 AND 1")
@dp.expect("valid_tier", "commission_tier IS NOT NULL AND commission_tier IN ('STANDARD', 'SILVER', 'GOLD', 'PLATINUM')")
@dp.expect("has_location", "state_code IS NOT NULL AND lga IS NOT NULL")
@dp.expect("has_status", "status IS NOT NULL")
def dealers():
    return with_validity("dealers_scd2", "crm_dealers")
