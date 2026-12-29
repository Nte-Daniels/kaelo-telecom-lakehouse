# Databricks notebook source
import dlt
from pyspark.sql.functions import col, current_timestamp, lit

# ── Helper: standard source-metadata columns, applied to every Bronze table ──
def add_source_metadata(df):
    return (
        df.withColumn("_source_file", col("_metadata.file_path"))
          .withColumn("_source_file_name", col("_metadata.file_name"))
          .withColumn("_source_file_modification_time", col("_metadata.file_modification_time"))
          .withColumn("_ingested_at", current_timestamp())
    )


# dev or prod. Set on the pipeline as kaelo.catalog. No default on purpose: a
# pipeline without the setting must fail, not quietly read the other environment.
CATALOG = spark.conf.get("kaelo.catalog")
LANDING = f"/Volumes/{CATALOG}/bronze/raw_landing"


# ── BRMS: Billing Records ────────────────────────────────────────────────
BRMS_PATH = f"{LANDING}/brms/"

@dlt.table(
    name="brms_billing_raw",
    comment="Raw BRMS billing records, ingested via Auto Loader from pipe-delimited flat files.",
    table_properties={"quality": "bronze"}
)
@dlt.expect("valid_cdr_id", "cdr_id IS NOT NULL")  # kept + flagged: tax lines and some credit notes have none, and a dropped line makes the file count wrong
@dlt.expect("valid_amount", "rated_amount_ngn >= 0")  # kept + flagged: negative amounts may be legitimate adjustments/credits, not corrupt records
def brms_billing_raw():
    df = (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("header", "true")
            .option("delimiter", "|")
            .option("cloudFiles.schemaLocation", f"{LANDING}/_schemas/brms/")
            .load(BRMS_PATH)
    )
    return add_source_metadata(df)


# ── CRM: Dealers ──────────────────────────────────────────────────────────
# Separate subfolder per object — three independent Auto Loader streams,
# each with a clean ingestion boundary.
#
# IMPORTANT: CRM is a "full daily extract" per the brief — every run
# contains the ENTIRE dealer/subscriber/activation population, not just
# changes. Bronze will therefore legitimately accumulate repeated
# snapshots of the same Id across multiple _source_file values over time.
# This is correct Bronze behavior, not a duplication bug — do NOT
# deduplicate here. Silver is responsible for determining current state
# (or building proper SCD2 history, as required for dealer records per
# the brief) using _source_file / extract date as the snapshot marker.
CRM_DEALERS_PATH = f"{LANDING}/crm/dealers/"

@dlt.table(
    name="crm_dealers_raw",
    comment="Raw dealer records from Salesforce CRM full daily extract. Contains repeated snapshots across runs by design — see module docstring.",
    table_properties={"quality": "bronze"}
)
@dlt.expect_or_drop("valid_dealer_id", "Id IS NOT NULL")  # Salesforce's own immutable record ID, not the business-assigned Name field
def crm_dealers_raw():
    df = (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.schemaLocation", f"{LANDING}/_schemas/crm_dealers/")
            .load(CRM_DEALERS_PATH)
    )
    return add_source_metadata(df)


# ── CRM: Subscribers ──────────────────────────────────────────────────────
# The export replaces the phone number by a keyed hash (src/ingestion/privacy.py),
# so the raw number is not in the landed file, this table or its history.
CRM_SUBSCRIBERS_PATH = f"{LANDING}/crm/subscribers/"

@dlt.table(
    name="crm_subscribers_raw",
    comment="Raw subscriber records from Salesforce CRM full daily extract. Contains repeated snapshots across runs by design.",
    table_properties={"quality": "bronze"}
)
@dlt.expect_or_drop("valid_subscriber_id", "Id IS NOT NULL")
@dlt.expect_or_drop("valid_msisdn", "msisdn_hash IS NOT NULL")
def crm_subscribers_raw():
    df = (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.schemaLocation", f"{LANDING}/_schemas/crm_subscribers/")
            .load(CRM_SUBSCRIBERS_PATH)
    )
    return add_source_metadata(df)


# ── CRM: SIM Activations ──────────────────────────────────────────────────
CRM_ACTIVATIONS_PATH = f"{LANDING}/crm/activations/"

@dlt.table(
    name="crm_activations_raw",
    comment="Raw SIM activation records from Salesforce CRM full daily extract. Contains repeated snapshots across runs by design.",
    table_properties={"quality": "bronze"}
)
@dlt.expect_or_drop("valid_activation_id", "Id IS NOT NULL")
def crm_activations_raw():
    df = (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.schemaLocation", f"{LANDING}/_schemas/crm_activations/")
            .load(CRM_ACTIVATIONS_PATH)
    )
    return add_source_metadata(df)


# ── CRM: Port Events ──────────────────────────────────────────────────────
CRM_PORT_EVENTS_PATH = f"{LANDING}/crm/port_events/"

@dlt.table(
    name="crm_port_events_raw",
    comment="Raw port-in and port-out requests from Salesforce CRM full daily extract. Contains repeated snapshots across runs by design.",
    table_properties={"quality": "bronze"}
)
@dlt.expect_or_drop("valid_port_event_id", "Id IS NOT NULL")
def crm_port_events_raw():
    df = (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.schemaLocation", f"{LANDING}/_schemas/crm_port_events/")
            .load(CRM_PORT_EVENTS_PATH)
    )
    return add_source_metadata(df)


# ── NOS: Network Events ───────────────────────────────────────────────────
# Bronze captures raw fields + source metadata only. The session_id format
# changed in a 2024 firmware upgrade; Silver tells the two formats apart.
NOS_PATH = f"{LANDING}/nos/"

@dlt.table(
    name="network_events_raw",
    comment="Raw NOS network events, ingested via Auto Loader from hourly incremental files. Session_id format classification is deferred to Silver.",
    table_properties={"quality": "bronze"}
)
@dlt.expect_or_drop("valid_session_id", "session_id IS NOT NULL")
@dlt.expect("valid_cdr_id", "cdr_id IS NOT NULL")  # kept + flagged: an event with no CDR may itself be leakage
@dlt.expect("valid_call_direction", "call_direction IN ('MO', 'MT') AND call_direction IS NOT NULL")  # Q1 filters to MO, so a bad value would silently drop out
@dlt.expect("valid_duration", "duration_seconds >= 0")
def network_events_raw():
    df = (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.schemaLocation", f"{LANDING}/_schemas/nos/")
            .load(NOS_PATH)
    )
    return add_source_metadata(df)


# ── RVMS: Recharge Events ─────────────────────────────────────────────────
RVMS_PATH = f"{LANDING}/rvms/"

@dlt.table(
    name="recharge_events_raw",
    comment="Raw RVMS recharge events, ingested via Auto Loader. Exported at daily grain for this backfill; true CDC/watermark tracking is a known gap for the daily-injection phase (see Constraints Log).",
    table_properties={"quality": "bronze"}
)
@dlt.expect_or_drop("valid_event_id", "event_id IS NOT NULL")
@dlt.expect("valid_amount", "amount_ngn >= 0")
def recharge_events_raw():
    df = (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.schemaLocation", f"{LANDING}/_schemas/rvms/")
            .load(RVMS_PATH)
    )
    return add_source_metadata(df)


# ── Tower Reference (static dimension, not a streaming source) ───────────
# Explicit file path, not a folder. Metadata columns are set deterministically
# via lit() rather than relying on _metadata being available on a batch
# spark.read — this avoids depending on runtime-specific behavior that
# hasn't been independently verified.
TOWER_PATH = f"{LANDING}/reference/tower_reference.csv"

@dlt.table(
    name="tower_reference_raw",
    comment="Static cell tower reference table (cell_id -> LGA/State), used to resolve origin_cell_id/redemption_cell_id in NOS and RVMS. Population-weighted synthetic distribution, not geographically precise — see Constraints Log.",
    table_properties={"quality": "bronze"}
)
def tower_reference_raw():
    return (
        spark.read
            .format("csv")
            .option("header", "true")
            .load(TOWER_PATH)
            .withColumn("_source_file", lit(TOWER_PATH))
            .withColumn("_source_file_name", lit("tower_reference.csv"))
            .withColumn("_source_file_modification_time", lit(None).cast("timestamp"))
            .withColumn("_ingested_at", current_timestamp())
    )


# ── Tariff Reference (static dimension, same pattern as towers) ──────────
# Prices unbilled usage in Q1. A missing plan or rate is flagged, not dropped:
# dropping it would silently price that usage at nothing.
TARIFF_PATH = f"{LANDING}/reference/tariff_reference.csv"

@dlt.table(
    name="tariff_reference_raw",
    comment="Tariff rates in naira per plan and service, with effective dates. Only outgoing (MO) usage is billed.",
    table_properties={"quality": "bronze"}
)
@dlt.expect("valid_tariff_plan_id", "tariff_plan_id IS NOT NULL")
@dlt.expect("valid_rate", "rate_ngn IS NOT NULL AND CAST(rate_ngn AS DOUBLE) >= 0")
def tariff_reference_raw():
    return (
        spark.read
            .format("csv")
            .option("header", "true")
            .load(TARIFF_PATH)
            .withColumn("_source_file", lit(TARIFF_PATH))
            .withColumn("_source_file_name", lit("tariff_reference.csv"))
            .withColumn("_source_file_modification_time", lit(None).cast("timestamp"))
            .withColumn("_ingested_at", current_timestamp())
    )


# ── Landing Manifests ─────────────────────────────────────────────────────
# Each export sends a manifest after its data files, listing every file and its
# record count. Silver compares these with what actually arrived. The schema is
# fixed because approvals are rare, and their columns must exist before the first.
MANIFEST_PATH = f"{LANDING}/manifests/"
MANIFEST_SCHEMA = """
    record_type STRING, source STRING, extract_name STRING, file_name STRING, period_date DATE, period_hour INT,
    record_count BIGINT, content_sha256 STRING, exported_at TIMESTAMP, approved_by STRING, approval_reason STRING
"""

@dlt.table(
    name="landing_manifests_raw",
    comment="What each export says it delivered: file, period and record count. Also holds approvals of CRM snapshots that shrank.",
    table_properties={"quality": "bronze"}
)
@dlt.expect("valid_record_type", "record_type IS NOT NULL AND record_type IN ('MANIFEST', 'APPROVAL')")
def landing_manifests_raw():
    df = (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "json")
            .schema(MANIFEST_SCHEMA)
            .load(MANIFEST_PATH)
    )
    return add_source_metadata(df)
