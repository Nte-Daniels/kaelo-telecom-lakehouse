# Databricks notebook source
# Silver: clean, typed, joined data. Design and reasons: docs/SILVER_DESIGN.md
#
# Policy, same as Bronze: drop a row only when its key is missing, otherwise
# keep and flag it. try_cast turns a bad value into NULL, which the
# expectations then count, instead of failing the whole run.
from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql.functions import col, count, expr, max as max_, regexp_extract, row_number, sha2, to_date

BRONZE = "kaelo_dev.bronze"
SILVER = {"quality": "silver"}
# Source times are Lagos clock times with no zone. TIMESTAMP_NTZ stores them as
# they are, so no session setting can shift them. Delta needs it switched on.
SILVER_WITH_TIMES = {**SILVER, "delta.feature.timestampNtz": "supported"}


def latest_snapshot(table):
    """Rows from the newest CRM snapshot. Bronze keeps every daily full extract.

    The date comes from the file name (crm_subscribers_YYYYMMDD.json). A name
    without a date fails the run: guessing which snapshot is newest is worse.
    """
    df = spark.read.table(f"{BRONZE}.{table}").withColumn(
        "snapshot_date", to_date(regexp_extract("_source_file_name", r"(\d{8})", 1), "yyyyMMdd")
    )
    newest = df.agg(max_("snapshot_date").alias("snapshot_date"))
    return df.join(newest, "snapshot_date")


# ── CRM: Subscribers (current record only) ───────────────────────────────────
# One row per phone number. Usage joins on msisdn_hash, so a second row for the
# same number would count its usage twice. The raw number stops here.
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
    same_number = Window.partitionBy("MSISDN__c")
    newest_first = same_number.orderBy(col("activation_date").desc_nulls_last(), col("Name").desc())
    return (
        latest_snapshot("crm_subscribers_raw")
            .withColumn("activation_date", expr("try_cast(Activation_Date__c AS DATE)"))
            .withColumn("crm_record_count", count("*").over(same_number))
            .withColumn("_rank", row_number().over(newest_first))
            .where("_rank = 1")
            .select(
                col("Name").alias("subscriber_id"),
                sha2(col("MSISDN__c"), 256).alias("msisdn_hash"),  # same hash as NOS and RVMS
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
        latest_snapshot("crm_activations_raw")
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


# ── Reference: Cell Towers ───────────────────────────────────────────────────
# LGA names repeat across states, so always join location on state AND LGA.
@dp.materialized_view(
    name="cell_towers",
    comment="Cell to state and LGA lookup. Gives each network event its location.",
    table_properties=SILVER,
)
@dp.expect_or_drop("has_cell_id", "cell_id IS NOT NULL")
@dp.expect("has_location", "state_code IS NOT NULL AND lga IS NOT NULL")
def cell_towers():
    return spark.read.table(f"{BRONZE}.tower_reference_raw").select(
        "cell_id", "state_code", "state_name", col("lga_code").alias("lga"), "_source_file_name"
    )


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
