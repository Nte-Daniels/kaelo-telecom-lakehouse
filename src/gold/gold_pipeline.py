# Databricks notebook source
# Gold: the brief's ten dashboard metrics. Design and reasons: docs/GOLD_DESIGN.md
#
# Gold adds up, ranks and compares what Silver decided. The only rule applied
# here is the dealer threshold, because it needs a total per dealer.
# No phone number, hash or name may leave Silver: every table picks its columns.
from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql.functions import broadcast, col, expr, row_number

# dev or prod. Set on the pipeline as kaelo.catalog. No default on purpose: a
# pipeline without the setting must fail, not quietly read the other environment.
CATALOG = spark.conf.get("kaelo.catalog")
SILVER = f"{CATALOG}.silver"
GOLD = {"quality": "gold"}

ROLLING_DAYS = 30
DORMANCY_DAYS = 30           # a SIM is judged this many days after activation
MAX_DORMANT_SHARE = 0.30
SMALL_SAMPLE = 5


def every_day():
    """One row per day from the first to the last day of network data, gaps included.

    has_all_hours: all 24 network files were accepted. has_bills: so was the billing file.
    """
    return spark.sql(f"""
        SELECT day, coalesce(nos_hours = 24, false) AS has_all_hours, coalesce(bill_files = 1, false) AS has_bills,
               datediff(day, first_day) + 1 AS day_number
        FROM (SELECT min(event_date) AS first_day, explode(sequence(min(event_date), max(event_date))) AS day
              FROM {SILVER}.network_events)
        LEFT JOIN (SELECT period_date, count_if(source = 'nos') AS nos_hours, count_if(source = 'brms') AS bill_files
                   FROM {SILVER}.landing_audit WHERE status = 'ACCEPTED' GROUP BY period_date) ON day = period_date
    """)


# ── Q1: Unbilled usage ───────────────────────────────────────────────────────
@dp.materialized_view(
    name="unbilled_usage",
    comment="Billable usage per day, customer segment, state, LGA and service: how much was billed, credited and never billed (Q1).",
    table_properties=GOLD,
)
@dp.expect("has_group", "segment IS NOT NULL AND state_code IS NOT NULL AND lga IS NOT NULL AND event_type IS NOT NULL")
def unbilled_usage():
    return spark.read.table(f"{SILVER}.billing_reconciliation").groupBy(
        "event_date", "segment", "state_code", "lga", "event_type"
    ).agg(
        expr("count(*)").alias("billable_event_count"),
        expr("count_if(status = 'BILLED')").alias("billed_event_count"),
        expr("count_if(status = 'CREDITED')").alias("credited_event_count"),
        expr("count_if(status = 'UNBILLED')").alias("unbilled_event_count"),
        expr("count_if(status = 'PENDING')").alias("pending_event_count"),
        expr("sum(expected_amount_ngn)").alias("expected_amount_ngn"),
        expr("coalesce(sum(billed_amount_ngn), 0)").alias("billed_amount_ngn"),
        expr("sum(credited_amount_ngn)").alias("credited_amount_ngn"),
        expr("coalesce(sum(expected_amount_ngn) FILTER (WHERE status = 'UNBILLED'), 0)").alias("unbilled_amount_ngn"),
    )


@dp.materialized_view(
    name="unbilled_segments",
    comment="Unbilled usage of the last 30 days per customer segment, tariff plan and state, ranked by number of events (Q1).",
    table_properties=GOLD,
)
@dp.expect("has_group", "segment IS NOT NULL AND tariff_plan_id IS NOT NULL AND state_code IS NOT NULL")
def unbilled_segments():
    usage = spark.read.table(f"{SILVER}.billing_reconciliation")
    period = usage.agg(expr("max(event_date)").alias("window_end_date")).withColumn(
        "window_start_date", expr(f"date_sub(window_end_date, {ROLLING_DAYS - 1})")
    )
    suspects = spark.read.table(f"{SILVER}.sim_daily_activity").where("is_suspected_sim_box").select(
        "subscriber_id", "event_date", expr("true").alias("is_suspect")
    )
    ranked = Window.orderBy(
        col("unbilled_event_count").desc(), col("unbilled_amount_ngn").desc(), "segment", "tariff_plan_id", "state_code"
    )
    return (
        usage.where("status = 'UNBILLED'").crossJoin(broadcast(period)).where("event_date >= window_start_date")
            .join(broadcast(suspects), ["subscriber_id", "event_date"], "left")
            .groupBy("window_start_date", "window_end_date", "segment", "tariff_plan_id", "state_code").agg(
                expr("count(*)").alias("unbilled_event_count"),
                expr("sum(expected_amount_ngn)").alias("unbilled_amount_ngn"),
                expr("count(DISTINCT subscriber_id)").alias("customer_count"),
                # High here means fraud, not a billing fault.
                expr("count_if(is_suspect)").alias("sim_box_event_count"),
            )
            .withColumn("volume_rank", row_number().over(ranked))
    )


# ── Q2: SIM boxes ────────────────────────────────────────────────────────────
@dp.materialized_view(
    name="sim_box_candidates",
    comment="One row per suspected SIM box and day: where it operates, the signals that flagged it, and the revenue lost (Q2).",
    table_properties=GOLD,
)
@dp.expect("has_subscriber", "subscriber_id IS NOT NULL")
@dp.expect("has_location", "state_code IS NOT NULL AND lga IS NOT NULL")
def sim_box_candidates():
    holders = spark.read.table(f"{SILVER}.subscriber_history").select(
        col("msisdn_hash").alias("held_number"), "valid_from", "valid_to", "segment", col("dealer_id").alias("activating_dealer_id")
    )
    return (
        spark.read.table(f"{SILVER}.sim_daily_activity").where("is_suspected_sim_box")
            .withColumn("first_flagged_date", expr("min(event_date) OVER (PARTITION BY msisdn_hash)"))
            .join(broadcast(holders), expr("""msisdn_hash = held_number AND event_date >= valid_from
                AND (valid_to IS NULL OR event_date < valid_to)"""), "left")
            .select(
                "subscriber_id",
                "event_date",
                "first_flagged_date",
                col("main_state_code").alias("state_code"),  # where the SIM made most of its calls that day
                col("main_lga").alias("lga"),
                "segment",
                "activating_dealer_id",
                "call_count",
                "outgoing_call_count",
                "outgoing_seconds",
                "incoming_share",
                "clustered_share",
                "active_hours",
                col("revenue_impact_ngn").alias("loss_ngn"),
            )
    )


@dp.materialized_view(
    name="sim_box_daily",
    comment="Per day: active SIM box candidates, their cost, and new candidates against the average of the 7 days before (Q2).",
    table_properties=GOLD,
)
def sim_box_daily():
    per_day = spark.read.table("sim_box_candidates").groupBy(col("event_date").alias("day")).agg(
        expr("count(*)").alias("active_candidate_count"),
        expr("count_if(event_date = first_flagged_date)").alias("first_seen"),
        expr("sum(loss_ngn)").alias("loss_ngn"),
    )
    week_before = Window.orderBy("day").rowsBetween(-7, -1)
    return (
        every_day().join(per_day, "day", "left")
            # On the first day of data every candidate looks new, so the count is unknown, not 5.
            .withColumn("new_candidate_count", expr("CASE WHEN day_number > 1 THEN coalesce(first_seen, 0) END"))
            .withColumn("known_days", expr("count(new_candidate_count)").over(week_before))
            .withColumn("week_average", expr("avg(new_candidate_count)").over(week_before))
            .select(
                col("day").alias("event_date"),
                expr("coalesce(active_candidate_count, 0)").alias("active_candidate_count"),
                expr("CAST(coalesce(loss_ngn, 0) AS DECIMAL(14,2))").alias("loss_ngn"),
                "new_candidate_count",
                expr("CASE WHEN known_days = 7 THEN round(week_average, 2) END").alias("new_candidates_7d_average"),
                col("has_all_hours").alias("is_complete"),
            )
    )


# ── Q3: Dealers ──────────────────────────────────────────────────────────────
@dp.materialized_view(
    name="dormant_sims",
    comment="One row per judged SIM that was never used in its first 30 days, with the dealer's terms on the activation date (Q3).",
    table_properties=GOLD,
)
@dp.expect("has_dealer_terms", "dealer_tier_at_activation IS NOT NULL")
def dormant_sims():
    terms = spark.read.table(f"{SILVER}.dealers").select(
        col("dealer_id").alias("terms_dealer_id"), "valid_from", "valid_to",
        col("commission_tier").alias("dealer_tier_at_activation"), col("commission_rate").alias("dealer_rate_at_activation"),
    )
    return (
        spark.read.table(f"{SILVER}.sim_dormancy").where("is_judgeable AND is_dormant")
            .join(broadcast(terms), expr("""dealer_id = terms_dealer_id AND activation_date >= valid_from
                AND (valid_to IS NULL OR activation_date < valid_to)"""), "left")
            .select(
                "activation_id",
                "subscriber_id",
                "dealer_id",
                "activation_date",
                col("window_end_date").alias("judged_date"),
                "state_code",
                "lga",
                "sim_type",
                "commission_ngn",
                "dealer_tier_at_activation",
                "dealer_rate_at_activation",
                "incoming_in_window",
                "top_ups_in_window",
                "_source_file_name",
            )
    )


@dp.materialized_view(
    name="dealer_risk",
    comment="One row per dealer who activated SIMs: share of judged SIMs that are dormant, the flag, and commission on dormant SIMs (Q3).",
    table_properties=GOLD,
)
@dp.expect("has_dealer_details", "dealer_state_code IS NOT NULL")
def dealer_risk():
    current = spark.read.table(f"{SILVER}.dealers").where("is_current").select(
        "dealer_id",
        col("state_code").alias("dealer_state_code"),
        col("lga").alias("dealer_lga"),
        "dealer_type",
        col("status").alias("dealer_status"),
        "commission_tier",
    )
    return (
        spark.read.table(f"{SILVER}.sim_dormancy").groupBy("dealer_id").agg(
                expr("count(*)").alias("activated_sim_count"),
                expr("count_if(is_judgeable)").alias("judged_sim_count"),
                expr("count_if(is_judgeable AND is_dormant)").alias("dormant_sim_count"),
                expr("count_if(NOT is_judgeable AND NOT left_unused)").alias("not_yet_judged_sim_count"),
                expr("count_if(left_unused)").alias("left_unused_sim_count"),  # went to another network, so never judged
                expr("coalesce(sum(commission_ngn) FILTER (WHERE is_judgeable AND is_dormant), 0)").alias("dormant_commission_ngn"),
            )
            .withColumn("dormant_share", expr("try_divide(dormant_sim_count, judged_sim_count)"))
            .withColumn("is_flagged", expr(f"coalesce(dormant_share > {MAX_DORMANT_SHARE}, false)"))
            .withColumn("is_small_sample", expr(f"judged_sim_count < {SMALL_SAMPLE}"))
            .join(broadcast(current), "dealer_id", "left")
    )


# ── All three questions, per day ─────────────────────────────────────────────
@dp.materialized_view(
    name="leakage_daily",
    comment="Estimated loss per day and question, with a 30-day rolling total. Check is_complete and has_full_30_days before comparing days.",
    table_properties=GOLD,
)
def leakage_daily():
    days = every_day()
    # A SIM box is counted once per day it was active. A dormant SIM falls on the
    # day its 30 days ended, when it is first known to be dormant.
    unbilled = spark.read.table("unbilled_usage").groupBy(col("event_date").alias("day")).agg(
        expr("sum(unbilled_amount_ngn)").alias("amount"), expr("sum(unbilled_event_count)").alias("items"))
    sim_boxes = spark.read.table("sim_box_daily").select(
        col("event_date").alias("day"), col("loss_ngn").alias("amount"), col("active_candidate_count").alias("items"))
    dormant = spark.read.table("dormant_sims").groupBy(col("judged_date").alias("day")).agg(
        expr("sum(commission_ngn)").alias("amount"), expr("count(*)").alias("items"))
    # SIMs whose 30 days ended that day but could not be judged for lack of data.
    unjudged = spark.read.table(f"{SILVER}.sim_dormancy").where("NOT is_judgeable AND NOT left_unused").groupBy(
        col("window_end_date").alias("day")).agg(expr("count(*)").alias("unjudged"))

    def one_question(name, losses, complete, first_day_number):
        """first_day_number: the first day of data on which this loss can appear at all."""
        last_30_days = Window.orderBy("day").rowsBetween(1 - ROLLING_DAYS, 0)  # days has no gaps
        return (
            days.join(losses, "day", "left").join(unjudged, "day", "left")
                .withColumn("amount_ngn", expr("CAST(coalesce(amount, 0) AS DECIMAL(14,2))"))
                .select(
                    col("day").alias("loss_date"),
                    expr(f"'{name}'").alias("question"),
                    "amount_ngn",
                    expr("CAST(coalesce(items, 0) AS BIGINT)").alias("item_count"),
                    expr("sum(amount_ngn)").over(last_30_days).cast("decimal(16,2)").alias("rolling_30d_amount_ngn"),
                    expr(f"day_number >= {first_day_number + ROLLING_DAYS - 1}").alias("has_full_30_days"),
                    expr(complete).alias("is_complete"),
                )
        )

    return (
        one_question("UNBILLED_USAGE", unbilled, "has_all_hours AND has_bills", 1)
            .unionByName(one_question("SIM_BOX", sim_boxes, "has_all_hours", 1))
            .unionByName(one_question("DEALER_COMMISSION", dormant, "has_all_hours AND unjudged IS NULL", 1 + DORMANCY_DAYS))
    )
