"""Batch Gold datasets computed from Silver (and labels from Bronze).

Usage:
  python -m streaming.jobs.gold_batch                  # every date present in Silver
  python -m streaming.jobs.gold_batch --days 2         # the last 2 event dates (incremental runs)
  python -m streaming.jobs.gold_batch --date 2026-12-25

Each dataset is written with dynamic partition overwrite: only the recomputed partitions are
replaced, so reruns and backfills are idempotent. Each partition is written as a single file to
avoid the small-file problem of the streaming layers.
"""

from __future__ import annotations

import argparse
import logging
from datetime import UTC, date, datetime
from itertools import pairwise

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from streaming.session import build_spark, lake_path

log = logging.getLogger("nexusflow.gold_batch")


def _count(event_type: str):
    return F.sum(F.when(F.col("event_type") == event_type, 1).otherwise(0))


def _rate(num, den):
    return F.round(num / F.when(den > 0, den), 4)


def daily_revenue(ev: DataFrame) -> DataFrame:
    paid = F.col("event_type") == "payment_completed"
    refund = F.col("event_type") == "refund_issued"
    return (
        ev.groupBy("event_date")
        .agg(
            F.round(F.sum(F.when(paid, F.col("amount_usd")).otherwise(0.0)), 2).alias("gross_revenue_usd"),
            F.round(F.sum(F.when(refund, F.col("amount_usd")).otherwise(0.0)), 2).alias("refunds_usd"),
            F.countDistinct(F.when(F.col("event_type") == "order_created", F.col("order_id"))).alias("orders_created"),
            F.countDistinct(F.when(paid, F.col("order_id"))).alias("orders_paid"),
            F.countDistinct(F.when(F.col("event_type") == "order_cancelled", F.col("order_id"))).alias(
                "orders_cancelled"
            ),
            F.countDistinct(F.when(paid, F.col("customer_id"))).alias("paying_customers"),
        )
        .withColumn("net_revenue_usd", F.round(F.col("gross_revenue_usd") - F.col("refunds_usd"), 2))
        .withColumn(
            "avg_order_value_usd",
            F.round(F.col("gross_revenue_usd") / F.when(F.col("orders_paid") > 0, F.col("orders_paid")), 2),
        )
    )


def product_performance(ev: DataFrame) -> DataFrame:
    paid_sessions = (
        ev.filter(F.col("event_type") == "payment_completed")
        .select("session_id")
        .distinct()
        .withColumn("session_paid", F.lit(True))
    )
    carts = ev.filter(F.col("product_id").isNotNull()).join(paid_sessions, "session_id", "left")
    return (
        carts.groupBy("event_date", "product_id")
        .agg(
            _count("product_view").alias("views"),
            F.countDistinct(F.when(F.col("event_type") == "product_view", F.col("customer_id"))).alias(
                "unique_viewers"
            ),
            _count("add_to_cart").alias("cart_additions"),
            _count("remove_from_cart").alias("cart_removals"),
            F.sum(F.when(F.col("event_type") == "add_to_cart", F.col("quantity")).otherwise(0)).alias("units_added"),
            # Orders carry no line items, so purchases are attributed to products added in sessions that paid.
            F.sum(
                F.when((F.col("event_type") == "add_to_cart") & F.col("session_paid"), F.col("quantity")).otherwise(0)
            ).alias("units_in_paid_sessions"),
            F.sum(F.when(F.col("event_type") == "order_item", F.col("quantity")).otherwise(0)).alias("units_sold"),
            F.round(F.sum(F.when(F.col("event_type") == "order_item", F.col("amount_usd")).otherwise(0.0)), 2).alias(
                "sales_usd"
            ),
        )
        .withColumn("view_to_cart_rate", _rate(F.col("cart_additions"), F.col("views")))
    )


def customer_activity(ev: DataFrame) -> DataFrame:
    paid = F.col("event_type") == "payment_completed"
    return (
        ev.filter(F.col("customer_id").isNotNull())
        .groupBy("event_date", "customer_id")
        .agg(
            F.countDistinct("session_id").alias("sessions"),
            F.count("*").alias("events"),
            _count("product_view").alias("views"),
            _count("add_to_cart").alias("cart_additions"),
            _count("checkout_started").alias("checkouts"),
            _count("order_created").alias("orders"),
            _count("payment_completed").alias("payments_completed"),
            _count("payment_failed").alias("payments_failed"),
            F.round(F.sum(F.when(paid, F.col("amount_usd")).otherwise(0.0)), 2).alias("spend_usd"),
            F.countDistinct("country").alias("countries_seen"),
            F.countDistinct("device_type").alias("devices_seen"),
        )
    )


def conversion_funnel(ev: DataFrame) -> DataFrame:
    stages = ["product_view", "add_to_cart", "checkout_started", "order_created", "payment_completed"]
    per_session = (
        ev.filter(F.col("session_id").isNotNull())
        .groupBy("event_date", "session_id")
        .agg(*[F.max(F.when(F.col("event_type") == s, 1).otherwise(0)).alias(s) for s in stages])
    )
    out = per_session.groupBy("event_date").agg(
        F.count("*").alias("sessions"), *[F.sum(s).alias(f"sessions_{s}") for s in stages]
    )
    for prev, cur in pairwise(stages):
        out = out.withColumn(f"rate_{prev}_to_{cur}", _rate(F.col(f"sessions_{cur}"), F.col(f"sessions_{prev}")))
    return out.withColumn("overall_conversion", _rate(F.col("sessions_payment_completed"), F.col("sessions")))


def payment_analytics(ev: DataFrame) -> DataFrame:
    pay = ev.filter(F.col("event_type").isin("payment_completed", "payment_failed"))
    return (
        pay.groupBy("event_date", "payment_method", "country")
        .agg(
            F.count("*").alias("attempts"),
            _count("payment_completed").alias("completed"),
            _count("payment_failed").alias("failed"),
            F.round(
                F.sum(F.when(F.col("event_type") == "payment_completed", F.col("amount_usd")).otherwise(0.0)), 2
            ).alias("revenue_usd"),
            *[
                F.sum(F.when(F.col("failure_reason") == r, 1).otherwise(0)).alias(f"failed_{r}")
                for r in ("insufficient_funds", "card_declined", "gateway_timeout", "suspected_fraud_block")
            ],
        )
        .withColumn("failure_rate", _rate(F.col("failed"), F.col("attempts")))
    )


def labels(spark: SparkSession) -> DataFrame | None:
    try:
        bronze = spark.read.parquet(lake_path("bronze", "events"))
    except Exception:  # Bronze not written yet
        return None
    schema = (
        "label_type STRING, order_id STRING, customer_id STRING, is_fraud BOOLEAN, "
        "transaction_timestamp STRING, label_timestamp STRING"
    )
    parsed = (
        bronze.filter(F.col("topic") == "ecommerce.labels")
        .select(F.from_json("value", schema).alias("l"))
        .select("l.*")
        .filter(F.col("label_type") == "fraud")
        .withColumn("label_ts", F.to_timestamp("label_timestamp"))
    )
    # Latest label per order (labels could be corrected and re-sent).
    return parsed.groupBy("order_id").agg(
        F.max_by("is_fraud", "label_ts").alias("is_fraud"), F.max("label_ts").alias("label_ts")
    )


def fraud_statistics(ev: DataFrame, lbl: DataFrame | None) -> DataFrame | None:
    if lbl is None:
        return None
    payments = ev.filter(F.col("event_type").isin("payment_completed", "card_transaction")).select(
        "event_date", "order_id", "country", "device_type", "amount_usd"
    )
    joined = payments.join(lbl, "order_id", "inner")
    return (
        joined.groupBy("event_date", "country", "device_type")
        .agg(
            F.count("*").alias("labelled_transactions"),
            F.sum(F.col("is_fraud").cast("int")).alias("fraud_transactions"),
            F.round(F.sum(F.when(F.col("is_fraud"), F.col("amount_usd")).otherwise(0.0)), 2).alias("fraud_amount_usd"),
            F.round(F.sum("amount_usd"), 2).alias("labelled_amount_usd"),
        )
        .withColumn("fraud_rate", _rate(F.col("fraud_transactions"), F.col("labelled_transactions")))
    )


def customer_purchase_behaviour(all_events: DataFrame, as_of: date) -> DataFrame:
    """Snapshot per customer from all Silver history up to ``as_of`` (inclusive)."""
    pay = all_events.filter(
        (F.col("event_type") == "payment_completed")
        & F.col("customer_id").isNotNull()
        & (F.col("event_date") <= F.lit(as_of))
    )
    return (
        pay.groupBy("customer_id")
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.round(F.sum("amount_usd"), 2).alias("total_spend_usd"),
            F.round(F.avg("amount_usd"), 2).alias("avg_order_value_usd"),
            F.min("event_ts").alias("first_purchase_ts"),
            F.max("event_ts").alias("last_purchase_ts"),
            F.countDistinct("event_date").alias("purchase_days"),
        )
        .withColumn("days_since_last_purchase", F.datediff(F.lit(as_of), F.to_date("last_purchase_ts")))
        .withColumn("customer_tenure_days", F.datediff(F.lit(as_of), F.to_date("first_purchase_ts")) + 1)
        .withColumn("purchase_frequency_per_30d", F.round(F.col("orders") * 30.0 / F.col("customer_tenure_days"), 3))
        .withColumn("snapshot_date", F.lit(as_of))
    )


def shopify_daily(silver: DataFrame, dates: list[date]) -> DataFrame:
    """Orders, payments and refunds of the connected Shopify store per day, in the shop's currency. Test orders are
    kept apart: a development store has no others, and they are not revenue."""
    ev = (
        silver.filter((F.col("source") == "shopify") & F.col("event_date").isin(dates))
        .dropDuplicates(["event_id"])  # a replay or backfill can reach Silver again later
        .withColumn("is_test", F.coalesce(F.get_json_object("attributes", "$.test") == "true", F.lit(False)))
    )
    money = {"payment_completed": "gross_revenue", "refund_issued": "refunds"}
    return (
        ev.filter(F.col("currency").isNotNull())
        .groupBy("event_date", "currency", "is_test")
        .agg(
            _count("order_created").alias("orders"),
            _count("payment_completed").alias("payments"),
            _count("payment_failed").alias("payments_failed"),
            F.sum(F.when(F.col("event_type") == "order_item", F.col("quantity")).otherwise(0)).alias("units"),
            *[
                F.round(F.sum(F.when(F.col("event_type") == t, F.col("amount")).otherwise(0.0)), 2).alias(name)
                for t, name in money.items()
            ],
        )
        .withColumn("net_revenue", F.round(F.col("gross_revenue") - F.col("refunds"), 2))
    )


def write(df: DataFrame | None, name: str, partition: str) -> int:
    if df is None:
        log.info("%s: skipped (no input)", name)
        return 0
    df = df.repartition(partition).cache()  # one file per partition value
    n = df.count()
    (
        df.write.mode("overwrite")
        .option("partitionOverwriteMode", "dynamic")
        .partitionBy(partition)
        .parquet(lake_path("gold", name))
    )
    df.unpersist()
    log.info("%s: %d rows", name, n)
    return n


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--date", type=date.fromisoformat, help="recompute a single event date")
    p.add_argument("--days", type=int, help="recompute the last N event dates present in Silver")
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    spark = build_spark("nexusflow-gold-batch")
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

    silver = spark.read.parquet(lake_path("silver", "events"))  # honours Silver's commit log
    everything = silver
    # Shopify has its own dataset; mixing a live store into the replayed retail history would falsify both.
    silver = silver.filter(F.col("source") != "shopify")
    silver = silver.drop("attributes", "device_os", "search_query")  # wide, unused here: keeps the cache small
    dates = sorted(r.event_date for r in everything.select("event_date").distinct().collect())
    if args.date:
        dates = [args.date]
    elif args.days:
        dates = dates[-args.days :]
    if not dates:
        log.info("Silver is empty; nothing to do")
        return
    ev = silver.filter(F.col("event_date").isin(dates)).cache()
    log.info("recomputing %d date(s): %s .. %s (%d events)", len(dates), dates[0], dates[-1], ev.count())
    results = {
        "daily_revenue": write(daily_revenue(ev), "daily_revenue", "event_date"),
        "product_performance": write(product_performance(ev), "product_performance", "event_date"),
        "customer_activity": write(customer_activity(ev), "customer_activity", "event_date"),
        "conversion_funnel": write(conversion_funnel(ev), "conversion_funnel", "event_date"),
        "payment_analytics": write(payment_analytics(ev), "payment_analytics", "event_date"),
        "fraud_statistics": write(fraud_statistics(ev, labels(spark)), "fraud_statistics", "event_date"),
        "shopify_daily": write(shopify_daily(everything, dates), "shopify_daily", "event_date"),
        "customer_purchase_behaviour": write(
            customer_purchase_behaviour(silver, max(dates)), "customer_purchase_behaviour", "snapshot_date"
        ),
    }
    log.info("gold batch finished at %s: %s", datetime.now(UTC).isoformat(), results)


if __name__ == "__main__":
    main()
