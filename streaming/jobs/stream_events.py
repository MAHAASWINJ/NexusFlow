"""Continuous Kafka -> Bronze/Silver/Quarantine/Gold pipeline (Spark Structured Streaming).

Queries (each with its own checkpoint, so each recovers independently):
  bronze       Kafka (activity, transactions, labels) -> raw records + Kafka metadata, by arrival date
  silver       Kafka -> shared validation -> de-duplication on event_id -> canonical events, by event date
  quarantine   Kafka -> records failing validation -> quarantine Parquet + DLQ topic
  gold_*       Silver (file stream) -> event-time windows with a watermark -> metrics, product and
               customer activity

Delivery semantics (verified by tests/integration/test_streaming_recovery.py):
  * Kafka offsets are tracked in each query's checkpoint; after a crash, Spark re-runs the last
    uncommitted micro-batch from the same offsets.
  * Bronze, Silver and Gold use Spark's file sink, whose _spark_metadata log records the files of each
    committed batch. Files from a failed attempt are never listed in the log, so readers that honour
    the log (Spark, nexusflow.lake) see each batch exactly once.
  * Quarantine rewrites its per-batch directory on retry (idempotent); its DLQ copy is at-least-once.
  * Silver de-duplicates on event_id within 15 minutes of processing time, so no record is ever too late for
    it; later replays are left to the warehouse upsert on event_id. `python -m nexusflow.kafka.reconcile`
    proves that every Bronze record reached Silver or quarantine, and republishes any that did not.

Event time vs processing time: the Gold windows describe streams, so replayed history (data_mode = batch) is
left to the daily batch Gold job. They use event_timestamp with a 10-minute watermark, so a
window is written once, after it can no longer change; events arriving later than that are counted in
Silver (is_late) and reported as dropped by the progress listener. Throughput and batch timing come
from processing time and are written to PostgreSQL (monitoring.stream_progress).
"""

from __future__ import annotations

import json
import logging
import os
import time
from datetime import UTC, datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from nexusflow.aws import msk
from nexusflow.config import get_settings
from nexusflow.events.schema import Topics
from nexusflow.kafka.topics import ensure_topics
from streaming.session import build_spark, checkpoint_path, lake_path
from streaming.transforms import PARSED_DDL, parse_and_validate

log = logging.getLogger("nexusflow.streaming")

INGEST_TOPICS = ",".join(Topics.INGEST)
LABEL_TOPIC = "ecommerce.labels"
DLQ_TOPIC = "ecommerce.dlq"
TRIGGER = get_settings().stream_trigger
DEDUP_WINDOW = "15 minutes"
EVENT_WATERMARK = "10 minutes"
LATE_THRESHOLD_SECONDS = 600  # matches EVENT_WATERMARK: later arrivals miss their Gold window


def kafka_source(spark: SparkSession, topics: str) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", get_settings().kafka_bootstrap)
        .option("subscribe", topics)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", str(get_settings().max_offsets_per_trigger))
        # Records removed by retention before they were read are reported, not silently skipped.
        .option("failOnDataLoss", os.environ.get("FAIL_ON_DATA_LOSS", "true"))
        .options(**msk.spark_options())  # IAM authentication when KAFKA_AUTH=aws-msk-iam, else nothing
        .load()
        .select(
            F.col("value").cast("string").alias("value"),
            F.col("key").cast("string").alias("key"),
            "topic",
            "partition",
            "offset",
            F.col("timestamp").alias("kafka_ts"),
        )
    )


def validation_partitions(spark: SparkSession) -> int:
    return get_settings().validation_partitions or spark.sparkContext.defaultParallelism


def parsed(spark: SparkSession) -> DataFrame:
    # Without the coalesce every Kafka partition (12 here) becomes its own Python task; measured on this machine
    # that took 47 s per 20,400 records even for a pass-through function, against 10.6 s in one partition.
    return (
        kafka_source(spark, INGEST_TOPICS)
        .select("value", "topic", "partition", "offset", "kafka_ts")
        .coalesce(validation_partitions(spark))
        .mapInPandas(parse_and_validate, PARSED_DDL)
    )


def bronze_query(spark: SparkSession):
    df = (
        kafka_source(spark, f"{INGEST_TOPICS},{LABEL_TOPIC},{Topics.SHOPIFY_RAW}")
        .withColumn("bronze_ingested_at", F.current_timestamp())
        .withColumn("ingest_date", F.to_date("kafka_ts"))
    )
    return (
        df.coalesce(1)
        .writeStream.queryName("bronze")
        .format("parquet")
        .option("path", lake_path("bronze", "events"))
        .option("checkpointLocation", checkpoint_path("bronze"))
        .partitionBy("ingest_date")
        .trigger(processingTime=TRIGGER)
        .start()
    )


def silver_query(spark: SparkSession):
    df = (
        parsed(spark)
        .filter("is_valid")
        .withColumn("event_ts", F.to_timestamp("event_timestamp"))
        .withColumn("ingestion_ts", F.to_timestamp("ingestion_timestamp"))
        # The window is measured in processing time (the batch's timestamp, which Spark stores and reuses on a
        # retry). With Kafka's arrival time, a backlog read next to newer records would fall behind the
        # watermark and be dropped as late although it was never seen.
        .withColumn("read_at", F.current_timestamp())
        .withWatermark("read_at", DEDUP_WINDOW)
        .dropDuplicatesWithinWatermark(["event_id"])
        .drop("read_at")
        .withColumn("lateness_seconds", F.col("kafka_ts").cast("double") - F.col("event_ts").cast("double"))
        .withColumn("is_late", F.col("lateness_seconds") > LATE_THRESHOLD_SECONDS)
        .withColumn("processed_at", F.current_timestamp())
        .withColumn("event_date", F.to_date("event_ts"))
        .drop("is_valid", "errors", "raw_value")
    )
    return (
        df.coalesce(1)
        .writeStream.queryName("silver")
        .format("parquet")
        .option("path", lake_path("silver", "events"))
        .option("checkpointLocation", checkpoint_path("silver"))
        .partitionBy("event_date")
        .trigger(processingTime=TRIGGER)
        .start()
    )


def quarantine_query(spark: SparkSession):
    bootstrap = get_settings().kafka_bootstrap
    base = lake_path("quarantine", "events")

    query_id: list[str] = []  # set right after start(); stable across restarts (stored in the checkpoint)

    def write(batch: DataFrame, batch_id: int) -> None:
        # Cached once: otherwise each action below re-reads Kafka and re-runs the Python validation.
        rows = (
            batch.withColumn("quarantined_at", F.current_timestamp()).withColumn("ingest_date", F.to_date("kafka_ts"))
        ).persist()
        try:
            # count() materializes every partition into the cache in one pass (isEmpty() would cache only
            # the first partition and leave the writes below to recompute the rest from Kafka).
            if rows.count() == 0:
                return
            _write_quarantine(rows, batch_id)
        finally:
            rows.unpersist()

    def _write_quarantine(rows: DataFrame, batch_id: int) -> None:
        # Per-batch directory, overwritten on retry: re-running a batch never duplicates quarantine rows.
        # The query id prefix keeps batch numbers from a new checkpoint from overwriting older batches.
        while not query_id:
            time.sleep(0.05)
        rows.coalesce(1).write.mode("overwrite").parquet(f"{base}/query_id={query_id[0]}/batch_id={batch_id}")
        dlq = rows.select(
            F.col("event_id").alias("key"),
            F.to_json(
                F.struct(
                    F.col("raw_value").alias("original"),
                    F.from_json("errors", "array<string>").alias("errors"),
                    F.lit("validate").alias("stage"),
                    F.col("source_topic"),
                    F.col("source_partition"),
                    F.col("source_offset"),
                    F.date_format("quarantined_at", "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias("failed_at"),
                    F.lit("spark-silver").alias("detected_by"),
                )
            ).alias("value"),
        )
        dlq.write.format("kafka").option("kafka.bootstrap.servers", bootstrap).options(**msk.spark_options()).option(
            "topic", DLQ_TOPIC
        ).save()

    df = (
        parsed(spark)
        .filter("NOT is_valid")
        .select(
            "event_id",
            "event_type",
            "errors",
            "raw_value",
            "source_topic",
            "source_partition",
            "source_offset",
            "kafka_ts",
        )
    )
    query = (
        df.writeStream.queryName("quarantine")
        .foreachBatch(write)
        .option("checkpointLocation", checkpoint_path("quarantine"))
        .trigger(processingTime=TRIGGER)
        .start()
    )
    query_id.append(str(query.id))
    return query


def silver_stream(spark: SparkSession) -> DataFrame:
    """Silver as a streaming source: only files committed in Silver's metadata log are read."""
    schema = spark.read.parquet(lake_path("silver", "events")).schema
    return (
        spark.readStream.schema(schema)
        .option("maxFilesPerTrigger", 50)
        .parquet(lake_path("silver", "events"))
        .filter("coalesce(data_mode, '') <> 'batch'")  # history is years behind any watermark: gold_batch covers it
        .withWatermark("event_ts", EVENT_WATERMARK)
    )


def _is(event_type: str):
    return F.when(F.col("event_type") == event_type, 1).otherwise(0)


def gold_metrics_query(spark: SparkSession):
    paid = F.col("event_type") == "payment_completed"
    df = (
        silver_stream(spark)
        .groupBy(F.window("event_ts", "1 minute"), "data_mode")  # live and replayed records never share a row
        .agg(
            F.count("*").alias("events"),
            F.sum(_is("product_view")).alias("product_views"),
            F.sum(_is("product_search")).alias("searches"),
            F.sum(_is("add_to_cart")).alias("cart_additions"),
            F.sum(_is("checkout_started")).alias("checkouts_started"),
            F.sum(_is("order_created")).alias("orders"),
            F.sum(_is("payment_completed")).alias("payments_completed"),
            F.sum(_is("payment_failed")).alias("payments_failed"),
            F.sum(_is("refund_issued")).alias("refunds"),
            F.sum(_is("card_transaction")).alias("card_transactions"),
            F.sum(_is("page_edit")).alias("page_edits"),
            F.round(F.sum(F.when(paid, F.col("amount_usd")).otherwise(0.0)), 2).alias("revenue_usd"),
            F.round(F.sum(F.when(F.col("event_type") == "refund_issued", F.col("amount_usd")).otherwise(0.0)), 2).alias(
                "refunds_usd"
            ),
            # Rule-based until the fraud model exists (Phase 5): blocked payments and very large orders.
            F.sum(
                F.when(
                    (F.col("failure_reason") == "suspected_fraud_block") | (paid & (F.col("amount_usd") >= 1500)), 1
                ).otherwise(0)
            ).alias("suspicious_transactions"),
            F.approx_count_distinct("customer_id").alias("active_customers"),
            F.approx_count_distinct("session_id").alias("active_sessions"),
        )
        .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"), "*")
        .drop("window")
        .withColumn(
            "payment_failure_rate",
            F.round(
                F.col("payments_failed") / F.greatest(F.col("payments_completed") + F.col("payments_failed"), F.lit(1)),
                4,
            ),
        )
        .withColumn(
            "checkout_conversion",
            F.round(F.col("payments_completed") / F.greatest(F.col("checkouts_started"), F.lit(1)), 4),
        )
        .withColumn("window_date", F.to_date("window_start"))
        .withColumn("emitted_at", F.current_timestamp())
    )
    return (
        df.coalesce(1)
        .writeStream.queryName("gold_metrics_1min")
        .format("parquet")
        .outputMode("append")
        .option("path", lake_path("gold", "metrics_1min"))
        .option("checkpointLocation", checkpoint_path("gold_metrics_1min"))
        .partitionBy("window_date")
        .trigger(processingTime=TRIGGER)
        .start()
    )


def gold_product_query(spark: SparkSession):
    df = (
        silver_stream(spark)
        .filter(F.col("product_id").isNotNull())
        .groupBy(F.window("event_ts", "5 minutes"), "product_id")
        .agg(
            F.sum(_is("product_view")).alias("views"),
            F.sum(_is("add_to_cart")).alias("cart_additions"),
            F.sum(_is("remove_from_cart")).alias("cart_removals"),
            F.sum(F.when(F.col("event_type") == "order_item", F.col("quantity")).otherwise(0)).alias("units_sold"),
            F.sum(F.when(F.col("event_type") == "add_to_cart", F.col("quantity")).otherwise(0)).alias("units_added"),
            F.approx_count_distinct("customer_id").alias("unique_customers"),
        )
        .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"), "*")
        .drop("window")
        .withColumn("window_date", F.to_date("window_start"))
    )
    return (
        df.coalesce(1)
        .writeStream.queryName("gold_product_5min")
        .format("parquet")
        .outputMode("append")
        .option("path", lake_path("gold", "product_activity_5min"))
        .option("checkpointLocation", checkpoint_path("gold_product_5min"))
        .partitionBy("window_date")
        .trigger(processingTime=TRIGGER)
        .start()
    )


def gold_customer_query(spark: SparkSession):
    paid = F.col("event_type") == "payment_completed"
    df = (
        silver_stream(spark)
        .filter(F.col("customer_id").isNotNull())  # guest orders and card transactions have no customer
        .groupBy(F.window("event_ts", "5 minutes"), "customer_id")
        .agg(
            F.count("*").alias("events"),
            F.sum(_is("product_view")).alias("views"),
            F.sum(_is("add_to_cart")).alias("cart_additions"),
            F.sum(_is("checkout_started")).alias("checkouts"),
            F.sum(_is("order_created")).alias("orders"),
            F.sum(_is("payment_failed")).alias("payments_failed"),
            F.round(F.sum(F.when(paid, F.col("amount_usd")).otherwise(0.0)), 2).alias("spend_usd"),
            F.approx_count_distinct("session_id").alias("sessions"),
        )
        .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"), "*")
        .drop("window")
        .withColumn("window_date", F.to_date("window_start"))
    )
    return (
        df.coalesce(1)
        .writeStream.queryName("gold_customer_5min")
        .format("parquet")
        .outputMode("append")
        .option("path", lake_path("gold", "customer_activity_5min"))
        .option("checkpointLocation", checkpoint_path("gold_customer_5min"))
        .partitionBy("window_date")
        .trigger(processingTime=TRIGGER)
        .start()
    )


class ProgressRecorder(StreamingQueryListener):
    """Writes every micro-batch's progress to PostgreSQL (processing-time metrics for monitoring)."""

    DDL = """
        CREATE SCHEMA IF NOT EXISTS monitoring;
        CREATE TABLE IF NOT EXISTS monitoring.stream_progress (
            id BIGSERIAL PRIMARY KEY, query_name TEXT NOT NULL, run_id TEXT NOT NULL, batch_id BIGINT NOT NULL,
            batch_timestamp TIMESTAMPTZ NOT NULL, num_input_rows BIGINT, input_rows_per_second DOUBLE PRECISION,
            processed_rows_per_second DOUBLE PRECISION, batch_duration_ms BIGINT, trigger_execution_ms BIGINT,
            watermark TEXT, state_rows BIGINT, rows_dropped_by_watermark BIGINT, sink_rows BIGINT,
            raw JSONB NOT NULL, recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            UNIQUE (query_name, run_id, batch_id));
        CREATE TABLE IF NOT EXISTS monitoring.stream_status (
            query_name TEXT PRIMARY KEY, status TEXT NOT NULL, run_id TEXT, message TEXT,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now());
    """

    def __init__(self) -> None:
        super().__init__()
        self._conn = None
        self._execute(self.DDL)
        self._names: dict[str, str] = {}

    def _execute(self, sql: str, params: tuple = ()) -> None:
        """Run a statement, reconnecting once if PostgreSQL was restarted since the last call.

        Monitoring must never take the pipeline down: failures are logged and the next call retries.
        """
        import psycopg  # imported lazily: only the driver needs it

        for attempt in (1, 2):
            try:
                conn = self._conn
                if conn is None or conn.closed:
                    conn = self._conn = psycopg.connect(
                        get_settings().warehouse_dsn, autocommit=True, connect_timeout=5
                    )
                conn.execute(sql, params)
                return
            except psycopg.Error as exc:
                self._conn = None
                if attempt == 2:
                    log.warning("could not record streaming progress: %s", exc)

    def _status(self, name: str, status: str, run_id: str | None, message: str | None = None) -> None:
        self._execute(
            "INSERT INTO monitoring.stream_status (query_name, status, run_id, message, updated_at) "
            "VALUES (%s, %s, %s, %s, now()) ON CONFLICT (query_name) DO UPDATE SET status = EXCLUDED.status, "
            "run_id = EXCLUDED.run_id, message = EXCLUDED.message, updated_at = now()",
            (name or "unnamed", status, run_id, message),
        )

    def onQueryStarted(self, event) -> None:
        self._names[str(event.runId)] = event.name or "unnamed"
        self._status(event.name, "running", str(event.runId))

    def onQueryProgress(self, event) -> None:
        p = json.loads(event.progress.json)
        state = p.get("stateOperators") or []
        self._execute(
            "INSERT INTO monitoring.stream_progress (query_name, run_id, batch_id, batch_timestamp, "
            "num_input_rows, input_rows_per_second, processed_rows_per_second, batch_duration_ms, "
            "trigger_execution_ms, watermark, state_rows, rows_dropped_by_watermark, sink_rows, raw) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
            (
                p.get("name") or "unnamed",
                p["runId"],
                p["batchId"],
                p["timestamp"],
                p.get("numInputRows"),
                p.get("inputRowsPerSecond"),
                p.get("processedRowsPerSecond"),
                p.get("batchDuration"),
                (p.get("durationMs") or {}).get("triggerExecution"),
                (p.get("eventTime") or {}).get("watermark"),
                sum(s.get("numRowsTotal", 0) for s in state),
                sum(s.get("numRowsDroppedByWatermark", 0) for s in state),
                (p.get("sink") or {}).get("numOutputRows"),
                json.dumps(p),
            ),
        )

    def onQueryIdle(self, event) -> None:
        pass

    def onQueryTerminated(self, event) -> None:
        name = self._names.get(str(event.runId), "unnamed")
        self._status(name, "failed" if event.exception else "stopped", str(event.runId), (event.exception or "")[:2000])


def wait_for_silver(spark: SparkSession, started: list) -> None:
    """Gold streams need Silver's schema, which exists once Silver committed its first batch.

    Waits as long as it takes (an idle platform has no events yet), but fails fast if a running query dies.
    """
    import time

    waited = 0
    while True:
        try:
            spark.read.parquet(lake_path("silver", "events")).schema  # noqa: B018 - forces schema discovery
            return
        except Exception:
            failed = [q.name for q in started if not q.isActive]
            if failed:
                raise RuntimeError(f"queries stopped while waiting for Silver: {failed}") from None
            if waited and waited % 600 == 0:
                log.info("still waiting for the first Silver batch before starting Gold (%d min)", waited // 60)
            time.sleep(10)
            waited += 10


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)  # one INFO line per listener callback otherwise
    # A topic added by an upgrade does not exist yet on a running installation, and a subscription needs it.
    ensure_topics(get_settings().kafka_bootstrap, get_settings().kafka_topic_partitions)
    spark = build_spark("nexusflow-streaming")
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(ProgressRecorder())
    started = [bronze_query(spark), silver_query(spark), quarantine_query(spark)]
    log.info("bronze, silver and quarantine started at %s", datetime.now(UTC).isoformat())
    wait_for_silver(spark, started)
    started += [gold_metrics_query(spark), gold_product_query(spark), gold_customer_query(spark)]
    log.info("gold queries started; %d queries running", len(started))
    spark.streams.awaitAnyTermination()  # any query failing stops the job; the stack supervisor restarts it


if __name__ == "__main__":
    main()
