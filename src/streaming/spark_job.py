"""Apache Spark Structured Streaming job (local[2]): 1m/15m windows, latest state, & 24h pruning."""

from __future__ import annotations

from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import threading
import time
from typing import Any

from src.streaming.alerts import AlertBatchProcessor, SparkKafkaAlertPublisher
from src.streaming.master_data import (
    DEFAULT_SNAPSHOT_PATH,
    MasterDataCache,
    MasterDataSnapshot,
    read_snapshot_file,
)
from src.streaming.pipeline import (
    WindowAggregateRow,
    build_latest_device_rows,
    clean_and_enrich_records,
)
from src.streaming.serving_store import ServingStore, WindowTableName, connect_serving_db

logger = logging.getLogger("hospital.streaming.spark_job")
_HEALTHCHECK_FILE = Path("/tmp/healthy")


def clean_raw_json_for_spark(
    raw_json: str | None,
    snapshot: MasterDataSnapshot,
) -> tuple[Any, ...] | None:
    """Validate & enrich one raw Kafka JSON TelemetryReading via shared 4-stage DQ engine."""
    if not raw_json:
        return None
    try:
        decoded = json.loads(raw_json)
    except json.JSONDecodeError:
        return None
    if not isinstance(decoded, dict):
        return None

    enriched = clean_and_enrich_records(
        [decoded],
        devices=snapshot.devices,
        physical_bounds=snapshot.physical_bounds,
    )
    if not enriched:
        return None

    rec = enriched[0]
    data = rec.data
    return (
        rec.device_id,
        rec.device_type,
        rec.location_id,
        rec.zone_id,
        rec.event_ts,
        float(data["temp_c"]) if "temp_c" in data else None,
        float(data["humidity_pct"]) if "humidity_pct" in data else None,
        float(data["pressure_pa"]) if "pressure_pa" in data else None,
        bool(data["door_open"]) if "door_open" in data else None,
        float(data["load_pct"]) if "load_pct" in data else None,
        float(data["battery_pct"]) if "battery_pct" in data else None,
        bool(data["on_battery"]) if "on_battery" in data else None,
    )


def _build_spark_session(app_name: str, master: str, ui_port: int, jars_dir: str) -> Any:
    driver_memory = os.getenv("SPARK_DRIVER_MEMORY", "512m")
    os.environ.setdefault("PYSPARK_SUBMIT_ARGS", f"--driver-memory {driver_memory} pyspark-shell")

    from pyspark.sql import SparkSession

    jar_files = sorted(str(p) for p in Path(jars_dir).glob("*.jar")) if Path(jars_dir).exists() else []
    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config("spark.ui.enabled", "true")
        .config("spark.ui.port", str(ui_port))
        .config("spark.driver.host", "0.0.0.0")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"))
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
    )
    if jar_files:
        builder = builder.config("spark.jars", ",".join(jar_files))
    return builder.getOrCreate()


def _build_clean_streaming_df(kafka_df: Any, snapshot_path: str) -> Any:
    """Apply shared src.etl.dq 4-stage DQ + MySQL enrichment + Spark cross-batch dedup."""
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    clean_schema = T.StructType(
        [
            T.StructField("device_id", T.StringType(), False),
            T.StructField("device_type", T.StringType(), False),
            T.StructField("location_id", T.StringType(), False),
            T.StructField("zone_id", T.StringType(), False),
            T.StructField("event_ts", T.TimestampType(), False),
            T.StructField("temp_c", T.DoubleType(), True),
            T.StructField("humidity_pct", T.DoubleType(), True),
            T.StructField("pressure_pa", T.DoubleType(), True),
            T.StructField("door_open", T.BooleanType(), True),
            T.StructField("load_pct", T.DoubleType(), True),
            T.StructField("battery_pct", T.DoubleType(), True),
            T.StructField("on_battery", T.BooleanType(), True),
        ]
    )

    worker_cache: dict[str, Any] = {"mtime": -1.0, "snapshot": None}

    def _clean_udf_fn(raw_json: str | None) -> tuple[Any, ...] | None:
        try:
            mtime = os.stat(snapshot_path).st_mtime
        except OSError:
            mtime = -1.0
        if worker_cache["snapshot"] is None or mtime != worker_cache["mtime"]:
            worker_cache["snapshot"] = read_snapshot_file(snapshot_path)
            worker_cache["mtime"] = mtime
        return clean_raw_json_for_spark(raw_json, worker_cache["snapshot"])

    clean_udf = F.udf(_clean_udf_fn, clean_schema)
    watermark_window = os.getenv("SPARK_WATERMARK_DELAY", "40 minutes")

    return (
        kafka_df.select(clean_udf(F.col("value").cast("string")).alias("dq"))
        .filter(F.col("dq").isNotNull())
        .select("dq.*")
        .withWatermark("event_ts", watermark_window)
        .dropDuplicates(["device_id", "event_ts"])
    )


def _build_window_agg_df(clean_df: Any, window_duration: str) -> Any:
    """Compute Spark native tumbling window aggregates strictly per (Location, device_type)."""
    from pyspark.sql import functions as F

    return (
        clean_df.groupBy(
            F.window(F.col("event_ts"), window_duration).alias("win"),
            F.col("location_id"),
            F.col("device_type"),
            F.col("zone_id"),
        )
        .agg(
            F.count(F.lit(1)).alias("reading_count"),
            F.avg("temp_c").alias("avg_temp_c"),
            F.min("temp_c").alias("min_temp_c"),
            F.max("temp_c").alias("max_temp_c"),
            F.avg("humidity_pct").alias("avg_humidity_pct"),
            F.avg("pressure_pa").alias("avg_pressure_pa"),
            F.min("pressure_pa").alias("min_pressure_pa"),
            F.avg("load_pct").alias("avg_load_pct"),
            F.max("load_pct").alias("max_load_pct"),
            F.avg("battery_pct").alias("avg_battery_pct"),
            F.min("battery_pct").alias("min_battery_pct"),
            F.sum(F.when(F.col("on_battery") == True, 1).otherwise(0)).alias("on_battery_count"),  # noqa: E712
            F.sum(F.when(F.col("door_open") == True, 1).otherwise(0)).alias("door_open_count"),  # noqa: E712
        )
        .select(
            F.col("win.start").cast("long").alias("window_start_epoch"),
            F.col("win.end").cast("long").alias("window_end_epoch"),
            F.col("location_id"),
            F.col("device_type"),
            F.col("zone_id"),
            F.col("reading_count"),
            F.col("avg_temp_c"),
            F.col("min_temp_c"),
            F.col("max_temp_c"),
            F.col("avg_humidity_pct"),
            F.col("avg_pressure_pa"),
            F.col("min_pressure_pa"),
            F.col("avg_load_pct"),
            F.col("max_load_pct"),
            F.col("avg_battery_pct"),
            F.col("min_battery_pct"),
            F.col("on_battery_count"),
            F.col("door_open_count"),
        )
    )


def _spark_row_to_window_aggregate(spark_row: Any) -> WindowAggregateRow:
    return WindowAggregateRow(
        window_start=datetime.fromtimestamp(int(spark_row["window_start_epoch"]), tz=timezone.utc),
        window_end=datetime.fromtimestamp(int(spark_row["window_end_epoch"]), tz=timezone.utc),
        location_id=str(spark_row["location_id"]),
        device_type=spark_row["device_type"],
        zone_id=str(spark_row["zone_id"]),
        reading_count=int(spark_row["reading_count"]),
        avg_temp_c=float(spark_row["avg_temp_c"]) if spark_row["avg_temp_c"] is not None else None,
        min_temp_c=float(spark_row["min_temp_c"]) if spark_row["min_temp_c"] is not None else None,
        max_temp_c=float(spark_row["max_temp_c"]) if spark_row["max_temp_c"] is not None else None,
        avg_humidity_pct=float(spark_row["avg_humidity_pct"]) if spark_row["avg_humidity_pct"] is not None else None,
        avg_pressure_pa=float(spark_row["avg_pressure_pa"]) if spark_row["avg_pressure_pa"] is not None else None,
        min_pressure_pa=float(spark_row["min_pressure_pa"]) if spark_row["min_pressure_pa"] is not None else None,
        avg_load_pct=float(spark_row["avg_load_pct"]) if spark_row["avg_load_pct"] is not None else None,
        max_load_pct=float(spark_row["max_load_pct"]) if spark_row["max_load_pct"] is not None else None,
        avg_battery_pct=float(spark_row["avg_battery_pct"]) if spark_row["avg_battery_pct"] is not None else None,
        min_battery_pct=float(spark_row["min_battery_pct"]) if spark_row["min_battery_pct"] is not None else None,
        on_battery_count=int(spark_row["on_battery_count"] or 0),
        door_open_count=int(spark_row["door_open_count"] or 0),
    )


class _ServingConnectionPool:
    """Thread-safe PostgreSQL connection manager with automatic reconnect on transient failure."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._conn: Any = None

    def run(self, operation: Any) -> Any:
        with self._lock:
            for attempt in range(2):
                if self._conn is None or getattr(self._conn, "closed", 0) != 0:
                    self._conn = connect_serving_db()
                try:
                    return operation(ServingStore(self._conn))
                except Exception:
                    try:
                        self._conn.rollback()
                    except Exception:
                        pass
                    try:
                        self._conn.close()
                    except Exception:
                        pass
                    self._conn = None
                    if attempt == 1:
                        raise


def run_spark_streaming() -> None:
    """Launch Spark Structured Streaming in local[2] mode with 1m/15m windows & device latest."""
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    master_url = os.getenv("SPARK_MASTER", "local[2]")
    ui_port = int(os.getenv("SPARK_UI_PORT", "4040"))
    jars_dir = os.getenv("SPARK_JARS_DIR", "/opt/spark-jars")
    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    kafka_topic = os.getenv("KAFKA_TELEMETRY_TOPIC", "hospital.telemetry.raw")
    starting_offsets = os.getenv("SPARK_KAFKA_STARTING_OFFSETS", "earliest")
    max_offsets_per_trigger = os.getenv("SPARK_MAX_OFFSETS_PER_TRIGGER", "5000")
    trigger_interval = os.getenv("SPARK_TRIGGER_INTERVAL", "5 seconds")
    checkpoint_root = os.getenv("SPARK_CHECKPOINT_DIR", "/tmp/spark-checkpoints")
    retention_hours = int(os.getenv("SERVING_WINDOW_RETENTION_HOURS", "24"))
    prune_interval_sec = float(os.getenv("SERVING_HOUSEKEEPING_INTERVAL_SEC", "300"))
    refresh_interval_sec = float(os.getenv("MYSQL_THRESHOLD_REFRESH_SEC", "30"))
    alerts_topic = os.getenv("KAFKA_ALERTS_TOPIC", "hospital.alerts")
    alert_history_hours = int(os.getenv("SERVING_ALERT_HISTORY_HOURS", "24"))
    snapshot_path = os.getenv("MASTER_SNAPSHOT_PATH", DEFAULT_SNAPSHOT_PATH)

    master_cache = MasterDataCache(
        refresh_interval_sec=refresh_interval_sec,
        snapshot_path=snapshot_path,
    )
    master_cache.get_snapshot()
    db_pool = _ServingConnectionPool()
    last_prune = {"mono": 0.0, "alert_mono": 0.0}

    def write_window_batch(table_name: WindowTableName, batch_df: Any, _batch_id: int) -> None:
        master_cache.get_snapshot()
        collected = batch_df.collect()
        if collected:
            rows = [_spark_row_to_window_aggregate(spark_row) for spark_row in collected]
            db_pool.run(lambda store: store.upsert_window_aggregates(table_name, rows))
        _HEALTHCHECK_FILE.touch()

    def write_latest_and_housekeep(batch_df: Any, _batch_id: int) -> None:
        snapshot = master_cache.get_snapshot()
        raw_records: list[dict[str, Any]] = []
        for spark_row in batch_df.collect():
            raw_json = spark_row["raw_json"]
            if not raw_json:
                continue
            try:
                decoded = json.loads(raw_json)
                if isinstance(decoded, dict):
                    raw_records.append(decoded)
            except json.JSONDecodeError:
                continue

        if raw_records:
            enriched = clean_and_enrich_records(
                raw_records,
                devices=snapshot.devices,
                physical_bounds=snapshot.physical_bounds,
            )
            latest_rows = build_latest_device_rows(enriched)
            if latest_rows:
                db_pool.run(lambda store: store.upsert_device_latest(latest_rows))

        now_mono = time.monotonic()
        if (now_mono - last_prune["mono"]) >= prune_interval_sec:
            pruned = db_pool.run(
                lambda store: store.prune_expired_windows(
                    retention_hours=retention_hours,
                    reference_ts=datetime.now(timezone.utc),
                )
            )
            last_prune["mono"] = now_mono
            if any(pruned.values()):
                logger.info("Housekeeping pruned expired windows (>%dh): %s", retention_hours, pruned)

        _HEALTHCHECK_FILE.touch()

    def write_alerts(batch_df: Any, _batch_id: int) -> None:
        snapshot = master_cache.get_snapshot()
        raw_records: list[dict[str, Any]] = []
        for spark_row in batch_df.collect():
            raw_json = spark_row["raw_json"]
            if not raw_json:
                continue
            try:
                decoded = json.loads(raw_json)
            except json.JSONDecodeError:
                continue
            if isinstance(decoded, dict):
                raw_records.append(decoded)

        if raw_records:
            outcome = alert_processor.process(raw_records, snapshot)
            if outcome.transitions:
                logger.info(
                    "Alert transitions: %s",
                    [(t.alert_code, t.device_id, t.transition) for t in outcome.transitions],
                )

        now_mono = time.monotonic()
        if (now_mono - last_prune["alert_mono"]) >= prune_interval_sec:
            pruned_alerts = alert_processor.housekeep()
            last_prune["alert_mono"] = now_mono
            if pruned_alerts:
                logger.info("Housekeeping pruned %d RESOLVED alerts (>%dh)", pruned_alerts, alert_history_hours)
        _HEALTHCHECK_FILE.touch()

    spark = _build_spark_session(
        app_name="hospital-cold-chain-streaming",
        master=master_url,
        ui_port=ui_port,
        jars_dir=jars_dir,
    )
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    alert_processor = AlertBatchProcessor(
        run_store=db_pool.run,
        publisher=SparkKafkaAlertPublisher(spark, kafka_bootstrap, alerts_topic),
        retention_hours=alert_history_hours,
    )

    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", kafka_topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", max_offsets_per_trigger)
        .load()
    )

    clean_df = _build_clean_streaming_df(kafka_df, snapshot_path)
    agg_1m_df = _build_window_agg_df(clean_df, "1 minute")
    agg_15m_df = _build_window_agg_df(clean_df, "15 minutes")
    raw_json_df = kafka_df.selectExpr("CAST(value AS STRING) AS raw_json")

    query_1m = (
        agg_1m_df.writeStream.queryName("rt_window_1m")
        .outputMode("update")
        .option("checkpointLocation", f"{checkpoint_root}/rt_window_1m")
        .trigger(processingTime=trigger_interval)
        .foreachBatch(lambda batch_df, batch_id: write_window_batch("rt_window_1m", batch_df, batch_id))
        .start()
    )

    query_15m = (
        agg_15m_df.writeStream.queryName("rt_window_15m")
        .outputMode("update")
        .option("checkpointLocation", f"{checkpoint_root}/rt_window_15m")
        .trigger(processingTime=trigger_interval)
        .foreachBatch(lambda batch_df, batch_id: write_window_batch("rt_window_15m", batch_df, batch_id))
        .start()
    )

    query_latest = (
        raw_json_df.writeStream.queryName("rt_device_latest")
        .outputMode("append")
        .option("checkpointLocation", f"{checkpoint_root}/rt_device_latest")
        .trigger(processingTime=trigger_interval)
        .foreachBatch(write_latest_and_housekeep)
        .start()
    )

    query_alerts = (
        raw_json_df.writeStream.queryName("rt_alerts")
        .outputMode("append")
        .option("checkpointLocation", f"{checkpoint_root}/rt_alerts")
        .trigger(processingTime=trigger_interval)
        .foreachBatch(write_alerts)
        .start()
    )

    _HEALTHCHECK_FILE.touch()
    logger.info(
        "Spark Structured Streaming active (master=%s, ui_port=%d, topic=%s, trigger=%s)",
        master_url,
        ui_port,
        kafka_topic,
        trigger_interval,
    )

    try:
        spark.streams.awaitAnyTermination()
    finally:
        for query in (query_1m, query_15m, query_latest, query_alerts):
            try:
                if query.isActive:
                    query.stop()
            except Exception:
                pass
        spark.stop()


if __name__ == "__main__":
    run_spark_streaming()
