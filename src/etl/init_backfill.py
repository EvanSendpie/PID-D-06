"""One-shot idempotent `init-backfill` service entrypoint (ADR-0002, ADR-0008)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import logging
import os

from pymongo import MongoClient

from src.etl.pipeline import run_shared_etl_window
from src.etl.star_schema import PostgresStarSchemaWriter, load_master_snapshot_from_mysql
from src.simulator.backfill import BackfillConfig, ensure_backfill_in_mongo
from src.simulator.manifest_store import build_mongo_uri

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("hospital.init_backfill")


def _resolve_backfill_end_ts() -> datetime:
    raw_end = os.getenv("BACKFILL_END_TS", "").strip()
    if raw_end:
        iso = raw_end[:-1] + "+00:00" if raw_end.endswith("Z") else raw_end
        dt = datetime.fromisoformat(iso)
        return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    return datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)


def run_init_backfill() -> None:
    cfg = BackfillConfig.from_env()
    logger.info(
        "Starting init-backfill (seed=%s, days=%s, interval_sec=%s)",
        cfg.seed,
        cfg.days,
        cfg.interval_sec,
    )

    master = load_master_snapshot_from_mysql()
    writer = PostgresStarSchemaWriter()
    mongo_client = MongoClient(build_mongo_uri(), serverSelectionTimeoutMS=5000)
    try:
        db = mongo_client[os.getenv("MONGO_DATABASE", "hospital_raw")]
        raw_col = db[os.getenv("MONGO_RAW_COLLECTION", "telemetry_raw")]
        manifest_col = db[os.getenv("MONGO_MANIFEST_COLLECTION", "dq_injection_manifest")]

        end_ts = _resolve_backfill_end_ts()
        mongo_summary = ensure_backfill_in_mongo(
            raw_col,
            manifest_col,
            config=cfg,
            devices=master.devices,
            end_ts=end_ts,
        )

        if mongo_summary.skipped:
            logger.info("MongoDB already contains backfill documents; checking PostgreSQL dw...")
            if writer.has_dw_rows():
                logger.info("PostgreSQL dw already populated. init-backfill is a no-op.")
                return
            # Recover dw window from existing MongoDB backfill bounds if dw was empty
            agg = list(
                raw_col.aggregate(
                    [
                        {"$match": {"source": "backfill"}},
                        {
                            "$group": {
                                "_id": None,
                                "min_ts": {"$min": "$ingested_at"},
                                "max_ts": {"$max": "$ingested_at"},
                            }
                        },
                    ]
                )
            )
            start_utc = agg[0]["min_ts"] if agg else mongo_summary.start_utc
            end_utc = (
                agg[0]["max_ts"] + timedelta(seconds=cfg.interval_sec)
                if agg
                else mongo_summary.end_utc
            )
        else:
            logger.info(
                "Inserted %s backfill docs and %s manifest entries into MongoDB.",
                mongo_summary.inserted_docs,
                mongo_summary.manifest_entries,
            )
            start_utc = mongo_summary.start_utc
            end_utc = mongo_summary.end_utc

        dw_summary = run_shared_etl_window(
            start_utc,
            end_utc,
            cadence_sec=float(cfg.interval_sec),
            raw_collection=raw_col,
            manifest_collection=manifest_col,
            master=master,
            writer=PostgresStarSchemaWriter(),
        )
        logger.info("init-backfill completed Star Schema load: %s", dw_summary)
    finally:
        mongo_client.close()


if __name__ == "__main__":
    run_init_backfill()
