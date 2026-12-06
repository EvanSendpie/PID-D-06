"""Atomic MongoDB writer for the separate dq_injection_manifest collection (ADR-0005)."""

from __future__ import annotations

from datetime import datetime, timezone
import logging
import os
from typing import Any, Mapping
from urllib.parse import quote_plus

from src.etl.dq import AnomalyType
from src.simulator.anomaly import wib_time_key_to_hour_start_utc

logger = logging.getLogger("hospital.simulator.manifest")


def build_mongo_uri() -> str:
    """Build MongoDB connection URI from environment variables."""
    explicit_uri = os.getenv("MONGO_URI")
    if explicit_uri:
        return explicit_uri

    host = os.getenv("MONGO_HOST", "mongodb")
    port = int(os.getenv("MONGO_PORT", "27017"))
    user = os.getenv("MONGO_ROOT_USER", "hospital_mongo_admin")
    password = os.getenv("MONGO_ROOT_PASSWORD", "hospital_mongo_dev_pass")
    if user and password:
        return f"mongodb://{quote_plus(user)}:{quote_plus(password)}@{host}:{port}/?authSource=admin"
    return f"mongodb://{host}:{port}/"


class MongoManifestWriter:
    """Atomically upserts hourly ground-truth DQ injection counts via $inc."""

    def __init__(
        self,
        *,
        mongo_uri: str | None = None,
        database_name: str | None = None,
        collection_name: str | None = None,
        source: str = "live_simulator",
    ) -> None:
        self._mongo_uri = mongo_uri or build_mongo_uri()
        self._database_name = database_name or os.getenv("MONGO_DATABASE", "hospital_raw")
        self._collection_name = collection_name or os.getenv(
            "MONGO_MANIFEST_COLLECTION", "dq_injection_manifest"
        )
        self._source = source
        self._client: Any = None
        self._collection: Any = None

    def _ensure_collection(self) -> Any:
        if self._collection is not None:
            return self._collection

        from pymongo import ASCENDING, MongoClient

        self._client = MongoClient(self._mongo_uri, serverSelectionTimeoutMS=5000)
        db = self._client[self._database_name]
        collection = db[self._collection_name]
        collection.create_index(
            [("time_key", ASCENDING), ("anomaly_type", ASCENDING), ("source", ASCENDING)],
            name="uq_manifest_time_type_source",
            unique=True,
        )
        self._collection = collection
        return collection

    def flush(self, deltas: Mapping[tuple[int, AnomalyType], int]) -> int:
        """Atomically increment hourly manifest counts in MongoDB. Returns upserted/modified count."""
        non_empty = {key: int(count) for key, count in deltas.items() if count > 0}
        if not non_empty:
            return 0

        from pymongo import UpdateOne

        collection = self._ensure_collection()
        now_utc = datetime.now(timezone.utc)
        operations = []
        for (time_key, anomaly_type), count in sorted(non_empty.items()):
            hour_start_utc = wib_time_key_to_hour_start_utc(time_key)
            operations.append(
                UpdateOne(
                    {
                        "time_key": int(time_key),
                        "anomaly_type": str(anomaly_type),
                        "source": self._source,
                    },
                    {
                        "$inc": {"injected_count": count},
                        "$set": {
                            "hour_start_utc": hour_start_utc,
                            "updated_at": now_utc,
                        },
                        "$setOnInsert": {
                            "created_at": now_utc,
                        },
                    },
                    upsert=True,
                )
            )

        result = collection.bulk_write(operations, ordered=False)
        return int(result.upserted_count + result.modified_count)

    def close(self) -> None:
        if self._client is not None:
            try:
                self._client.close()
            finally:
                self._client = None
                self._collection = None
