"""Stateful ColdChainExcursion / OperationalAlert evaluation per Spark micro-batch (ADR-0004, ADR-0006)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import json
import logging
from typing import Any, Callable, Iterable, Mapping, Protocol

from src.etl.domain import (
    AlertTransitionEvent,
    DomainEngine,
    DomainState,
    OperationalAlertRecord,
)
from src.etl.dq import _ensure_utc
from src.streaming.master_data import MasterDataSnapshot
from src.streaming.serving_store import ServingStore

logger = logging.getLogger("hospital.streaming.alerts")

StoreRunner = Callable[[Callable[[ServingStore], Any]], Any]


class AlertPublisher(Protocol):
    """Sink for status-transition events (Kafka alert topic in production)."""

    def publish(self, events: list[AlertTransitionEvent]) -> None: ...


def transition_to_kafka_message(event: AlertTransitionEvent) -> tuple[str, str]:
    """Encode a transition event as (key, JSON value); key keeps one incident ordered per partition."""
    payload = {
        "alert_dedup_key": event.alert_dedup_key,
        "device_id": event.device_id,
        "device_type": event.device_type,
        "zone_id": event.zone_id,
        "location_id": event.location_id,
        "alert_code": event.alert_code,
        "transition": event.transition,
        "severity": event.severity,
        "status": event.status,
        "excursion_cause": event.excursion_cause,
        "event_ts": _ensure_utc(event.event_ts).isoformat(),
        "started_at": _ensure_utc(event.started_at).isoformat(),
        "duration_sec": event.duration_sec,
        "current_value": event.current_value,
        "message": event.message,
    }
    return event.alert_dedup_key, json.dumps(payload, separators=(",", ":"))


class SparkKafkaAlertPublisher:
    """Publishes transition events through Spark's Kafka batch sink (jars already shipped)."""

    def __init__(self, spark: Any, bootstrap_servers: str, topic: str) -> None:
        self._spark = spark
        self._bootstrap = bootstrap_servers
        self._topic = topic

    def publish(self, events: list[AlertTransitionEvent]) -> None:
        if not events:
            return
        rows = [transition_to_kafka_message(e) for e in events]
        (
            self._spark.createDataFrame(rows, schema="key string, value string")
            .write.format("kafka")
            .option("kafka.bootstrap.servers", self._bootstrap)
            .option("topic", self._topic)
            .save()
        )


@dataclass(frozen=True)
class AlertBatchOutcome:
    """What one micro-batch changed."""

    transitions: list[AlertTransitionEvent]
    alerts_upserted: int
    quarantined: int


class AlertBatchProcessor:
    """Runs the shared DomainEngine over each micro-batch with state persisted in `serving`.

    State is loaded from PostgreSQL on first use (restart-safe), advanced only after the
    batch is committed, and only status transitions are published downstream.
    """

    def __init__(
        self,
        *,
        run_store: StoreRunner,
        publisher: AlertPublisher | None = None,
        engine: DomainEngine | None = None,
        retention_hours: int = 24,
    ) -> None:
        self._run_store = run_store
        self._publisher = publisher
        self._engine = engine if engine is not None else DomainEngine()
        self._retention_hours = retention_hours
        self._state: DomainState | None = None

    def _apply_master_data(self, snapshot: MasterDataSnapshot) -> None:
        self._engine.update_rules(
            devices=snapshot.devices or None,
            thresholds=snapshot.thresholds or None,
            alert_rules=snapshot.alert_rules or None,
        )

    def process(
        self,
        raw_records: Iterable[Mapping[str, Any]],
        snapshot: MasterDataSnapshot,
    ) -> AlertBatchOutcome:
        self._apply_master_data(snapshot)
        if self._state is None:
            self._state = self._run_store(lambda store: store.load_domain_state())

        result = self._engine.process_raw_readings(
            raw_records,
            state=self._state,
            source_pipeline="spark_streaming",
        )
        quarantined = result.dq_result.quarantined_count if result.dq_result is not None else 0

        self._run_store(
            lambda store: store.save_alert_state(result.state.fridge_states.values(), result.alerts)
        )
        self._state = result.state

        if self._publisher is not None and result.transitions:
            try:
                self._publisher.publish(result.transitions)
            except Exception:
                logger.exception("Failed to publish %d alert transitions", len(result.transitions))
        return AlertBatchOutcome(
            transitions=result.transitions,
            alerts_upserted=len(result.alerts),
            quarantined=quarantined,
        )

    def housekeep(self, reference_ts: datetime | None = None) -> int:
        """Prune RESOLVED alerts older than the retention window; open alerts are never removed."""
        ref = reference_ts or datetime.now(timezone.utc)
        return self._run_store(
            lambda store: store.prune_resolved_alerts(
                retention_hours=self._retention_hours, reference_ts=ref
            )
        )
