"""MySQL master data catalog loader for the hospital device fleet."""

from __future__ import annotations

from dataclasses import dataclass
import logging
import os
import time

from src.etl.domain import DeviceMetadata

logger = logging.getLogger("hospital.simulator.catalog")

_CATALOG_QUERY = """
SELECT
    d.device_id,
    d.device_name,
    d.device_type,
    d.zone_id,
    d.location_id,
    l.location_name,
    d.ups_device_id
FROM devices d
INNER JOIN locations l ON l.location_id = d.location_id
WHERE d.is_active = TRUE
ORDER BY d.zone_id, d.device_type, d.device_id
"""


@dataclass(frozen=True)
class MySQLConfig:
    """Connection settings for MySQL master data."""

    host: str
    port: int
    database: str
    user: str
    password: str

    @classmethod
    def from_env(cls) -> "MySQLConfig":
        return cls(
            host=os.getenv("MYSQL_HOST", "mysql"),
            port=int(os.getenv("MYSQL_PORT", "3306")),
            database=os.getenv("MYSQL_DATABASE", "hospital_master"),
            user=os.getenv("MYSQL_USER", "hospital_master_user"),
            password=os.getenv("MYSQL_PASSWORD", "hospital_master_dev_pass"),
        )


def load_device_catalog_from_mysql(
    config: MySQLConfig | None = None,
    *,
    max_attempts: int = 15,
    retry_delay_sec: float = 2.0,
) -> dict[str, DeviceMetadata]:
    """Load active devices joined with locations from MySQL master data."""
    import pymysql

    cfg = config if config is not None else MySQLConfig.from_env()
    last_error: Exception | None = None

    for attempt in range(1, max_attempts + 1):
        conn = None
        try:
            conn = pymysql.connect(
                host=cfg.host,
                port=cfg.port,
                user=cfg.user,
                password=cfg.password,
                database=cfg.database,
                charset="utf8mb4",
                connect_timeout=5,
                read_timeout=10,
            )
            with conn.cursor() as cursor:
                cursor.execute(_CATALOG_QUERY)
                rows = cursor.fetchall()

            catalog: dict[str, DeviceMetadata] = {}
            for row in rows:
                device_id, device_name, device_type, zone_id, location_id, location_name, ups_device_id = row
                catalog[str(device_id)] = DeviceMetadata(
                    device_id=str(device_id),
                    device_name=str(device_name),
                    device_type=device_type,
                    zone_id=str(zone_id),
                    location_id=str(location_id),
                    location_name=str(location_name),
                    ups_device_id=str(ups_device_id) if ups_device_id else None,
                )

            if not catalog:
                raise RuntimeError("MySQL devices table returned 0 active devices")

            logger.info(
                "Loaded %d active devices from MySQL (%s:%s/%s)",
                len(catalog),
                cfg.host,
                cfg.port,
                cfg.database,
            )
            return catalog
        except Exception as exc:
            last_error = exc
            logger.warning("MySQL catalog load attempt %d/%d failed: %s", attempt, max_attempts, exc)
            if attempt < max_attempts:
                time.sleep(retry_delay_sec)
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass

    raise RuntimeError(
        f"Failed to load MySQL device catalog from {cfg.host}:{cfg.port}/{cfg.database} "
        f"after {max_attempts} attempts: {last_error}"
    )
