"""Seam 1 offline contract tests for reproducibility, memory budget, repo hygiene, and README."""

from __future__ import annotations

from pathlib import Path
import re

REPO_ROOT = Path(__file__).resolve().parents[1]
COMPOSE_PATH = REPO_ROOT / "docker-compose.yml"
ENV_EXAMPLE_PATH = REPO_ROOT / ".env.example"
GITIGNORE_PATH = REPO_ROOT / ".gitignore"
README_PATH = REPO_ROOT / "README.md"
AIRFLOW_ENTRYPOINT_PATH = REPO_ROOT / "src" / "airflow" / "entrypoint.sh"

_LONG_RUNNING_SERVICES = (
    "mysql",
    "mongodb",
    "mosquitto",
    "kafka",
    "postgres",
    "mqtt-kafka-bridge",
    "mongo-sink",
    "simulator",
    "spark-streaming",
    "airflow",
    "grafana",
)
_ONE_SHOT_SERVICES = ("kafka-init", "init-backfill")


def _parse_mem_mb(raw: str) -> float:
    token = raw.strip().lower()
    if token.endswith("g"):
        return float(token[:-1]) * 1024.0
    if token.endswith("m"):
        return float(token[:-1])
    raise ValueError(f"Unsupported memory unit in {raw!r}")


def _extract_service_blocks(compose_text: str) -> dict[str, str]:
    blocks: dict[str, str] = {}
    for match in re.finditer(
        r"(?ms)^  ([a-zA-Z0-9_-]+):\r?\n(.*?)(?=^  [a-zA-Z0-9_-]+:\r?\n|^[a-zA-Z0-9_-]+:\r?\n|\Z)",
        compose_text,
    ):
        blocks[match.group(1)] = match.group(0)
    return blocks


def test_compose_host_ports_and_memory_budget_within_safe_bounds() -> None:
    compose_text = COMPOSE_PATH.read_text(encoding="utf-8")
    env_text = ENV_EXAMPLE_PATH.read_text(encoding="utf-8")
    blocks = _extract_service_blocks(compose_text)

    expected_services = set(_LONG_RUNNING_SERVICES) | set(_ONE_SHOT_SERVICES)
    assert expected_services.issubset(blocks.keys())

    required_port_vars = (
        ("mysql", "MYSQL_HOST_PORT", "3306"),
        ("mongodb", "MONGO_HOST_PORT", "27017"),
        ("mosquitto", "MOSQUITTO_HOST_PORT", "1883"),
        ("kafka", "KAFKA_HOST_PORT", "9094"),
        ("postgres", "POSTGRES_HOST_PORT", "5432"),
        ("spark-streaming", "SPARK_UI_HOST_PORT", "4040"),
        ("airflow", "AIRFLOW_HOST_PORT", "8080"),
        ("grafana", "GRAFANA_HOST_PORT", "3000"),
    )
    for svc, var_name, container_port in required_port_vars:
        assert f"{var_name}=" in env_text, f"{var_name} missing from .env.example"
        assert re.search(rf"\$\{{{var_name}:-\d+\}}:{container_port}", blocks[svc]), (
            f"Service '{svc}' port must be configurable via ${{{var_name}:-...}}:{container_port}"
        )

    long_running_mem_mb = 0.0
    for svc in expected_services:
        mem_match = re.search(
            r"mem_limit:\s*(?:\$\{[A-Z0-9_]+:-([0-9]+[mgMG])\}|([0-9]+[mgMG]))",
            blocks[svc],
        )
        assert mem_match is not None, f"Service '{svc}' must declare mem_limit"
        mem_val = mem_match.group(1) or mem_match.group(2)
        if svc in _LONG_RUNNING_SERVICES:
            long_running_mem_mb += _parse_mem_mb(mem_val)

    # Aggregate configured cap across all 11 long-running services stays <= 3.375 GiB (~3.3 GB target).
    assert long_running_mem_mb <= 3456.0, (
        f"Aggregate long-running mem_limit too high: {long_running_mem_mb:.1f} MiB"
    )

    # Airflow starts scheduler + webserver directly (without unused triggerer) and reaps exited children via wait -n.
    entrypoint_text = AIRFLOW_ENTRYPOINT_PATH.read_text(encoding="utf-8")
    assert "airflow scheduler" in entrypoint_text
    assert "airflow webserver" in entrypoint_text
    assert "wait -n" in entrypoint_text
    assert "airflow standalone" not in entrypoint_text


def test_repo_hygiene_excludes_volumes_env_secrets_and_caches() -> None:
    gitignore_text = GITIGNORE_PATH.read_text(encoding="utf-8")
    for pattern in (
        ".env",
        ".venv/",
        "venv/",
        "mysql_data/",
        "mongo_data/",
        "postgres_data/",
        "kafka_data/",
        "spark-checkpoints/",
        "volumes/",
    ):
        assert pattern in gitignore_text, f"Missing '{pattern}' in .gitignore"

    # No live .env or local DB volume directories should be left in the repository tree.
    assert not (REPO_ROOT / ".env").exists(), "Remove local .env before submission; use .env.example"
    for forbidden_dir in ("mysql_data", "mongo_data", "postgres_data", "kafka_data", "volumes"):
        assert not (REPO_ROOT / forbidden_dir).exists(), f"Forbidden volume dir '{forbidden_dir}' exists"

    env_text = ENV_EXAMPLE_PATH.read_text(encoding="utf-8")
    assert "dev_pass" in env_text or "dev_secret" in env_text
    for line in env_text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, val = stripped.split("=", 1)
        if any(secret_tok in key for secret_tok in ("PASSWORD", "SECRET")):
            assert val, f"{key} in .env.example must have a non-empty placeholder"
            assert "dev_pass" in val or "dev_secret" in val, (
                f"{key} in .env.example should clearly be a dev placeholder, got {val!r}"
            )


def test_readme_contains_complete_zero_to_running_reproducibility_guide() -> None:
    assert README_PATH.exists(), "README.md must exist at repository root"
    readme = README_PATH.read_text(encoding="utf-8")

    for required_ref in (
        ".env.example",
        ".env",
        "docker compose",
        "SIMULATOR_PREAGED_DEMO",
        "GRAFANA_HOST_PORT",
        "AIRFLOW_HOST_PORT",
        "SPARK_UI_HOST_PORT",
        "3000",
        "8080",
        "4040",
        "pytest",
        "RUN_E2E_SMOKE",
        "test_e2e_live_stack.py",
        "init-backfill",
        "hospital_batch_etl_dag",
    ):
        assert required_ref in readme, f"README.md missing reproducibility reference '{required_ref}'"
