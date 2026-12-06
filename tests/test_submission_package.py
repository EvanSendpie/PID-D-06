"""Seam 1 offline contract tests for Issue 14 final submission package deliverables."""

from __future__ import annotations

from pathlib import Path
import re

from src.etl.domain import DEFAULT_DEVICE_CATALOG

REPO_ROOT = Path(__file__).resolve().parents[1]
LAPORAN_PATH = REPO_ROOT / "laporan.md"
SLIDES_HTML_PATH = REPO_ROOT / "docs" / "slides.html"
SLIDES_PDF_PATH = REPO_ROOT / "slides.pdf"
DEMO_SCRIPT_PATH = REPO_ROOT / "docs" / "demo-script.md"
VIDEO_DEMO_LINK_PATH = REPO_ROOT / "video-demo.link"

TEAM_MEMBERS = (
    ("225150307111061_Joab_Suliyan_Purba.md", "Joab Suliyan Purba", "225150307111061", "feat/master-data-storage"),
    ("245150300111043_Mochammad_Salman_Al_Farizy.md", "Mochammad Salman Al Farizy", "245150300111043", "feat/grafana-docs"),
    ("245150307111039_Stefanus_Evan_Anggawardhana.md", "Stefanus Evan Anggawardhana", "245150307111039", "feat/core-pipeline"),
)

KEY_7D_METRICS = ("201.600", "12.228", "100,00%", "89,61%", "96,72%", "FRG-PHARM-02", "FRG-LAB-01")


def test_laporan_contains_all_mandatory_sections_and_deterministic_numbers() -> None:
    assert LAPORAN_PATH.exists(), "laporan.md must exist at repository root"
    text = LAPORAN_PATH.read_text(encoding="utf-8")

    # Architecture diagram & TelemetryReading 5-field contract
    assert "```mermaid" in text
    assert "flowchart" in text
    for field in ("device_id", "device_type", "location_id", "timestamp", "data"):
        assert field in text, f"laporan.md missing TelemetryReading field '{field}'"
    for topic in ("hospital.telemetry.raw", "hospital.alerts"):
        assert topic in text, f"laporan.md missing Kafka topic '{topic}'"

    # All 20 canonical devices
    assert len(DEFAULT_DEVICE_CATALOG) == 20
    for dev_id in DEFAULT_DEVICE_CATALOG:
        assert dev_id in text, f"laporan.md missing device '{dev_id}'"

    # Star Schema + dual-schema serving tables
    for table_name in (
        "dim_device",
        "dim_location",
        "dim_time",
        "dim_alert_type",
        "fact_reading_hourly",
        "fact_alert",
        "fact_cold_chain_daily",
        "fact_dq_report",
        "dq_quarantine",
        "serving.rt_window_1m",
        "serving.rt_window_15m",
        "serving.rt_active_alerts",
    ):
        assert table_name in text, f"laporan.md missing table '{table_name}'"

    # Data Quality Injected vs Caught deterministic 7-day totals (BACKFILL_SEED=42)
    for dq_token in (
        "null_value",
        "out_of_range",
        "duplicate",
        "inconsistent_format",
        "dq_injection_manifest",
        "tanpa pernah menyertakan atribut `is_dirty`",
        "3.125",
        "3.038",
        "3.033",
        "3.032",
        "6.157",
        *KEY_7D_METRICS,
    ):
        assert dq_token in text, f"laporan.md missing DQ/metric token '{dq_token}'"

    # Cold-chain signature & pre-aged demo evidence
    for cc_token in (
        "DOOR_LEFT_OPEN",
        "UPS_POWER_EVENT",
        "COOLING_DRIFT",
        "ComplianceRate",
        "ExcursionSeverity",
        "> 300s",
        "> 1800s",
        "300 detik",
        "1800 detik",
        "<= 1 menit",
    ):
        assert cc_token in text, f"laporan.md missing cold-chain signature token '{cc_token}'"

    # Three data-backed findings referencing seven_day_queries.sql
    for finding_token in (
        "Temuan 1",
        "Temuan 2",
        "Temuan 3",
        "seven_day_queries.sql",
        "**105**",
        "**196**",
        "**136**",
        "**60**",
        "121 dari 196",
        "**292**",
        "**14** jam berbeda",
    ):
        assert finding_token in text, f"laporan.md missing finding token '{finding_token}'"

    # Generative AI disclosure & all 3 team members with NIMs
    assert "Pernyataan Penggunaan AI Generatif" in text
    for _filename, name, nim, branch in TEAM_MEMBERS:
        assert name in text
        assert nim in text
        assert branch in text

    # Canonical GLOSSARY.md vocabulary
    for glossary_term in (
        "HospitalZone",
        "Location",
        "CriticalRoom",
        "MedicineFridge",
        "UpsUnit",
        "TelemetryReading",
        "DataQualityAnomaly",
        "QuarantinedReading",
        "HospitalShift",
        "ColdChainExcursion",
        "OperationalAlert",
    ):
        assert glossary_term in text, f"laporan.md missing GLOSSARY term '{glossary_term}'"


def test_slides_pdf_and_demo_materials_cover_full_end_to_end_flow() -> None:
    assert SLIDES_HTML_PATH.exists(), "docs/slides.html must exist"
    slides_html = SLIDES_HTML_PATH.read_text(encoding="utf-8")
    assert "PID-D-06" in slides_html
    for _filename, name, _nim, _branch in TEAM_MEMBERS:
        assert name in slides_html, f"docs/slides.html missing '{name}'"
    for token in KEY_7D_METRICS:
        assert token in slides_html, f"docs/slides.html missing '{token}'"

    assert SLIDES_PDF_PATH.exists(), "slides.pdf must exist at repository root"
    pdf_bytes = SLIDES_PDF_PATH.read_bytes()
    assert pdf_bytes.startswith(b"%PDF-"), "slides.pdf must have valid PDF header"
    assert len(pdf_bytes) > 20_000, f"slides.pdf unexpectedly small: {len(pdf_bytes)} bytes"
    page_markers = re.findall(rb"/Type\s*/Page(?!s)\b", pdf_bytes)
    assert len(page_markers) == 12, f"Expected exact 12 slides in slides.pdf, found {len(page_markers)}"

    assert DEMO_SCRIPT_PATH.exists(), "docs/demo-script.md must exist"
    demo_text = DEMO_SCRIPT_PATH.read_text(encoding="utf-8")
    for flow_token in (
        "simulator",
        "MQTT",
        "Kafka",
        "MongoDB",
        "Spark",
        "Airflow",
        "PostgreSQL",
        "Grafana",
        "SIMULATOR_PREAGED_DEMO",
        "hospital_batch_etl_dag",
        "Injected vs Caught",
        "pytest",
        "05:00",
    ):
        assert flow_token in demo_text, f"docs/demo-script.md missing '{flow_token}'"

    assert VIDEO_DEMO_LINK_PATH.exists(), "video-demo.link must exist at repository root"
    link_text = VIDEO_DEMO_LINK_PATH.read_text(encoding="utf-8")
    assert "VIDEO_DEMO_URL=" in link_text
    assert "demo-script.md" in link_text


def test_individual_reflections_exist_for_all_three_members() -> None:
    refleksi_dir = REPO_ROOT / "refleksi"
    assert refleksi_dir.is_dir(), "refleksi/ directory must exist"

    actual_md = sorted(p.name for p in refleksi_dir.glob("*.md"))
    assert actual_md == sorted(item[0] for item in TEAM_MEMBERS)

    for filename, name, nim, branch in TEAM_MEMBERS:
        body = (refleksi_dir / filename).read_text(encoding="utf-8")
        assert name in body, f"{filename} missing member name '{name}'"
        assert nim in body, f"{filename} missing NIM '{nim}'"
        assert branch in body, f"{filename} missing branch '{branch}'"
        for section in ("Kontribusi", "Kendala", "Pembelajaran"):
            assert section in body, f"{filename} missing section '{section}'"


def test_git_submission_guide_and_readme_submission_index() -> None:
    guide_path = REPO_ROOT / "docs" / "git-submission-guide.md"
    assert guide_path.exists(), "docs/git-submission-guide.md must exist"
    guide_text = guide_path.read_text(encoding="utf-8")
    for _filename, name, _nim, branch in TEAM_MEMBERS:
        assert name in guide_text
        assert branch in guide_text
    for token in (".env", ".venv/", "video-demo.link", "main"):
        assert token in guide_text, f"docs/git-submission-guide.md missing '{token}'"

    readme_text = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    for ref in (
        "laporan.md",
        "slides.pdf",
        "video-demo.link",
        "refleksi/",
        "docs/demo-script.md",
        "docs/git-submission-guide.md",
    ):
        assert ref in readme_text, f"README.md missing submission index ref '{ref}'"
