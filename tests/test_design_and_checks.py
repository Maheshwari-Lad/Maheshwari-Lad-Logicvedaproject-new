"""Tests validating docs/design.md alignment, reason codes, and full 12-month load."""

from __future__ import annotations

from pathlib import Path

from aefs.checks import REASON_DESCRIPTIONS, ReasonCode, SiteTarget, validate_and_transform_row
from aefs.loader import DATA_TABLES, get_table_counts, init_db, load_all_months

REPO_ROOT = Path(__file__).resolve().parent.parent
DESIGN_DOC = REPO_ROOT / "docs" / "design.md"
DATA_DIR = REPO_ROOT / "AEFS_requests_Nov25_Oct26"

_SAMPLE_TARGETS = {
    "ARAVALI HEIGHTS": SiteTarget(
        site_key="ARAVALI_HEIGHTS",
        site_name="ARAVALI HEIGHTS",
        p1_hrs=2,
        p2_hrs=8,
        p3_hrs=48,
        hours_basis="CLOCK",
        p1_rate=5000.0,
        p2_rate=500.0,
        p3_rate=100.0,
        monthly_cap_rs=60000.0,
    )
}


def _base_row(**overrides: str) -> dict[str, str]:
    row = {
        "REQ_NO": "AE900001",
        "RAISED_ON": "08-11-2025 10:00",
        "COMPLETED_ON": "08-11-2025 11:00",
        "CATEGORY": "PLUMBING",
        "SITE": "ARAVALI HEIGHTS",
        "STATUS": "COMPLETED",
        "SOURCE": "HELPDESK",
        "RESIDENT": "Arun C.",
        "MOBILE": "9677085618",
        "FLAT": "T8-804",
        "PRIORITY": "P1",
    }
    row.update(overrides)
    return row


def test_design_doc_covers_all_tables_and_reason_codes() -> None:
    content = DESIGN_DOC.read_text(encoding="utf-8")
    assert "## Tables" in content
    for table_name in (
        "raw_requests",
        "reject_requests",
        "etl_run_log",
        "fact_requests",
        "dim_site",
        "daily_site_metrics",
    ):
        assert table_name in content

    for code in ReasonCode:
        assert code.value in content
        assert code in REASON_DESCRIPTIONS


def test_reason_codes_reject_invalid_rows() -> None:
    cases: list[tuple[dict[str, str], set[str], ReasonCode]] = [
        (_base_row(REQ_NO=""), set(), ReasonCode.MISSING_REQ_NO),
        (_base_row(CATEGORY="TEST", RESIDENT="TEST TEST"), set(), ReasonCode.TEST_RECORD),
        (_base_row(), {"AE900001"}, ReasonCode.DUPLICATE_REQ_NO),
        (_base_row(SITE=""), set(), ReasonCode.MISSING_SITE),
        (_base_row(SITE="NO SUCH SITE"), set(), ReasonCode.UNKNOWN_SITE),
        (_base_row(RAISED_ON="bad-date"), set(), ReasonCode.INVALID_RAISED_ON),
        (_base_row(COMPLETED_ON="bad-date"), set(), ReasonCode.INVALID_COMPLETED_ON),
        (_base_row(STATUS="BOGUS"), set(), ReasonCode.INVALID_STATUS),
        (_base_row(STATUS="COMPLETED", COMPLETED_ON=""), set(), ReasonCode.MISSING_COMPLETED_ON),
        (
            _base_row(STATUS="OPEN", COMPLETED_ON="08-11-2025 11:00"),
            set(),
            ReasonCode.COMPLETED_ON_NON_CLOSED,
        ),
        (
            _base_row(RAISED_ON="08-11-2025 12:00", COMPLETED_ON="08-11-2025 10:00"),
            set(),
            ReasonCode.COMPLETED_BEFORE_RAISED,
        ),
        (_base_row(PRIORITY=""), set(), ReasonCode.MISSING_PRIORITY),
        (_base_row(PRIORITY="P9"), set(), ReasonCode.UNKNOWN_PRIORITY),
        (_base_row(MOBILE="12345"), set(), ReasonCode.INVALID_MOBILE),
    ]

    for row, seen, expected_code in cases:
        result = validate_and_transform_row(
            row,
            row_num=1,
            load_month="2025_11",
            site_targets=_SAMPLE_TARGETS,
            seen_req_nos=set(seen),
        )
        assert getattr(result, "reason_code", None) == expected_code


def test_full_twelve_month_load_conservation(tmp_path: Path) -> None:
    db_path = tmp_path / "full_aefs.duckdb"
    conn = init_db(db_path)
    try:
        results = load_all_months(conn, DATA_DIR)
        assert len(results) == 12
        counts = get_table_counts(conn, DATA_TABLES)
        assert counts["dim_site"] == 14
        assert counts["raw_requests"] == 31722
        assert counts["raw_requests"] == counts["fact_requests"] + counts["reject_requests"]
        assert counts["daily_site_metrics"] > 0
    finally:
        conn.close()
