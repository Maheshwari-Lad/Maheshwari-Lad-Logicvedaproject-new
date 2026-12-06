"""Repeat-load idempotency test for monthly AEFS DuckDB ingestion."""

from __future__ import annotations

from pathlib import Path

from aefs.loader import DATA_TABLES, get_table_counts, init_db, load_month

REPO_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = REPO_ROOT / "AEFS_requests_Nov25_Oct26"
SAMPLE_MONTH_CSV = DATA_DIR / "AEFS_requests_2025_11.csv"
TARGETS_CSV = DATA_DIR / "AEFS_requests_targets.csv"


def test_repeat_load_same_month_leaves_row_counts_unchanged(tmp_path: Path) -> None:
    """Loading the same month twice must produce identical row counts across all data tables."""
    db_path = tmp_path / "repeat_load_test.duckdb"
    conn = init_db(db_path)

    try:
        first_result = load_month(conn, SAMPLE_MONTH_CSV, targets_csv_path=TARGETS_CSV)
        first_counts = get_table_counts(conn, DATA_TABLES)
        print(f"First load row counts ({first_result.load_month}): {first_counts}")

        second_result = load_month(conn, SAMPLE_MONTH_CSV, targets_csv_path=TARGETS_CSV)
        second_counts = get_table_counts(conn, DATA_TABLES)
        print(f"Second load row counts ({second_result.load_month}): {second_counts}")

        assert first_result.status == "SUCCESS"
        assert second_result.status == "NO_CHANGE"

        assert first_counts["raw_requests"] > 0
        assert first_counts["fact_requests"] > 0
        assert first_counts["reject_requests"] > 0
        assert first_counts["dim_site"] == 14
        assert first_counts["daily_site_metrics"] > 0

        assert second_counts == first_counts
        assert first_counts["raw_requests"] == (
            first_counts["fact_requests"] + first_counts["reject_requests"]
        )

        run_statuses = [
            row[0]
            for row in conn.execute(
                "SELECT status FROM etl_run_log ORDER BY started_at ASC"
            ).fetchall()
        ]
        assert run_statuses == ["SUCCESS", "NO_CHANGE"]
    finally:
        conn.close()
