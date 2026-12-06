"""Idempotent DuckDB monthly ETL loader for AEFS service requests."""

from __future__ import annotations

import argparse
import csv
import hashlib
import re
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable

import duckdb
import pyarrow as pa

from aefs.checks import (
    RejectedRequest,
    SiteTarget,
    ValidatedRequest,
    make_site_key,
    validate_and_transform_row,
)
from aefs.schema import ensure_schema

DATA_TABLES: tuple[str, ...] = (
    "raw_requests",
    "reject_requests",
    "dim_site",
    "fact_requests",
    "daily_site_metrics",
)

_MONTH_FILENAME_RE = re.compile(r"(\d{4}_\d{2})\.csv$")

_RAW_ARROW_SCHEMA = pa.schema(
    [
        ("run_id", pa.string()),
        ("load_month", pa.string()),
        ("source_file", pa.string()),
        ("row_num", pa.int32()),
        ("req_no", pa.string()),
        ("raised_on", pa.string()),
        ("completed_on", pa.string()),
        ("category", pa.string()),
        ("site", pa.string()),
        ("status", pa.string()),
        ("source", pa.string()),
        ("resident", pa.string()),
        ("mobile", pa.string()),
        ("flat", pa.string()),
        ("priority", pa.string()),
        ("ingested_at", pa.timestamp("us")),
    ]
)

_FACT_ARROW_SCHEMA = pa.schema(
    [
        ("req_no", pa.string()),
        ("load_month", pa.string()),
        ("raised_on", pa.timestamp("us")),
        ("completed_on", pa.timestamp("us")),
        ("category_raw", pa.string()),
        ("category_norm", pa.string()),
        ("site_key", pa.string()),
        ("site_name", pa.string()),
        ("status", pa.string()),
        ("source", pa.string()),
        ("resident", pa.string()),
        ("mobile", pa.string()),
        ("flat_raw", pa.string()),
        ("tower", pa.string()),
        ("unit_no", pa.string()),
        ("is_common_area", pa.bool_()),
        ("priority_raw", pa.string()),
        ("priority", pa.string()),
        ("sla_target_hrs", pa.int32()),
        ("resolution_hrs", pa.float64()),
        ("sla_breached", pa.bool_()),
        ("penalty_rs", pa.float64()),
        ("run_id", pa.string()),
        ("loaded_at", pa.timestamp("us")),
    ]
)

_REJECT_ARROW_SCHEMA = pa.schema(
    [
        ("reject_id", pa.string()),
        ("run_id", pa.string()),
        ("load_month", pa.string()),
        ("source_file", pa.string()),
        ("row_num", pa.int32()),
        ("reason_code", pa.string()),
        ("reason_detail", pa.string()),
        ("req_no", pa.string()),
        ("raised_on", pa.string()),
        ("completed_on", pa.string()),
        ("category", pa.string()),
        ("site", pa.string()),
        ("status", pa.string()),
        ("source", pa.string()),
        ("resident", pa.string()),
        ("mobile", pa.string()),
        ("flat", pa.string()),
        ("priority", pa.string()),
        ("rejected_at", pa.timestamp("us")),
    ]
)


def _bulk_insert(
    conn: duckdb.DuckDBPyConnection,
    table_name: str,
    arrow_schema: pa.Schema,
    rows: list[tuple],
) -> None:
    """Bulk-insert row tuples into DuckDB via a zero-copy PyArrow view."""
    if not rows:
        return
    columns = list(zip(*rows))
    arrow_table = pa.Table.from_arrays(
        [pa.array(col, type=field.type) for col, field in zip(columns, arrow_schema)],
        schema=arrow_schema,
    )
    view_name = f"_stg_{table_name}"
    conn.register(view_name, arrow_table)
    try:
        conn.execute(f"INSERT INTO {table_name} SELECT * FROM {view_name}")
    finally:
        conn.unregister(view_name)


@dataclass(frozen=True)
class LoadResult:
    """Summary metrics returned by load_month."""

    run_id: str
    load_month: str
    source_file: str
    file_hash: str
    status: str
    rows_read: int
    rows_loaded: int
    rows_rejected: int


def _utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def infer_load_month(csv_path: Path) -> str:
    """Extract YYYY_MM partition key from a monthly AEFS CSV filename."""
    match = _MONTH_FILENAME_RE.search(csv_path.name)
    if not match:
        raise ValueError(
            f"Cannot infer YYYY_MM load_month from filename {csv_path.name!r}; pass load_month explicitly."
        )
    return match.group(1)


def init_db(db_path: str | Path = ":memory:") -> duckdb.DuckDBPyConnection:
    """Open a DuckDB connection and ensure all warehouse tables exist."""
    conn = duckdb.connect(str(db_path))
    ensure_schema(conn)
    return conn


def get_table_counts(
    conn: duckdb.DuckDBPyConnection,
    tables: Iterable[str] = DATA_TABLES,
) -> dict[str, int]:
    """Return row counts for the specified warehouse tables."""
    counts: dict[str, int] = {}
    for table in tables:
        row = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()
        counts[table] = int(row[0]) if row else 0
    return counts


def load_dim_site(
    conn: duckdb.DuckDBPyConnection,
    targets_csv_path: str | Path,
) -> dict[str, SiteTarget]:
    """Idempotently upsert dim_site from AEFS_requests_targets.csv."""
    targets_path = Path(targets_csv_path)
    now = _utc_now()
    targets: dict[str, SiteTarget] = {}
    upsert_rows: list[tuple] = []

    with targets_path.open("r", encoding="utf-8", newline="") as fh:
        for row in csv.DictReader(fh):
            site_name = row["SITE"].strip().upper()
            site_key = make_site_key(site_name)
            target = SiteTarget(
                site_key=site_key,
                site_name=site_name,
                p1_hrs=int(row["P1_HRS"]),
                p2_hrs=int(row["P2_HRS"]),
                p3_hrs=int(row["P3_HRS"]),
                hours_basis=row["HOURS_BASIS"].strip().upper(),
                p1_rate=float(row["P1_RATE"]),
                p2_rate=float(row["P2_RATE"]),
                p3_rate=float(row["P3_RATE"]),
                monthly_cap_rs=float(row["MONTHLY_CAP_RS"]),
            )
            targets[site_name] = target
            upsert_rows.append(
                (
                    target.site_key,
                    target.site_name,
                    target.p1_hrs,
                    target.p2_hrs,
                    target.p3_hrs,
                    target.hours_basis,
                    target.p1_rate,
                    target.p2_rate,
                    target.p3_rate,
                    target.monthly_cap_rs,
                    now,
                )
            )

    conn.executemany(
        """
        INSERT INTO dim_site (
            site_key, site_name, p1_hrs, p2_hrs, p3_hrs,
            hours_basis, p1_rate, p2_rate, p3_rate, monthly_cap_rs, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (site_key) DO UPDATE SET
            site_name = excluded.site_name,
            p1_hrs = excluded.p1_hrs,
            p2_hrs = excluded.p2_hrs,
            p3_hrs = excluded.p3_hrs,
            hours_basis = excluded.hours_basis,
            p1_rate = excluded.p1_rate,
            p2_rate = excluded.p2_rate,
            p3_rate = excluded.p3_rate,
            monthly_cap_rs = excluded.monthly_cap_rs,
            updated_at = excluded.updated_at
        """,
        upsert_rows,
    )
    return targets


def _refresh_daily_site_metrics(
    conn: duckdb.DuckDBPyConnection,
    affected_dates: list,
    updated_at: datetime,
) -> None:
    """Recompute daily_site_metrics deterministically for all affected metric_date values."""
    if not affected_dates:
        return
    placeholders = ", ".join(["?"] * len(affected_dates))
    conn.execute(
        f"DELETE FROM daily_site_metrics WHERE metric_date IN ({placeholders})",
        affected_dates,
    )
    conn.execute(
        f"""
        INSERT INTO daily_site_metrics (
            metric_date,
            load_month,
            site_key,
            site_name,
            total_requests,
            completed_requests,
            open_requests,
            p1_count,
            p2_count,
            p3_count,
            sla_breached_count,
            sla_compliance_pct,
            avg_resolution_hrs,
            estimated_penalty_rs,
            updated_at
        )
        SELECT
            CAST(raised_on AS DATE) AS metric_date,
            strftime(CAST(raised_on AS DATE), '%Y_%m') AS load_month,
            site_key,
            site_name,
            COUNT(*)::INTEGER AS total_requests,
            SUM(CASE WHEN status = 'COMPLETED' THEN 1 ELSE 0 END)::INTEGER AS completed_requests,
            SUM(CASE WHEN status <> 'COMPLETED' THEN 1 ELSE 0 END)::INTEGER AS open_requests,
            SUM(CASE WHEN priority = 'P1' THEN 1 ELSE 0 END)::INTEGER AS p1_count,
            SUM(CASE WHEN priority = 'P2' THEN 1 ELSE 0 END)::INTEGER AS p2_count,
            SUM(CASE WHEN priority = 'P3' THEN 1 ELSE 0 END)::INTEGER AS p3_count,
            SUM(CASE WHEN sla_breached THEN 1 ELSE 0 END)::INTEGER AS sla_breached_count,
            CASE
                WHEN SUM(CASE WHEN status = 'COMPLETED' THEN 1 ELSE 0 END) = 0 THEN NULL
                ELSE ROUND(
                    100.0 * SUM(CASE WHEN status = 'COMPLETED' AND NOT sla_breached THEN 1 ELSE 0 END)
                    / SUM(CASE WHEN status = 'COMPLETED' THEN 1 ELSE 0 END),
                    2
                )
            END AS sla_compliance_pct,
            ROUND(AVG(resolution_hrs), 4) AS avg_resolution_hrs,
            ROUND(SUM(penalty_rs), 2) AS estimated_penalty_rs,
            ? AS updated_at
        FROM fact_requests
        WHERE CAST(raised_on AS DATE) IN ({placeholders})
        GROUP BY CAST(raised_on AS DATE), site_key, site_name
        """,
        [updated_at, *affected_dates],
    )


def load_month(
    db_or_conn: duckdb.DuckDBPyConnection | str | Path,
    csv_path: str | Path,
    *,
    targets_csv_path: str | Path | None = None,
    load_month: str | None = None,
) -> LoadResult:
    """Idempotently load a single monthly CSV into DuckDB warehouse tables."""
    owns_conn = not isinstance(db_or_conn, duckdb.DuckDBPyConnection)
    conn = init_db(db_or_conn) if owns_conn else db_or_conn
    ensure_schema(conn)

    csv_file = Path(csv_path)
    month_key = load_month or infer_load_month(csv_file)
    targets_file = (
        Path(targets_csv_path)
        if targets_csv_path is not None
        else csv_file.parent / "AEFS_requests_targets.csv"
    )
    run_id = str(uuid.uuid4())
    started_at = _utc_now()
    file_hash = _sha256_file(csv_file)

    try:
        with csv_file.open("r", encoding="utf-8", newline="") as fh:
            raw_rows = list(csv.DictReader(fh))

        prev_hash_row = conn.execute(
            """
            SELECT file_hash
            FROM etl_run_log
            WHERE load_month = ? AND status IN ('SUCCESS', 'NO_CHANGE')
            ORDER BY started_at DESC
            LIMIT 1
            """,
            [month_key],
        ).fetchone()
        is_unchanged = prev_hash_row is not None and prev_hash_row[0] == file_hash

        conn.execute("BEGIN TRANSACTION")
        try:
            site_targets = load_dim_site(conn, targets_file)

            prior_dates = {
                row[0]
                for row in conn.execute(
                    "SELECT DISTINCT CAST(raised_on AS DATE) FROM fact_requests WHERE load_month = ?",
                    [month_key],
                ).fetchall()
            }

            conn.execute("DELETE FROM fact_requests WHERE load_month = ?", [month_key])
            conn.execute("DELETE FROM reject_requests WHERE load_month = ?", [month_key])
            conn.execute("DELETE FROM raw_requests WHERE load_month = ?", [month_key])

            existing_req_rows = conn.execute("SELECT req_no FROM fact_requests").fetchall()
            seen_req_nos: set[str] = {r[0] for r in existing_req_rows}

            ingested_at = _utc_now()
            raw_batch: list[tuple] = []
            fact_batch: list[tuple] = []
            reject_batch: list[tuple] = []
            new_dates: set = set()

            for row_num, raw_row in enumerate(raw_rows, start=1):
                raw_batch.append(
                    (
                        run_id,
                        month_key,
                        csv_file.name,
                        row_num,
                        raw_row.get("REQ_NO"),
                        raw_row.get("RAISED_ON"),
                        raw_row.get("COMPLETED_ON"),
                        raw_row.get("CATEGORY"),
                        raw_row.get("SITE"),
                        raw_row.get("STATUS"),
                        raw_row.get("SOURCE"),
                        raw_row.get("RESIDENT"),
                        raw_row.get("MOBILE"),
                        raw_row.get("FLAT"),
                        raw_row.get("PRIORITY"),
                        ingested_at,
                    )
                )

                result = validate_and_transform_row(
                    raw_row,
                    row_num=row_num,
                    load_month=month_key,
                    site_targets=site_targets,
                    seen_req_nos=seen_req_nos,
                )

                if isinstance(result, ValidatedRequest):
                    new_dates.add(result.raised_on.date())
                    fact_batch.append(
                        (
                            result.req_no,
                            result.load_month,
                            result.raised_on,
                            result.completed_on,
                            result.category_raw,
                            result.category_norm,
                            result.site_key,
                            result.site_name,
                            result.status,
                            result.source,
                            result.resident,
                            result.mobile,
                            result.flat_raw,
                            result.tower,
                            result.unit_no,
                            result.is_common_area,
                            result.priority_raw,
                            result.priority,
                            result.sla_target_hrs,
                            result.resolution_hrs,
                            result.sla_breached,
                            result.penalty_rs,
                            run_id,
                            ingested_at,
                        )
                    )
                else:
                    assert isinstance(result, RejectedRequest)
                    reject_id = f"{month_key}:{result.row_num}:{result.reason_code.value}"
                    reject_batch.append(
                        (
                            reject_id,
                            run_id,
                            month_key,
                            csv_file.name,
                            result.row_num,
                            result.reason_code.value,
                            result.reason_detail,
                            raw_row.get("REQ_NO"),
                            raw_row.get("RAISED_ON"),
                            raw_row.get("COMPLETED_ON"),
                            raw_row.get("CATEGORY"),
                            raw_row.get("SITE"),
                            raw_row.get("STATUS"),
                            raw_row.get("SOURCE"),
                            raw_row.get("RESIDENT"),
                            raw_row.get("MOBILE"),
                            raw_row.get("FLAT"),
                            raw_row.get("PRIORITY"),
                            ingested_at,
                        )
                    )

            _bulk_insert(conn, "raw_requests", _RAW_ARROW_SCHEMA, raw_batch)
            _bulk_insert(conn, "fact_requests", _FACT_ARROW_SCHEMA, fact_batch)
            _bulk_insert(conn, "reject_requests", _REJECT_ARROW_SCHEMA, reject_batch)

            affected_dates = sorted(prior_dates | new_dates)
            _refresh_daily_site_metrics(conn, affected_dates, ingested_at)

            run_status = "NO_CHANGE" if is_unchanged else "SUCCESS"
            finished_at = _utc_now()
            conn.execute(
                """
                INSERT INTO etl_run_log (
                    run_id, load_month, source_file, file_hash,
                    started_at, finished_at, status,
                    rows_read, rows_loaded, rows_rejected, error_message
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)
                """,
                [
                    run_id,
                    month_key,
                    csv_file.name,
                    file_hash,
                    started_at,
                    finished_at,
                    run_status,
                    len(raw_rows),
                    len(fact_batch),
                    len(reject_batch),
                ],
            )
            conn.execute("COMMIT")
        except Exception as exc:
            conn.execute("ROLLBACK")
            conn.execute(
                """
                INSERT INTO etl_run_log (
                    run_id, load_month, source_file, file_hash,
                    started_at, finished_at, status,
                    rows_read, rows_loaded, rows_rejected, error_message
                ) VALUES (?, ?, ?, ?, ?, ?, 'FAILED', 0, 0, 0, ?)
                """,
                [run_id, month_key, csv_file.name, file_hash, started_at, _utc_now(), str(exc)],
            )
            raise

        return LoadResult(
            run_id=run_id,
            load_month=month_key,
            source_file=csv_file.name,
            file_hash=file_hash,
            status=run_status,
            rows_read=len(raw_rows),
            rows_loaded=len(fact_batch),
            rows_rejected=len(reject_batch),
        )
    finally:
        if owns_conn:
            conn.close()


def load_all_months(
    db_or_conn: duckdb.DuckDBPyConnection | str | Path,
    data_dir: str | Path,
) -> list[LoadResult]:
    """Load all AEFS_requests_YYYY_MM.csv files in data_dir in chronological order."""
    owns_conn = not isinstance(db_or_conn, duckdb.DuckDBPyConnection)
    conn = init_db(db_or_conn) if owns_conn else db_or_conn
    try:
        base = Path(data_dir)
        targets_file = base / "AEFS_requests_targets.csv"
        monthly_files = sorted(base.glob("AEFS_requests_20*.csv"))
        return [
            load_month(conn, monthly_file, targets_csv_path=targets_file)
            for monthly_file in monthly_files
        ]
    finally:
        if owns_conn:
            conn.close()


def _main() -> None:
    parser = argparse.ArgumentParser(description="Load AEFS monthly request CSVs into DuckDB.")
    parser.add_argument("--db", default="aefs_warehouse.duckdb", help="DuckDB database file path.")
    parser.add_argument(
        "--data-dir",
        default="AEFS_requests_Nov25_Oct26",
        help="Directory containing monthly AEFS CSVs and AEFS_requests_targets.csv.",
    )
    args = parser.parse_args()

    results = load_all_months(args.db, args.data_dir)
    for res in results:
        print(
            f"{res.load_month}: status={res.status} read={res.rows_read} "
            f"loaded={res.rows_loaded} rejected={res.rows_rejected}"
        )


if __name__ == "__main__":
    _main()
