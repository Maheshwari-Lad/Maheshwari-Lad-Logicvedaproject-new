# logicveda-technologies-projectwork

LogicVeda Data Science and Analytics project repository for **AEFS Service Requests** (`AEFS_requests_Nov25_Oct26`) using DuckDB.

## Project Structure

- [docs/design.md](docs/design.md) — DuckDB warehouse table schemas, normalization rules, row-check reason codes, and repeat-load strategy.
- [docs/project_guide.md](docs/project_guide.md) — Full plain-English walkthrough of the data issues, ETL flow, DuckDB tables, and tests.
- [docs/AEFS_DuckDB_Project_Documentation.docx](docs/AEFS_DuckDB_Project_Documentation.docx) — Word document combining the full project walkthrough and DuckDB design specification.
- `src/aefs/` — DuckDB DDL (`schema.py`), row quality checks (`checks.py`), and idempotent monthly ETL loader (`loader.py`).
- `tests/test_repeat_load.py` — Repeat-load idempotency test verifying identical row counts when loading the same month twice.
- `tests/test_design_and_checks.py` — Design doc alignment, reason-code unit tests, and full 12-month load verification.
- `AEFS_requests_Nov25_Oct26/` — 12 monthly AEFS request CSVs (`2025_11` to `2026_10`) and `AEFS_requests_targets.csv`.

## Running Tests

Run the repeat-load test (or the full test suite) with one command from the repository root:

```powershell
.\.venv\Scripts\python.exe -m pytest -s
```

To run only the repeat-load test:

```powershell
.\.venv\Scripts\python.exe -m pytest tests/test_repeat_load.py -s
```

## Loading the Full Dataset into DuckDB

```powershell
.\.venv\Scripts\python.exe -m aefs.loader --db aefs_warehouse.duckdb --data-dir AEFS_requests_Nov25_Oct26
```
