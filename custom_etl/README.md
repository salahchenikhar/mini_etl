# Student ETL CLI

A small standalone Python implementation of the Apache Hop `etl.hpl` student pipeline. It reads the same Excel, JSON, PostgreSQL, and MySQL sources, applies the transformations and three configured reject routes, then optionally replaces the target tables.

## Requirements

- Python 3.10+
- Reachable local source databases (PostgreSQL on port 5433 and MySQL on port 3306)
- Existing target tables `public.student_dw` and `public.student_reject` in PostgreSQL database `etl_target`

## Setup

From the project root:

```bash
python3 -m venv custom_etl/.venv
custom_etl/.venv/bin/python -m pip install --upgrade pip
custom_etl/.venv/bin/python -m pip install -r custom_etl/requirements.txt
cp custom_etl/.env.example custom_etl/.env
```

Edit `custom_etl/.env` with the local database passwords. All connection values can also be supplied as environment variables; environment variables take precedence over `.env`. Defaults are `localhost`, ports `5433`/`3306`, databases `etl_source_pg`/`etl_source`/`etl_target`, and users `hoptest`/`root`/`hoptest`. Passwords default to empty for local development. No credentials are embedded in Python code or committed in the example file.

Input paths and all pipeline policies are defined in [`pipeline.yaml`](pipeline.yaml). Input paths are resolved from the project root (or `PROJECT_HOME` when set), not from the shell's current directory.

## Run

Preview (reads all four sources but does not write to a database):

```bash
custom_etl/.venv/bin/python -m custom_etl --dry-run
```

The preview prints `student_dw` and `student_reject` in terminal tables. It checks the supplied Hop fixture totals (9 clean winners and 3 rejects), displays the observed counts, and exits nonzero if the fixture totals differ. Expected counts are documented in the YAML and can be changed when intentionally using a different dataset.

Load (truncates both target tables and writes the current batch in one PostgreSQL transaction):

```bash
custom_etl/.venv/bin/python -m custom_etl --load
```

`--dry-run` and `--load` are mutually exclusive and one must be specified. `--load` first processes all sources; if the transformation or write fails, PostgreSQL rolls back both truncates and inserts.

## Hop behavior reproduced

- Excel sheet `students`, JSON records, `public.students_pg`, and `etl_source.students_mysql` are the four inputs.
- Uses the fixed 2026 age reference, 8-character `bac_id` padding, two-digit ID year fragments, `20` century prefix for database IDs, and inclusive bac-year range 2000–2026.
- Strictly parses PostgreSQL dates as `dd/MM/yyyy`; JSON and MySQL birthdays are estimated as January 1 of `2026 - age`.
- Rejects MySQL IDs whose length is not 12, invalid PostgreSQL birth dates, and out-of-range bac years, using the `source_name`, `raw_data`, and `reason` formulas from the Hop specification.
- Trims IDs, uppercases family names, lowercases given names/emails, and deduplicates case-sensitively by `student_id` after sorting by ID, real-before-estimated birthday, and source priority (Excel 1, PostgreSQL 2, MySQL 3, JSON 4). Deterministic final tie-breakers resolve ties not specified by Hop.
- The target writer explicitly inserts the ten final student columns (excluding internal `priority`) and the three reject columns.

See `../docs/etl_reverse_engineered.md` for the detailed functional specification.
