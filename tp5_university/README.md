# TP 5 — Data Warehouse d’évaluation des étudiants

This folder contains repeatable source/warehouse initialization SQL, the requested CSV/Excel/JSON fixtures, and KPI validation SQL. The declarative jobs are `pipelines/tp5_dimensions.yaml` followed by `pipelines/tp5_facts.yaml`.

## Initialize

Install the project dependencies from the repository root and set credentials with environment variables (or a root `.env` file):

```bash
python -m pip install -r mini_etl/requirements.txt
export TP5_MYSQL_HOST=localhost TP5_MYSQL_PORT=3306
export TP5_MYSQL_DB=src_informatique TP5_MYSQL_USER=root TP5_MYSQL_PASSWORD='…'
export TP5_DW_HOST=localhost TP5_DW_PORT=5432 TP5_DW_DB=dw_universite
export TP5_DW_USER=postgres TP5_DW_PASSWORD='…'
python tp5_university/generate_fixtures.py  # optional; rebuilds economie.xlsx
mysql -u "$TP5_MYSQL_USER" -p < tp5_university/init_mysql.sql
PGPASSWORD="$TP5_DW_PASSWORD" createdb -h "$TP5_DW_HOST" -p "$TP5_DW_PORT" -U "$TP5_DW_USER" "$TP5_DW_DB"
PGPASSWORD="$TP5_DW_PASSWORD" psql -h "$TP5_DW_HOST" -p "$TP5_DW_PORT" -U "$TP5_DW_USER" -d "$TP5_DW_DB" -f tp5_university/init_dw.sql
```

MongoDB is optional. If `pymongo` is installed and the configured Mongo server is reachable, MongoDB sources are queried; otherwise the same source definitions transparently read the matching JSON fixture. Set `MONGODB_URI` to select a MongoDB server.

## Execute and verify idempotence

Load dimensions before facts. Run each load twice: natural-key upserts on dimensions and `ON CONFLICT` upserts on facts should keep all business-key row counts unchanged on the second run.

```bash
python -m mini_etl.cli run pipelines/tp5_dimensions.yaml --load
python -m mini_etl.cli run pipelines/tp5_dimensions.yaml --load
python -m mini_etl.cli run pipelines/tp5_facts.yaml --load
python -m mini_etl.cli run pipelines/tp5_facts.yaml --load
psql -h localhost -p 5432 -U postgres -d dw_universite -f tp5_university/validate_kpis.sql
```

Both `tp5_dimensions.yaml` and `tp5_facts.yaml` are in the standard `pipelines/` directory, which the Mini ETL GUI scans for its **Active pipeline** dropdown:

```bash
streamlit run mini_etl/gui.py
```

Expected fact checks after both pipelines have completed:

| KPI | INF | MAT | ECO | GC |
|---|---:|---:|---:|---:|
| Results | 4 | 4 | 4 | 4 |
| Success rate | 75% | 75% | 50% | 75% |
| Absence rate | 15% | 25% | 10% | 30% |
| Credit-weighted average | 12.05 | 12.71 | 10.95 | 12.44 |

There are 16 accepted results, one intentionally rejected GC grade (`21`), and 8 absence events. Grade facts are uniquely identified by student, module, exam date, term, and session; absence facts by student, module, date, and session. ETL step metrics are appended to `staging.log_etl` by the facts pipeline. Rejects are appended to `dw.student_reject` with their source, raw row, and reason.
