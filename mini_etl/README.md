# mini_etl

`mini_etl` is a reusable, YAML-driven batch ETL runner with a CLI and Streamlit editor. It supports Excel, JSON/JSONPath, CSV, optional MongoDB (with JSON fallback), PostgreSQL, and MySQL sources and targets. SQL targets support `mode: upsert` with `conflict_keys`. Credentials and file paths can use `${ENV_VAR}`, `${ENV_VAR:-default}`, or `${ENV_VAR-default}` interpolation; keep secrets in the environment or an untracked `.env` file.

## Install and run

From the project root:

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r mini_etl/requirements.txt
.venv/bin/python -m mini_etl.cli run pipelines/students.yaml --dry-run
.venv/bin/python -m mini_etl.cli run pipelines/students.yaml --load
.venv/bin/streamlit run mini_etl/gui.py
```

Dry runs never write to targets. Loads write the stream selected by each target's `input` setting. SQL source and target connections are declared in `connections` and reference environment-substituted connection properties.

## Pipeline shape

A version 1 document has `sources`, optional `connections`, ordered `steps`, and optional `targets`. Each source has a `connector`; file sources use `path`, and SQL sources use `connection` plus a query (or table). JSON uses `records_path` for record selection and `columns` mappings such as `email: {path: "$.contact.email", type: string}`. Operators may run under a source's `steps` list or in the shared pipeline `steps` list.

```yaml
version: 1
sources:
  contacts:
    connector: csv
    path: data/contacts.csv
    steps:
      - clean_string:
          fields:
            email: {trim: true, case: lower}
      - formula:
          columns:
            email_length: "length(email)"
steps:
  - id: unique_contacts
    op: deduplicate
    keys: [email]
    sort: [{field: updated_at, order: desc}]
targets:
  result:
    connector: csv
    path: output/contacts.csv
    input: unique_contacts
```

The formula evaluator is intentionally safe: it parses expressions into an allow-listed AST and never calls Python `eval`. Supported operators include arithmetic, comparisons, boolean expressions, field references (`$field` or bare column names), and `concat`, `text`, `value`, `length`, `right`, `left`, `upper`, `lower`, `trim`, `coalesce`, `str`, `int`, and `float`.

## Operators

- `select_rename`: `select`, `drop`, `rename`, and `reorder` fields.
- `pad`: `field` or `fields` mapping, with `side`, `char`, and `width`.
- `slice`: half-open Python substring ranges (`start` inclusive, `end` exclusive); supports named `outputs`.
- `formula`: computed `columns` expressions.
- `cast_date`: strict date parsing using Python `%` formats or common masks such as `yyyy-MM-dd`; row errors go to the reject stream unless `on_error: fail`.
- `add_constants`: inject a `values` mapping.
- `filter`: rows matching `condition` continue; failures become `{source_name, raw_data, reason}` rejects. Optional reject mappings can calculate all three values.
- `clean_string`: trim and optionally uppercase/lowercase selected fields.
- `replace_text`: apply literal/regex substitutions and optional decimal-comma normalization.
- `explode`: flatten nested arrays along paths such as `staff[].modules[]`.
- `lookup`: resolve one or more natural (including composite) keys against a named stream or SQL dimension table; missing required matches are rejected.
- `union`: append named streams listed in `inputs`.
- `deduplicate`: sort by one or more keys, then keep the first row for `keys`/`unique_by`.

SQL targets accept `mode: upsert` and `conflict_keys: [natural_key]`; PostgreSQL uses `ON CONFLICT (...) DO UPDATE`, while MySQL uses its native duplicate-key clause. A target with `input: metrics` writes generic per-step run metrics, enriched with run and pipeline identifiers.

Every source and transform contributes `read`, `written`, and `rejected` counts to run metrics. Reject rows from any source or filter are accumulated and can be sent to a target with `input: rejects`.

## Student workflow

`pipelines/students.yaml` reproduces the four-source workflow in `docs/etl_reverse_engineered.md`. It expects local PostgreSQL on port 5433 and MySQL on port 3306, plus the bundled Excel/JSON fixtures. The configured dry-run assertion is 9 clean winners and 3 rejected rows. Set connection values through the corresponding `PG_*` and `MYSQL_*` environment variables; the included root `.env` is loaded automatically for local development.
