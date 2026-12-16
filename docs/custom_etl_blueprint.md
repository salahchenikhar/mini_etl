# Custom Lightweight BI ETL Tool — Architecture Blueprint

## 1. Goals and compatibility boundary

Build a small, declarative batch ETL runner that reproduces the observable intent of `etl.hpl` without Apache Hop. The first pipeline has four inputs (Excel, JSON, PostgreSQL, MySQL), source-specific normalization, row append, bac-year validation, cleanup, deduplication, and PostgreSQL outputs for accepted and rejected rows.

The core should be independent of file/database libraries. Readers and writers implement connector interfaces; a validated pipeline document describes connections, schemas, operators, routing, and policies. Operators exchange typed rows through lazy iterators where possible. Global sort/dedup is explicitly blocking and receives a spill-to-disk implementation for production.

Compatibility decisions to expose rather than hide:

- Preserve the existing 11-column unified contract and existing source-specific formulas by default.
- Keep `reference_year: 2026`, the `20` century prefix, year range `[2000, 2026]`, ID width/length, and source priorities as named parameters.
- Preserve the PostgreSQL date-cast dead-letter, MySQL ID-length reject, and bac-year reject routes. Other unhandled errors fail the run by default, matching the limited explicit error routing in the source definition.
- Retain the Hop behavior of sorting by `student_id`, `birthday_is_estimated`, and `priority`, then keep one row per case-sensitive `student_id`. Add stable tie-breakers after those three keys so ties are reproducible; this is a deliberate strengthening over the original, which does not define a final tie-breaker.
- Hop string-slice boundary semantics need a compatibility test. This design defines Python-like half-open slices (`start` inclusive, `end` exclusive); source IDs should be validated against that rule.

The previous document, [`etl_reverse_engineered.md`](etl_reverse_engineered.md), is the source-specific behavior inventory. The YAML and Python below are a proposed custom-tool design, not an execution trace or proof of byte-for-byte equivalence.

## 2. Proposed declarative DSL

### DSL conventions

- `version` selects a versioned schema and expression language; unknown operators/keys are rejected during validation.
- `${...}` resolves only from an allow-listed environment/parameter namespace. Secrets use `secret_ref`, never literal passwords.
- Branch `steps` run in order; a step's named output port (such as `valid` or `reject`) is routed explicitly.
- Expressions use a small typed function set (`concat`, `right`, `text`, `value`, `length`, `subtract`, `date_parse`, `trim`, `upper`, `lower`). They are parsed into a safe expression tree, not passed to Python `eval` or SQL string interpolation.
- The 11 business fields are the public stream schema. Source identity and source-row identity are engine metadata, not extra business columns.

### Example `student-etl.yaml`

```yaml
version: 1
pipeline:
  id: student-consolidation
  description: Consolidate four student sources into the student warehouse
  on_unhandled_error: fail

parameters:
  project_home: "${PROJECT_HOME}"
  policy:
    reference_year: 2026
    century_prefix: "20"
    valid_bac_year: {min: 2000, max: 2026}
    id:
      padded_width: 8
      mysql_required_length: 12
    source_priority:
      Excel: 1
      PostgreSQL: 2
      MySQL: 3
      JSON: 4
    date_formats:
      excel: yyyy-MM-dd
      json_derived: yyyy-MM-dd
      mysql_derived: yyyy-MM-dd
      postgres: dd/MM/yyyy

connections:
  mysql_source:
    kind: mysql
    host: "${MYSQL_SOURCE_HOST:-localhost}"
    port: "${MYSQL_SOURCE_PORT:-3306}"
    database: "${MYSQL_SOURCE_DATABASE:-etl_source}"
    username: "${MYSQL_SOURCE_USERNAME}"
    password: {secret_ref: "${MYSQL_SOURCE_PASSWORD_SECRET}"}
    options:
      zeroDateTimeBehavior: CONVERT_TO_NULL
      fetch_size: 500
  postgres_source:
    kind: postgresql
    host: "${PG_SOURCE_HOST:-localhost}"
    port: "${PG_SOURCE_PORT:-5433}"
    database: "${PG_SOURCE_DATABASE:-etl_source_pg}"
    username: "${PG_SOURCE_USERNAME}"
    password: {secret_ref: "${PG_SOURCE_PASSWORD_SECRET}"}
  postgres_target:
    kind: postgresql
    host: "${PG_TARGET_HOST:-localhost}"
    port: "${PG_TARGET_PORT:-5433}"
    database: "${PG_TARGET_DATABASE:-etl_target}"
    username: "${PG_TARGET_USERNAME}"
    password: {secret_ref: "${PG_TARGET_PASSWORD_SECRET}"}

schemas:
  student_unified:
    fields:
      - {name: student_id, type: string, nullable: false}
      - {name: bac_year, type: integer, nullable: false}
      - {name: registration_year, type: integer, nullable: false}
      - {name: bac_id, type: string, nullable: true}
      - {name: family_name, type: string, nullable: true}
      - {name: given_name, type: string, nullable: true}
      - {name: birthday, type: date, nullable: true}
      - {name: birthday_is_estimated, type: boolean, nullable: false}
      - {name: email, type: string, nullable: true}
      - {name: source_name, type: string, nullable: false}
      - {name: priority, type: integer, nullable: false}
  student_target:
    # Contract after dropping the internal deduplication priority.
    fields:
      - {name: student_id, type: string, nullable: false}
      - {name: bac_year, type: integer, nullable: false}
      - {name: registration_year, type: integer, nullable: false}
      - {name: bac_id, type: string, nullable: true}
      - {name: family_name, type: string, nullable: true}
      - {name: given_name, type: string, nullable: true}
      - {name: birthday, type: date, nullable: true}
      - {name: birthday_is_estimated, type: boolean, nullable: false}
      - {name: email, type: string, nullable: true}
      - {name: source_name, type: string, nullable: false}
  dead_letter:
    fields:
      - {name: run_id, type: string, nullable: false}
      - {name: source_name, type: string, nullable: false}
      - {name: error_code, type: string, nullable: false}
      - {name: raw_data, type: string, nullable: true}
      - {name: reason, type: string, nullable: false}
      - {name: rejected_at, type: timestamp, nullable: false}

sources:
  excel:
    connector: excel
    path: "${project_home}/tp/students_excel.xlsx"
    sheet: students
    header: true
    columns:
      year_of_bac: integer
      bac_id: integer
      first_register: integer
      family_name: string
      first_name: string
      birthday: {type: date, format: "${policy.date_formats.excel}"}
      email: string
  json:
    connector: json
    path: "${project_home}/tp/students.json"
    records_path: "$[*]"
    columns:
      age: {type: integer, path: "$.age"}
      email: {type: string, path: "$.email"}
      family_name: {type: string, path: "$.name.family"}
      given_name: {type: string, path: "$.name.given"}
      bac_id: {type: string, path: "$.student.bac.id"}
      bac_year: {type: integer, path: "$.student.bac.year"}
      registered: {type: integer, path: "$.student.registered"}
  postgres:
    connector: sql
    connection: postgres_source
    query: |
      SELECT student_id, family_name, given_name, birth_date, email
      FROM "public".students_pg
  mysql:
    connector: sql
    connection: mysql_source
    query: |
      SELECT studentID, last_name, first_name, age, email
      FROM etl_source.students_mysql

branches:
  excel:
    source: excel
    output_schema: student_unified
    steps:
      - cast: {field: bac_id, to: string}
      - pad: {field: bac_id, side: left, char: "0", width: "${policy.id.padded_width}"}
      - derive:
          student_id:
            concat: [
              {right: [{text: ["$year_of_bac", "0000"]}, 2]},
              {right: [{text: ["$first_register", "0000"]}, 2]},
              "$bac_id"
            ]
      - rename:
          year_of_bac: bac_year
          first_register: registration_year
          first_name: given_name
      - constants:
          birthday_is_estimated: false
          source_name: Excel
          priority: "${policy.source_priority.Excel}"
      - select:
          fields: [student_id, bac_year, registration_year, bac_id, family_name,
                   given_name, birthday, birthday_is_estimated, email, source_name, priority]
  json:
    source: json
    output_schema: student_unified
    steps:
      - pad: {field: bac_id, side: left, char: "0", width: "${policy.id.padded_width}"}
      - derive:
          student_id:
            concat: [
              {right: [{text: ["$bac_year", "0000"]}, 2]},
              {right: [{text: ["$registered", "0000"]}, 2]},
              "$bac_id"
            ]
          birthday:
            date_parse:
              value: {concat: [{text: [{subtract: ["${policy.reference_year}", "$age"]}, "0000"]}, "-01-01"]}
              format: "${policy.date_formats.json_derived}"
      - rename: {registered: registration_year}
      - constants:
          birthday_is_estimated: true
          source_name: JSON
          priority: "${policy.source_priority.JSON}"
      - select:
          fields: [student_id, bac_year, registration_year, bac_id, family_name,
                   given_name, birthday, birthday_is_estimated, email, source_name, priority]
  postgres:
    source: postgres
    output_schema: student_unified
    steps:
      - slice:
          field: student_id
          outputs:
            bac_yr_2: {start: 0, end: 2}
            reg_yr_2: {start: 2, end: 4}
            bac_id: {start: 4, end: 12}
      - derive:
          bac_year: {value: {concat: ["${policy.century_prefix}", "$bac_yr_2"]}}
          registration_year: {value: {concat: ["${policy.century_prefix}", "$reg_yr_2"]}}
      - cast:
          field: birth_date
          to: date
          format: "${policy.date_formats.postgres}"
          strict: true
          on_error: {route: rejects.postgres_date}
      - rename: {birth_date: birthday}
      - constants:
          birthday_is_estimated: false
          source_name: PostgreSQL
          priority: "${policy.source_priority.PostgreSQL}"
      - select:
          fields: [student_id, bac_year, registration_year, bac_id, family_name,
                   given_name, birthday, birthday_is_estimated, email, source_name, priority]
  mysql:
    source: mysql
    output_schema: student_unified
    steps:
      - derive: {id_len: {length: "$studentID"}}
      - route:
          condition: {eq: ["$id_len", "${policy.id.mysql_required_length}"]}
          true: mysql.valid_id
          false: rejects.mysql_id_length
      - slice:
          input: mysql.valid_id
          field: studentID
          outputs:
            bac_yr_2: {start: 0, end: 2}
            reg_yr_2: {start: 2, end: 4}
            bac_id: {start: 4, end: 12}
      - derive:
          bac_year: {value: {concat: ["${policy.century_prefix}", "$bac_yr_2"]}}
          registration_year: {value: {concat: ["${policy.century_prefix}", "$reg_yr_2"]}}
          birthday:
            date_parse:
              value: {concat: [{text: [{subtract: ["${policy.reference_year}", "$age"]}, "0000"]}, "-01-01"]}
              format: "${policy.date_formats.mysql_derived}"
      - rename:
          studentID: student_id
          last_name: family_name
          first_name: given_name
      - constants:
          birthday_is_estimated: true
          source_name: MySQL
          priority: "${policy.source_priority.MySQL}"
      - select:
          fields: [student_id, bac_year, registration_year, bac_id, family_name,
                   given_name, birthday, birthday_is_estimated, email, source_name, priority]

flow:
  append:
    inputs: [branches.excel, branches.json, branches.postgres, branches.mysql]
    schema: student_unified
  steps:
    - route:
        id: valid_bac_year
        condition:
          and:
            - {gte: ["$bac_year", "${policy.valid_bac_year.min}"]}
            - {lte: ["$bac_year", "${policy.valid_bac_year.max}"]}
        true: main.clean
        false: rejects.bac_year
    - normalize:
        id: clean
        input: main.clean
        fields:
          student_id: {trim: both}
          bac_id: {trim: both}
          family_name: {trim: both, case: upper}
          given_name: {trim: both, case: lower}
          email: {trim: both, case: lower}
    - sort_deduplicate:
        id: winner_per_student
        input: main.clean
        sort:
          - {field: student_id, order: asc, case_sensitive: false}
          - {field: birthday_is_estimated, order: asc}
          - {field: priority, order: asc}
        unique_by: [student_id]
        unique_case_sensitive: true
        stable_tie_breakers: [source_name, canonical_payload, source_record_id]
        winner: first
    - drop: {input: winner_per_student, fields: [priority]}

rejects:
  mysql_id_length:
    source_name: MySQL
    error_code: INVALID_STUDENT_ID_LENGTH
    raw_data: {concat: ["$studentID", " | ", "$last_name", " ", "$first_name"]}
    reason: {concat: ["Invalid student_id length: ", {text: ["$id_len", "0"]}]}
  postgres_date:
    source_name: PostgreSQL
    error_code: INVALID_BIRTH_DATE
    raw_data: {concat: ["$student_id", " | ", "$family_name", " | ", "$birth_date"]}
    reason: {concat: ["Invalid birth_date: ", "$birth_date"]}
  bac_year:
    source_name: "$source_name"
    error_code: BAC_YEAR_OUT_OF_RANGE
    raw_data:
      concat: ["$student_id", " | ", "$family_name", " ", "$given_name",
              " | bac_year=", {text: ["$bac_year", "0"]}]
    reason: "bac_year out of valid range (2000-2026)"

sinks:
  student_dw:
    connector: sql
    connection: postgres_target
    table: {schema: "${STUDENT_TARGET_SCHEMA:-public}", name: "${STUDENT_TARGET_TABLE:-student_dw}"}
    input: flow.winner_per_student
    schema: student_target
    write:
      mode: append
      batch_size: 1000
      transaction: per_batch
  dead_letter:
    connector: sql
    connection: postgres_target
    table: {schema: "${REJECT_SCHEMA}", name: "${REJECT_TABLE:-student_reject}"}
    input: rejects.*
    schema: dead_letter
    write:
      mode: append
      batch_size: 1000
      transaction: per_batch
```

### DSL validation and Hop-model correspondence

Before execution, compile/validate the document and fail fast on: missing connection or secret references; duplicate node IDs; unreachable nodes; invalid routes; schema mismatch at append; unknown expression functions; incompatible cast masks; missing sink mappings; or a `unique_by` key absent from its schema. `student_unified` is checked at each branch boundary, not inferred from the first input as Hop can permit.

The DSL's source `steps` correspond to Hop transforms such as `SelectValues`, `StringOperations`, `Formula`, `Constant`, `StringCut`, `FilterRows`, and `SelectValues` again for projection. `append` corresponds to the three `Append` transforms. `sort_deduplicate` represents `SortRows` plus `Unique`. `route` with a named reject output corresponds to filter true/false hops; `on_error` on the PostgreSQL date cast corresponds to Hop transform error handling. The custom representation intentionally collapses only implementation details, not the business behavior or route outcomes.

## 3. Execution engine

### Components and data flow

```text
Pipeline YAML/JSON
   -> parser + schema validator
   -> immutable execution plan (DAG)
   -> connector registry
        -> Excel / JSON / SQL readers
   -> source branch operators (typed row streams)
   -> append / route / normalize
   -> blocking external sort + adjacent unique
   -> target writer + dead-letter writer
   -> run metrics, audit log, checkpoints
```

**Execution plan.** Parse the DSL into an immutable DAG. Nodes declare input/output schemas, cardinality behavior, whether they are streaming or blocking, and error policy. Validate topology and schemas before opening connections. Keep operator implementations pure where practical; inject connections, clock, run ID, and secret resolver through an execution context.

**Connector contract.** A connector advertises capabilities and implements `open_reader`, `open_writer`, and `close`. Readers yield `RawRecord(source_record_id, values)` and support bounded fetch sizes. Writers accept typed batches and commit/rollback. Connector packages own driver-specific work (openpyxl for Excel, a JSON parser for JSON, SQLAlchemy or DB-API drivers for relational databases); the engine does not know driver classes or credentials. Query/table identifiers come from validated DSL configuration, while values use bind parameters. Secret values are resolved at runtime and never logged.

**Stream rows.** Rows contain the public fields in their declared order plus private envelope metadata:

```text
Envelope {
  data: StudentUnified,       # exact 11-column contract
  source_name: string,
  source_record_id: string?,  # stable PK for DB; stable row ordinal for files
  run_id: string
}
```

Append concatenates lazy iterators and validates each input against the same schema. This permits connector-level backpressure and bounded fetch buffers. It is not a join. File/SQL source ordering must be explicit where it affects generated source IDs or tie resolution.

**Operator/error model.** A row operator returns either a transformed row, a named route, or a structured `RowError(code, message, source, source_record_id, raw_values)`. The router applies the node's policy: route to a configured dead-letter output, skip only if explicitly configured, or fail the run. Do not silently drop malformed data. Capture raw input safely with size limits and sensitive-field redaction. Pipeline/configuration errors fail before execution; connector failures fail the run and trigger transaction rollback where possible.

**Dead-letter router.** Normalize all configured rejects into the same envelope (`run_id`, `source_name`, `error_code`, `raw_data`, `reason`, `rejected_at`). Preserve source-specific human-readable `raw_data`/`reason` from Hop compatibility rules. Add structured lineage and timestamps as operational metadata. Reject writes should be monitored separately and must not be hidden by `ignore_errors` behavior.

**Streaming and backpressure.** Readers produce bounded chunks; stateless casts, formulas, filters, and normalization consume/emit one row at a time. Append does not materialize inputs. The sort/dedup stage is a global barrier: for small batches it may sort in memory; for larger batches it spills sorted runs to a configured scratch directory and performs a k-way merge, then retains the first record per key. Enforce row/byte/spill limits and report them as run metrics. A spill failure fails the run rather than returning a partial winner set.

**Deterministic sort and dedup.** Apply the compatibility keys first:

```text
student_id (ascending, case-insensitive sort comparison)
birthday_is_estimated (ascending; false preferred)
priority (ascending; lower number preferred)
```

Then use a deterministic tie tuple such as:

```text
(source_name, canonical_payload_bytes, stable_source_record_id)
```

`canonical_payload_bytes` is a canonical serialization of the 11-field row (fixed field order, explicit null representation, ISO dates, UTF-8). It is a final fallback for missing/non-unique source IDs. Exact identical rows are interchangeable. Dedup equality remains **case-sensitive** on `student_id`, matching `Unique rows`; therefore sort and uniqueness comparison intentionally have separate collation settings. If a database cannot supply a stable source key, the connector must either derive a stable payload-based tie key or report that exact replay ordering is not guaranteed. SQL sources should use a deterministic `ORDER BY` where possible.

The source pipeline did not declare this last tie tuple. Consequently, row winners can change for records tied on its three configured sort keys; this custom design resolves that ambiguity deterministically and records the tie-break policy in the run manifest.

**Transactional sink strategy.** Write accepted rows to a run-scoped staging table or batch transaction; write dead letters to a run-scoped reject target. Record counts and a run ID. Promote/commit only after all inputs and blocking operators complete successfully. If target and reject are in different transactional resources, use a documented two-phase/staging or idempotent retry strategy rather than claiming atomicity across them. Support append/upsert/truncate as explicit sink policies; this workflow uses append and does not truncate.

**Observability.** Emit per-node input/output/reject counts, duration, rows/bytes per batch, spill bytes, connector identity (not secrets), and terminal status. Persist the DSL version/hash, parameter values excluding secrets, source snapshots/watermarks, and operator versions with the run record so a batch can be reproduced.

## 4. Minimal Python prototype skeleton

The following is a runnable in-memory core using only the Python standard library. It demonstrates source canonicalization, the three configured reject routes, shared validation/cleanup, deterministic ordering, and first-wins deduplication. Production Excel/JSON/SQL adapters implement the interfaces below and provide typed raw rows; this prototype deliberately does not bundle database drivers or credentials.

```python
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Iterable, Iterator, Mapping, Protocol, Sequence


@dataclass(frozen=True)
class RawRecord:
    source_record_id: str
    values: Mapping[str, Any]


class Reader(Protocol):
    def read(self) -> Iterator[RawRecord]: ...


class Writer(Protocol):
    def write_batch(self, rows: Sequence[Mapping[str, Any]]) -> None: ...
    def commit(self) -> None: ...
    def rollback(self) -> None: ...


@dataclass(frozen=True)
class Student:
    student_id: str
    bac_year: int
    registration_year: int
    bac_id: str
    family_name: str
    given_name: str
    birthday: date
    birthday_is_estimated: bool
    email: str
    source_name: str
    priority: int
    source_record_id: str  # engine metadata; not part of the 11 public fields

    def public_row(self) -> dict[str, Any]:
        return {
            "student_id": self.student_id,
            "bac_year": self.bac_year,
            "registration_year": self.registration_year,
            "bac_id": self.bac_id,
            "family_name": self.family_name,
            "given_name": self.given_name,
            "birthday": self.birthday,
            "birthday_is_estimated": self.birthday_is_estimated,
            "email": self.email,
            "source_name": self.source_name,
            "priority": self.priority,
        }


@dataclass(frozen=True)
class Reject:
    source_name: str
    error_code: str
    raw_data: str
    reason: str


@dataclass(frozen=True)
class Rules:
    reference_year: int = 2026
    century_prefix: str = "20"
    min_bac_year: int = 2000
    max_bac_year: int = 2026
    id_width: int = 8
    mysql_id_length: int = 12
    priority: Mapping[str, int] | None = None

    def priorities(self) -> Mapping[str, int]:
        return self.priority or {"Excel": 1, "PostgreSQL": 2, "MySQL": 3, "JSON": 4}


class PipelineError(ValueError):
    """An unhandled row/configuration error; the default run policy is fail."""


def as_int(value: Any) -> int:
    # Strict enough to reject non-integral numeric values rather than truncate them.
    result = int(value)
    if str(value).strip() not in {str(result), f"{result}.0"}:
        raise PipelineError(f"not an integer: {value!r}")
    return result


def pad_id(value: Any, width: int) -> str:
    return str(value).rjust(width, "0")


def last_two(value: Any) -> str:
    return f"{as_int(value):04d}"[-2:]


def parse_date(value: Any, fmt: str) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    # Python format tokens are used in this prototype, not Hop's mask strings.
    return datetime.strptime(str(value), fmt).date()


def estimate_birthday(age: Any, year: int) -> date:
    birth_year = year - as_int(age)
    return date(birth_year, 1, 1)


def canonicalize(source: str, record: RawRecord, rules: Rules) -> Student | Reject:
    v = record.values
    p = rules.priorities()
    row_id = record.source_record_id

    if source == "Excel":
        bac_id = pad_id(as_int(v["bac_id"]), rules.id_width)
        y = as_int(v["year_of_bac"])
        reg = as_int(v["first_register"])
        return Student(
            student_id=last_two(y) + last_two(reg) + bac_id,
            bac_year=y, registration_year=reg, bac_id=bac_id,
            family_name=str(v["family_name"]), given_name=str(v["first_name"]),
            birthday=parse_date(v["birthday"], "%Y-%m-%d"),
            birthday_is_estimated=False, email=str(v.get("email") or ""),
            source_name=source, priority=p[source], source_record_id=row_id,
        )

    if source == "JSON":
        # `values` contains fields already extracted from one JSON record.
        bac_id = pad_id(v["bac_id"], rules.id_width)
        y, reg = as_int(v["bac_year"]), as_int(v["registered"])
        return Student(
            student_id=last_two(y) + last_two(reg) + bac_id,
            bac_year=y, registration_year=reg, bac_id=bac_id,
            family_name=str(v["family_name"]), given_name=str(v["given_name"]),
            birthday=estimate_birthday(v["age"], rules.reference_year),
            birthday_is_estimated=True, email=str(v.get("email") or ""),
            source_name=source, priority=p[source], source_record_id=row_id,
        )

    if source == "PostgreSQL":
        sid = str(v["student_id"])
        try:
            birthday = parse_date(v["birth_date"], "%d/%m/%Y")
        except (ValueError, TypeError) as exc:
            return Reject(source, "INVALID_BIRTH_DATE",
                          f"{sid} | {v.get('family_name', '')} | {v.get('birth_date', '')}",
                          f"Invalid birth_date: {v.get('birth_date', '')}")
        bac_year = as_int(rules.century_prefix + sid[0:2])
        reg_year = as_int(rules.century_prefix + sid[2:4])
        return Student(
            student_id=sid, bac_year=bac_year, registration_year=reg_year,
            bac_id=sid[4:12], family_name=str(v["family_name"]),
            given_name=str(v["given_name"]), birthday=birthday,
            birthday_is_estimated=False, email=str(v.get("email") or ""),
            source_name=source, priority=p[source], source_record_id=row_id,
        )

    if source == "MySQL":
        sid = str(v["studentID"])
        if len(sid) != rules.mysql_id_length:
            return Reject(source, "INVALID_STUDENT_ID_LENGTH",
                          f"{sid} | {v.get('last_name', '')} {v.get('first_name', '')}",
                          f"Invalid student_id length: {len(sid)}")
        bac_year = as_int(rules.century_prefix + sid[0:2])
        reg_year = as_int(rules.century_prefix + sid[2:4])
        return Student(
            student_id=sid, bac_year=bac_year, registration_year=reg_year,
            bac_id=sid[4:12], family_name=str(v["last_name"]),
            given_name=str(v["first_name"]), birthday=estimate_birthday(v["age"], rules.reference_year),
            birthday_is_estimated=True, email=str(v.get("email") or ""),
            source_name=source, priority=p[source], source_record_id=row_id,
        )

    raise PipelineError(f"unknown source: {source}")


def normalize(row: Student) -> Student:
    return Student(
        **{**row.__dict__,
           "student_id": row.student_id.strip(),
           "bac_id": row.bac_id.strip(),
           "family_name": row.family_name.strip().upper(),
           "given_name": row.given_name.strip().lower(),
           "email": row.email.strip().lower()}
    )


def canonical_payload(row: Student) -> tuple[str, ...]:
    # Fixed field order, explicit date representation; final stable tie-break.
    values = row.public_row()
    return tuple("<NULL>" if values[k] is None else str(values[k]) for k in (
        "student_id", "bac_year", "registration_year", "bac_id", "family_name",
        "given_name", "birthday", "birthday_is_estimated", "email", "source_name", "priority"
    ))


def deduplicate(rows: Iterable[Student]) -> list[Student]:
    ordered = sorted(rows, key=lambda r: (
        r.student_id.casefold(),       # Hop sort case_sensitive=N
        r.birthday_is_estimated,       # false first
        r.priority,
        r.source_name,
        canonical_payload(r),
        r.source_record_id,
    ))
    seen: set[str] = set()             # Hop Unique case_insensitive=N
    winners: list[Student] = []
    for row in ordered:
        if row.student_id not in seen:
            seen.add(row.student_id)
            winners.append(row)
    return winners


def execute(inputs: Mapping[str, Iterable[RawRecord]], rules: Rules | None = None
            ) -> tuple[list[Student], list[Reject]]:
    rules = rules or Rules()
    accepted: list[Student] = []
    rejects: list[Reject] = []
    for source in ("Excel", "JSON", "PostgreSQL", "MySQL"):
        for record in inputs.get(source, ()):
            result = canonicalize(source, record, rules)
            if isinstance(result, Reject):
                rejects.append(result)
                continue
            if not (rules.min_bac_year <= result.bac_year <= rules.max_bac_year):
                rejects.append(Reject(
                    result.source_name, "BAC_YEAR_OUT_OF_RANGE",
                    f"{result.student_id} | {result.family_name} {result.given_name} "
                    f"| bac_year={result.bac_year}",
                    f"bac_year out of valid range ({rules.min_bac_year}-{rules.max_bac_year})",
                ))
                continue
            accepted.append(normalize(result))
    return deduplicate(accepted), rejects


if __name__ == "__main__":
    # Tiny smoke example; production callers provide connector-backed iterables.
    input_rows = {
        "Excel": [RawRecord("excel-row-1", {
            "year_of_bac": 2024, "first_register": 2022, "bac_id": 123,
            "family_name": " Doe ", "first_name": " ALICE ",
            "birthday": "2005-04-03", "email": "A@EXAMPLE.TEST",
        })],
        "JSON": [], "PostgreSQL": [], "MySQL": [],
    }
    winners, rejects = execute(input_rows)
    assert len(winners) == 1 and not rejects
    assert winners[0].student_id == "242200000123"
    print(winners[0].public_row())
```

#### Prototype integration seams and caveats

- Implement `Reader` adapters that turn each connector's native values into the source-field mappings expected by `canonicalize`. JSONPath extraction and Excel workbook reading live in adapters, not in business operators.
- Implement a SQL reader with parameterized values and server-side fetch size; no database URL/password should be serialized to logs or source control. For deterministic source metadata, supply a stable primary key as `source_record_id`; the payload fallback only resolves rows with identical business sort keys deterministically.
- Add `Writer` implementations for accepted and dead-letter tables. Write accepted public rows after removing `priority`; map rejects to the configured dead-letter schema. Use transactions, bounded batches, idempotent run IDs, and a rollback path.
- The code's `parse_date` uses Python `strptime` format strings, unlike Hop's masks. The SQL/file adapters should convert DSL masks explicitly. Test exact date strictness and `StringCut` end-boundary behavior against the Hop 2.20 transform before claiming compatibility.
- `as_int` is illustrative. A production schema caster must define nulls, whitespace, decimal strings, overflow, Unicode, and numeric coercion behavior explicitly.
- The prototype materializes rows for `sorted()`. Replace it with external merge sort once the batch exceeds a configured memory threshold.

## 5. Apache Hop vs custom tool

| Concern | Apache Hop pipeline (`etl.hpl`) | Proposed custom lightweight ETL |
|---|---|---|
| Pipeline representation | XML graph with plugin-specific transform metadata, named hops, and separate transform-error declarations | Versioned YAML/JSON DSL compiled to a validated internal DAG |
| Authoring | Mature visual canvas and broad transform palette | Config/code-first; optional thin graph viewer can render the compiled DAG |
| Connectors | Hop plugins and metadata connections | Small connector registry with explicit capability contracts and environment-bound secrets |
| Row schema | Often inferred/changed by transforms; this pipeline aligns branches with SelectValues | Declared schemas at source, operator, append, and sink boundaries; fail-fast compatibility checks |
| Branch/unify | Filter true/false hops and Append transforms | Named output ports/routes and typed append node |
| Formulas | Hop Formula language and transform-specific conversion behavior | Small allow-listed expression AST with declared types and deterministic casts |
| Error routing | Per-transform error handling plus ordinary hops; explicit configuration is not universal | One structured row-error type and policy router; configured rejects are explicit, unhandled errors fail by default |
| Sort/dedup | SortRows then Unique; tie behavior depends on configured fields and provider semantics | External stable sort + unique; compatibility keys plus declared stable tie-break tuple |
| Memory behavior | Plugin/runtime-managed; SortRows can spill using its configured temp directory | Streaming for stateless stages; bounded external sort/spill with explicit quotas and metrics |
| Writes | TableOutput with batch/commit and driver/plugin behavior | Connector writer abstraction, explicit transaction, staging, idempotency, and retry policy |
| Extensibility | Add/use Hop plugins; behavior may depend on Hop version | Add a typed operator/connector interface; DSL versioning and compatibility tests required |
| Operational UI | Existing run/debugging, visual lineage, metadata integration | Must build logging, run history, metrics, lineage, secret management, and optional UI |
| Portability | Requires Hop runtime, project metadata, compatible plugins/drivers | Python runtime plus chosen connector libraries; smaller runtime but project owns compatibility and support |
| Best fit | Broad integrations, GUI-led ETL authoring, mature general-purpose workflows | A controlled set of repeatable pipelines where strict schemas, deterministic semantics, and narrow operational needs outweigh plugin breadth |

## 6. Delivery plan and conformance tests

1. **Freeze the DSL contract:** versioned JSON Schema, expression grammar, type system, and secret interpolation rules. Validate and produce a human-readable compiled graph before execution.
2. **Implement pure operators:** casts, padding, slicing, formulas, constants, rename/select, filters, append, normalization, dead-letter routing, external sort, and unique.
3. **Implement fixture readers/writers:** deterministic in-memory and file adapters; then SQL connectors with cursor-based reads and transactional batch writes.
4. **Build golden fixtures from Hop:** include duplicate IDs with each estimated flag/priority, ID lengths 11/12/13, years at 1999/2000/2026/2027, invalid and boundary dates, null/empty fields, IDs with non-digits, mixed-case names/email, and exact tie rows.
5. **Differential tests:** run the same fixtures through Apache Hop 2.20 and the custom engine; compare accepted/reject rows and order-independent output, then separately verify deterministic tie behavior and intentional differences.
6. **Production readiness:** add resumable run manifests, secret redaction, audit retention, dead-letter replay, back-pressure metrics, spill quotas, cancellation, and safe retry semantics before broad deployment.

A successful port is defined by those tests and a versioned compatibility contract—not by visual similarity between the YAML and Hop canvas.
