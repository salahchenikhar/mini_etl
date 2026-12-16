# ETL Pipeline Architecture — `etl.hpl`

## Scope and evidence

This specification describes the Hop pipeline serialized in `etl.hpl` (created and modified with Apache Hop 2.20.0). It is a static reconstruction of the pipeline definition, cross-checked against the supplied Hop canvas screenshot; the pipeline was not executed. The connected REA tool catalog has no Hop/HPL-specific parser, so the exact transform and hop declarations below are taken from the XML itself. Line references refer to `etl.hpl` unless another file is named.

The pipeline ingests Excel, JSON, PostgreSQL, and MySQL student records; shapes each source into a shared row contract; appends the streams; filters invalid bac years; normalizes strings; selects one row per `student_id`; and writes the winners to PostgreSQL. Explicit reject handling exists for MySQL ID length, PostgreSQL date-cast errors, and out-of-range bac years.

## 1. DAG and routing

### Main flow

```text
Microsoft Excel input
  -> Cast Bac_id
  -> Pad bac_id exel
  -> Formula exel
  -> constants exel
  -> Rename & Reorder exel
  -> exel + json ─────────────────┐
                                  ├-> Append streams ───────────┐
JSON input                        │                             │
  -> Pad bac_id                   │                             │
  -> Formula json                 │                             │
  -> Cast date                    │                             │
  -> constants json               │                             │
  -> Rename & Reorder json ───────┘                             │
                                                                ├-> Append streams 2
Postgre source                                                     │
  -> Strings cut pg                                               │
  -> Formula pg                                                   │
  -> Cast date pg                                                 │
  -> Add constants pg                                             │
  -> Rename & Reorder pg
  -> Append streams (tail) ──────────────────────────────────────┘

MySQL source
  -> Formula length
  -> Filter ID length
       true  -> Strings cut mysql
                -> Formula mysql
                -> Cast date mysql
                -> Add constants mysql
                -> Rename & Reorder mySQL
                -> Append streams 2 (head)
       false -> Format reject mysql
                -> Keep reject cols mysql
                -> student_reject

Append streams 2
  -> Filter bac_year
       true  -> Clean case
                -> Sort rows
                -> Unique rows
                -> Drop priority
                -> Postgre target
       false -> Format reject year
                -> Keep reject cols bac_year
                -> student_reject
```

`exel + json` appends Excel as its `head_name` and JSON as its `tail_name`; `Append streams` appends that result with PostgreSQL; `Append streams 2` appends MySQL with the prior combined stream (lines 1577–1711). These are row appends, not key-based joins.

### PostgreSQL date-cast error route

```text
Cast date pg --[transform error handling]--> Format reject pg
                                             -> Keep reject cols pg
                                             -> student_reject
```

The normal successful PostgreSQL path continues from `Cast date pg` to `Add constants pg`. The pipeline explicitly enables error handling from `Cast date pg` to `Format reject pg`, naming the generated error fields `error_row`, `error_description`, and `error_code`; error-count thresholds are unset (lines 2175–2203 and 2298–2310). Treat this as the cast's error route, not as an additional successful append input.

### Hops declared in `<order>`

All listed hops are enabled (`Y`). The routes marked below as reject/error are identified by each filter's `send_true_to` / `send_false_to` settings and by `<transform_error_handling>`; ordinary hop XML entries alone do not describe the branch condition.

| From | To | Route |
|---|---|---|
| Microsoft Excel input | Cast Bac_id | main |
| Cast Bac_id | Pad bac_id exel | main |
| Pad bac_id exel | Formula exel | main |
| Formula exel | constants exel | main |
| constants exel | Rename & Reorder exel | main |
| JSON input | Pad bac_id | main |
| Pad bac_id | Formula json | main |
| Formula json | Cast date | main |
| Cast date | constants json | main |
| constants json | Rename & Reorder json | main |
| Postgre source | Strings cut pg | main |
| Strings cut pg | Formula pg | main |
| Formula pg | Cast date pg | main |
| Cast date pg | Add constants pg | main success |
| Cast date pg | Format reject pg | cast error route |
| Add constants pg | Rename & Reorder pg | main |
| MySQL source | Formula length | main |
| Formula length | Filter ID length | main |
| Filter ID length | Strings cut mysql | true: valid ID length |
| Filter ID length | Format reject mysql | false: reject |
| Strings cut mysql | Formula mysql | main |
| Formula mysql | Cast date mysql | main |
| Cast date mysql | Add constants mysql | main |
| Add constants mysql | Rename & Reorder mySQL | main |
| Format reject mysql | Keep reject cols mysql | reject |
| Format reject pg | Keep reject cols pg | reject/error |
| Rename & Reorder exel | exel + json | append input |
| Rename & Reorder json | exel + json | append input |
| Rename & Reorder pg | Append streams | append input |
| exel + json | Append streams | append input |
| Rename & Reorder mySQL | Append streams 2 | append input |
| Append streams | Append streams 2 | append input |
| Append streams 2 | Filter bac_year | main |
| Filter bac_year | Clean case | true: year in range |
| Filter bac_year | Format reject year | false: reject |
| Clean case | Sort rows | main |
| Sort rows | Unique rows | main |
| Unique rows | Drop priority | main |
| Drop priority | Postgre target | main output |
| Format reject year | Keep reject cols bac_year | reject |
| Keep reject cols mysql | student_reject | reject output |
| Keep reject cols pg | student_reject | reject output |
| Keep reject cols bac_year | student_reject | reject output |

The MySQL length filter is `id_len = 12` (lines 971–1005). The bac-year filter is inclusive: `bac_year >= 2000 AND bac_year <= 2026` (lines 1712–1779). There is no explicit reject route for Excel/JSON parse or cast failures, nor for MySQL/other transform errors beyond the listed routing.

## 2. Unified 11-column intermediate schema

The three source-specific `Rename & Reorder` transforms project fields in the same order with `select_unspecified=N`, immediately before their Append inputs (Excel lines 623–706; JSON 861–944; PostgreSQL 1595–1677; MySQL 1174–1257). The pipeline does not declare one global typed schema object; this table is the common contract reconstructed from source metadata and branch transformations.

| # | Canonical field | Unified type / meaning | Excel | JSON | PostgreSQL | MySQL |
|---:|---|---|---|---|---|---|
| 1 | `student_id` | String; student key | Derived from years + padded `bac_id` | Derived from years + padded `bac_id` | Source `student_id` retained | Source `studentID` renamed and retained |
| 2 | `bac_year` | Integer-valued year | `year_of_bac` renamed | `bac_year` retained | Parsed from ID prefix | Parsed from ID prefix |
| 3 | `registration_year` | Integer-valued year | `first_register` renamed | `registered` renamed | Parsed from ID prefix | Parsed from ID prefix |
| 4 | `bac_id` | String; expected 8-character suffix | Cast to String, then left-padded | Left-padded | Cut from ID positions 4–11 | Cut from ID positions 4–11 |
| 5 | `family_name` | String | Retained | Retained | Retained | `last_name` renamed |
| 6 | `given_name` | String | `first_name` renamed | Retained | `given_name` retained | `first_name` renamed |
| 7 | `birthday` | Date | Source Date | Derived Date | `birth_date` parsed as Date | Derived Date |
| 8 | `birthday_is_estimated` | Boolean | `false` | `true` | `false` | `true` |
| 9 | `email` | String | Retained | Retained | Retained | Retained |
| 10 | `source_name` | String | `Excel` | `JSON` | `PostgreSQL` | `MySQL` |
| 11 | `priority` | Integer | `1` | `4` | `2` | `3` |

**Type notes:** `bac_year` and `registration_year` are declared as Integer for Excel/JSON input, and are produced by `VALUE(...)` formulas for the database sources (`value_type=5`). Treat them as integer-valued numeric fields in a replacement tool. The branch date casts are strict (`date_format_lenient=N`): PostgreSQL uses `dd/MM/yyyy`; JSON and MySQL parse `yyyy-MM-dd`; Excel declares `birthday` as Date at input. String fields generally have no explicit output length constraint. The final target output drops `priority`, leaving the other ten fields (lines 1935–1955).

## 3. Field transformations and selection semantics

### Excel branch

1. Input `${PROJECT_HOME}/tp/students_excel.xlsx`, sheet `students`, header row enabled; fields read are `year_of_bac` Integer, `bac_id` Integer, `first_register` Integer, `family_name` String, `first_name` String, `birthday` Date (`yyyy-MM-dd` mask), and `email` String (lines 18–167).
2. `Cast Bac_id`: metadata conversion of `bac_id` to String (lines 478–513).
3. `Pad bac_id exel`: left-pad `bac_id` to length 8 with `0`; no truncation is specified for values already longer than 8 (lines 514–543).
4. `Formula exel`:
   ```text
   student_id = RIGHT(TEXT(year_of_bac, "0000"), 2)
              & RIGHT(TEXT(first_register, "0000"), 2)
              & bac_id
   ```
   (lines 544–569).
5. Constants: `birthday_is_estimated=false`, `source_name="Excel"`, `priority=1` (lines 570–622).
6. Rename/reorder: `year_of_bac -> bac_year`, `first_register -> registration_year`, `first_name -> given_name`; project the 11 canonical columns (lines 623–706).

### JSON branch

1. Input `${PROJECT_HOME}/tp/students.json`; JSONPath mappings are `$.*.age`, `$.*.email`, `$.*.name.family`, `$.*.name.given`, `$.*.student.bac.id`, `$.*.student.bac.year`, and `$.*.student.registered`. `age`, `bac_year`, and `registered` are Integer fields (lines 168–300).
2. `Pad bac_id`: left-pad to length 8 with `0` (lines 707–736).
3. `Formula json`:
   ```text
   student_id = RIGHT(TEXT(bac_year, "0000"), 2)
              & RIGHT(TEXT(registered, "0000"), 2)
              & bac_id
   birthday_str = TEXT(2026 - age, "0000") & "-01-01"
   ```
   (lines 737–771).
4. `Cast date`: parse `birthday_str` as Date using `yyyy-MM-dd`, strict/non-lenient (lines 772–807).
5. Constants: `birthday_is_estimated=true`, `source_name="JSON"`, `priority=4` (lines 808–860).
6. Rename/reorder `registered -> registration_year`, `birthday_str -> birthday`; project the shared schema (lines 861–944).

### PostgreSQL branch

1. `Postgre source` executes:
   ```sql
   SELECT student_id, family_name, given_name, birth_date, email
   FROM "public".students_pg
   ```
   The declared source fields are Strings (ID length 20; names length 100; date length 20; email length 150) (lines 301–369).
2. `Strings cut pg` slices `student_id` into `bac_yr_2 = [0:2]`, `reg_yr_2 = [2:4]`, `bac_id = [4:12]` (lines 1258–1292). The configuration uses `cut_from` inclusive and `cut_to` boundary values as serialized; the practical end-exclusive interpretation should be verified against the Hop transform version when reimplementing.
3. `Formula pg`:
   ```text
   bac_year = VALUE("20" & bac_yr_2)
   registration_year = VALUE("20" & reg_yr_2)
   ```
   (lines 1293–1327).
4. `Cast date pg`: convert `birth_date` to Date using strict `dd/MM/yyyy` (lines 1328–1363).
5. Constants: `birthday_is_estimated=false`, `source_name="PostgreSQL"`, `priority=2` (lines 1364–1416).
6. Rename/reorder `birth_date -> birthday`; retain the supplied `student_id` (lines 1595–1677).

### MySQL branch

1. `MySQL source` executes:
   ```sql
   SELECT studentID, last_name, first_name, age, email
   FROM etl_source.students_mysql
   ```
   `studentID`, names, and email are Strings; `age` is Integer (lines 370–438).
2. `Formula length`: `id_len = LEN(studentID)` (lines 945–970). `Filter ID length` accepts only `id_len = 12`; non-12-length rows go to the reject path (lines 971–1005). No numeric-character or internal-format check is configured.
3. `Strings cut mysql` slices `studentID` into `bac_yr_2 = [0:2]`, `reg_yr_2 = [2:4]`, `bac_id = [4:12]` (lines 1006–1040). As above, verify Hop's end-boundary semantics when porting.
4. `Formula mysql`:
   ```text
   bac_year = VALUE("20" & bac_yr_2)       # formula field named "Formula mysql"
   registration_year = VALUE("20" & reg_yr_2)
   birthday_str = TEXT(2026 - age, "0000") & "-01-01"
   ```
   The first formula's output field is named `Formula mysql`, then renamed to `bac_year` (lines 1041–1084, 1174–1257).
5. `Cast date mysql`: convert `birthday_str` to Date with strict `yyyy-MM-dd` (lines 1085–1120).
6. Constants: `birthday_is_estimated=true`, `priority=3`, `source_name="MySQL"` (lines 1121–1173).
7. Rename/reorder `studentID -> student_id`, `Formula mysql -> bac_year`, `last_name -> family_name`, `first_name -> given_name`, and `birthday_str -> birthday` (lines 1174–1257).

### Shared validation, cleanup, deduplication, and output

- **Bac year validation:** pass only `2000 <= bac_year <= 2026`; otherwise send to `Format reject year` (lines 1712–1779). Null handling is not separately declared.
- **Cleanup (`Clean case`):** trim both ends of `student_id` and `bac_id`; trim and uppercase `family_name`; trim and lowercase `given_name` and `email`. No other field is modified (lines 1780–1861).
- **Sort (`Sort rows`):** ascending keys, in order:
  1. `student_id`
  2. `birthday_is_estimated`
  3. `priority`

  Case-sensitive sort is disabled for all three keys. Sort settings include directory `${java.io.tmpdir}`, prefix `out`, and sort size `1000000` (lines 1862–1909).
- **Unique (`Unique rows`):** uniqueness key is `student_id` only; case-insensitive comparison is disabled; duplicate rejection output is disabled (lines 1910–1934). Because sorting immediately precedes this step, the retained row is the first row in sorted order: for a given ID, a non-estimated birthday sorts before an estimated one, then lower priority wins (`Excel 1`, `PostgreSQL 2`, `MySQL 3`, `JSON 4`). This assumes Hop's ascending Boolean ordering puts `false` before `true`; equal key/estimated/priority ties have no further configured tie-breaker, so the winner among such ties is not deterministic from this definition alone.
- **Output shaping:** `Drop priority` removes the deduplication-only field (lines 1935–1955). `Postgre target` writes to `public.student_dw`, batch enabled, commit size 1000, truncate disabled, auto-structure changes disabled, and no explicit column mapping; it therefore relies on target columns matching the incoming field names/types. Monthly partitioning is enabled in the transform metadata, but `partitioning_field` is blank (lines 439–477).

## 4. Reject records

All three reject branches write `source_name`, `raw_data`, and `reason` to `student_reject` through one `TableOutput` using the `Postgre target` connection (lines 1417–1576, 1991–2078). Its schema is blank in the transform, so the target database's default schema applies; the exact schema is not fixed in this pipeline node.

| Reject condition | `source_name` | `raw_data` formula | `reason` formula |
|---|---|---|---|
| MySQL `id_len != 12` | `MySQL` | `studentID & " | " & last_name & " " & first_name` | `"Invalid student_id length: " & TEXT(id_len, "0")` |
| PostgreSQL date cast error | `PostgreSQL` | `student_id & " | " & family_name & " | " & birth_date` | `"Invalid birth_date: " & birth_date` |
| `bac_year` outside 2000–2026 | Kept from unified row | `student_id & " | " & family_name & " " & given_name & " | bac_year=" & TEXT(bac_year, "0")` | `"bac_year out of valid range (2000-2026)"` |

The PostgreSQL cast's error-handling metadata additionally names `error_row`, `error_description`, and `error_code`; the reject formulas do not include those fields, and the final reject projection keeps only the three columns shown above. The reject output has batch enabled, commit size 1000, and truncation disabled (lines 2027–2078).

## 5. Parameterization and coupling risks

### Credentials and connection endpoints

The pipeline references named Hop connections rather than embedding usernames/passwords in its transform XML. Their companion metadata files nevertheless contain environment-specific endpoints and encrypted password values:

| Connection | Configured endpoint | Username | Database |
|---|---|---|---|
| `MySQL source` | `localhost:3306` | `root` | `etl_source` |
| `Postgre source` | `localhost:5433` | `hoptest` | `etl_source_pg` |
| `Postgre target` | `localhost:5433` | `hoptest` | `etl_target` |

The metadata stores password fields in Hop's `Encrypted ...` representation; no plaintext password was observed or reproduced here. Do not treat encrypted-at-rest project metadata as a substitute for managed secrets. For a custom BI ETL tool, externalize host, port, database, username, TLS/driver options, and secret references by environment; use least-privilege users rather than the configured MySQL `root` account. Sources: `metadata/rdbms/MySQL source.json`, `metadata/rdbms/Postgre source.json`, `metadata/rdbms/Postgre target.json`.

### Paths, queries, and schema assumptions

- Input paths are fixed project-relative names: `${PROJECT_HOME}/tp/students_excel.xlsx` and `${PROJECT_HOME}/tp/students.json`; Excel sheet `students` is fixed (lines 18–38, 168–195). Make file URI/path, sheet, JSONPath mappings, required/missing-file policy, and encoding configurable.
- SQL embeds source names and schemas: PostgreSQL `"public".students_pg`; MySQL `etl_source.students_mysql` (lines 301–311, 370–380). Parameterize database/schema/table or provide source adapters and validated query templates.
- Output names are fixed: `public.student_dw` and `student_reject` (default schema) (lines 439–444, 2027–2033). Parameterize target connection, schema, tables, mappings, write mode, and reject schema.
- The common schema depends on aliases and ordinal ID slicing across heterogeneous inputs. Define the 11-field contract explicitly in a custom tool and validate types, nullability, date masks, and source-to-canonical mappings at each boundary.
- Business rules are literals: the century prefix `"20"`, hardcoded reference year `2026` in estimated birth-date formulas, allowed bac-year range `2000–2026`, ID length `12`, padding width `8`, and source priorities/estimated flags. These should be named policy/config values. In particular, a rolling current year should not silently change a static historical formula; specify its business meaning and effective date.
- The Excel and JSON student IDs are synthesized from only the last two digits of each year, whereas database branches parse the ID and prefix each two-digit year with `20`. There is no consistency check that a provided database ID agrees with its parsed years/suffix. Excel/JSON/database ID validation also differs (only MySQL has an exact length check). Make these rules consistent or explicitly preserve source-specific behavior.
- Deduplication winner selection depends on the sort order and source-priority values. Configure a final stable tie-breaker (for example source row ID or ingestion sequence) if reproducible winners are required when all current sort keys tie.
- Sort scratch location uses the JVM temporary directory and a fixed prefix/size (lines 1890–1894); make temp storage, spill behavior, and capacity limits operational settings.
- PostgreSQL uses a fixed date mask `dd/MM/yyyy`, while Excel/JSON/MySQL use `yyyy-MM-dd`. Make locale/timezone and strictness explicit; this file does not configure date locale or timezone.
- `student_dw` has truncation and automatic schema repair disabled and no explicit field map; custom implementations should declare the target schema/write semantics rather than rely on database pre-provisioning.
- The Excel input has a workbook password field represented as `Encrypted ` with no visible value (line 155); no usable Excel password is established by this artifact.

## Source references

- Pipeline metadata and inputs: `etl.hpl:1–477`
- Excel/JSON canonicalization: `etl.hpl:478–944`
- MySQL canonicalization and ID filter: `etl.hpl:945–1257`
- PostgreSQL canonicalization and error formatting: `etl.hpl:1258–1576`
- Append graph, shared filter, dedup, targets, hops, and transform error config: `etl.hpl:1577–2311`
- Connection metadata: `metadata/rdbms/MySQL source.json`, `metadata/rdbms/Postgre source.json`, `metadata/rdbms/Postgre target.json`
