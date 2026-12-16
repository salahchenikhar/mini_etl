from __future__ import annotations

import argparse
import json
import os
import re
import sys
from datetime import date, datetime
from pathlib import Path
from typing import Any, Iterable

import psycopg
import pymysql
import yaml
from dotenv import load_dotenv
from openpyxl import load_workbook
from rich.console import Console
from rich.table import Table

ROOT = Path(__file__).resolve().parent.parent
CONFIG_PATH = Path(__file__).resolve().parent / "pipeline.yaml"
console = Console(width=180)


class PipelineError(RuntimeError):
    """A source, configuration, or unhandled transformation error."""


def load_config() -> dict[str, Any]:
    # Support either a project-root .env or custom_etl/.env; explicit process
    # environment variables take precedence over both files.
    load_dotenv(ROOT / ".env", override=False)
    load_dotenv(Path(__file__).resolve().parent / ".env", override=False)
    try:
        config = yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as exc:
        raise PipelineError(f"Cannot load {CONFIG_PATH}: {exc}") from exc
    if not isinstance(config, dict) or config.get("version") != 1:
        raise PipelineError("pipeline.yaml must declare version: 1")
    project_home = os.environ.get("PROJECT_HOME")
    base = Path(project_home).expanduser().resolve() if project_home else ROOT
    config["_project_home"] = base
    return _expand_env(config)


def _expand_env(value: Any) -> Any:
    pattern = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")
    if isinstance(value, dict):
        return {key: _expand_env(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_expand_env(item) for item in value]
    if isinstance(value, str):
        return pattern.sub(lambda match: os.environ.get(match.group(1), match.group(2) or ""), value)
    return value


def as_int(value: Any, label: str) -> int:
    if isinstance(value, bool) or value is None:
        raise PipelineError(f"{label} is not an integer: {value!r}")
    try:
        result = int(value)
        if str(value).strip() not in {str(result), f"{result}.0"}:
            raise ValueError
        return result
    except (TypeError, ValueError) as exc:
        raise PipelineError(f"{label} is not an integer: {value!r}") from exc


def text(value: Any) -> str:
    return "" if value is None else str(value)


def padded(value: Any, width: int) -> str:
    return text(value).rjust(width, "0")


def last_two(value: Any) -> str:
    return f"{as_int(value, 'year'):04d}"[-2:]


def parsed_date(value: Any, fmt: str) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return datetime.strptime(str(value), fmt).date()


def read_excel(config: dict[str, Any]) -> list[dict[str, Any]]:
    spec = config["sources"]["excel"]
    path = Path(spec["path"])
    if not path.is_absolute():
        path = (config["_project_home"] / path).resolve()
    workbook = load_workbook(path, read_only=True, data_only=True)
    try:
        if spec["sheet"] not in workbook.sheetnames:
            raise PipelineError(f"Excel sheet {spec['sheet']!r} not found in {path}")
        sheet = workbook[spec["sheet"]]
        iterator = sheet.iter_rows(values_only=True)
        headers = [str(value).strip() if value is not None else "" for value in next(iterator)]
        rows = []
        for values in iterator:
            if all(value is None for value in values):
                continue
            rows.append(dict(zip(headers, values)))
        return rows
    finally:
        workbook.close()


def read_json(config: dict[str, Any]) -> list[dict[str, Any]]:
    path = Path(config["sources"]["json"]["path"])
    if not path.is_absolute():
        path = (config["_project_home"] / path).resolve()
    try:
        records = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise PipelineError(f"Cannot read JSON source {path}: {exc}") from exc
    if not isinstance(records, list):
        raise PipelineError(f"JSON source must contain an array: {path}")
    output = []
    for index, item in enumerate(records, start=1):
        try:
            student = item["student"]
            name = item["name"]
            output.append({
                "age": item["age"],
                "email": item.get("email"),
                "family_name": name["family"],
                "given_name": name["given"],
                "bac_id": student["bac"]["id"],
                "bac_year": student["bac"]["year"],
                "registered": student["registered"],
                "_source_record_id": f"json-{index:08d}",
            })
        except (KeyError, TypeError) as exc:
            raise PipelineError(f"Malformed JSON source record {index}: {exc}") from exc
    return output


def sql_rows(config: dict[str, Any], source_key: str) -> list[dict[str, Any]]:
    source = config["sources"][source_key]
    connection = config["connections"][source["connection"]]
    try:
        if connection["driver"] == "postgresql":
            with psycopg.connect(
                host=connection["host"], port=int(connection["port"]),
                dbname=connection["database"], user=connection["username"],
                password=connection["password"],
            ) as conn:
                with conn.cursor() as cursor:
                    cursor.execute(source["query"])
                    columns = [column.name for column in cursor.description]
                    return [dict(zip(columns, row)) for row in cursor.fetchall()]
        if connection["driver"] == "mysql":
            conn = pymysql.connect(
                host=connection["host"], port=int(connection["port"]),
                database=connection["database"], user=connection["username"],
                password=connection["password"], charset="utf8mb4",
                cursorclass=pymysql.cursors.DictCursor,
            )
            try:
                with conn.cursor() as cursor:
                    cursor.execute(source["query"])
                    return list(cursor.fetchall())
            finally:
                conn.close()
        raise PipelineError(f"Unsupported DB driver for {source_key}")
    except (psycopg.Error, pymysql.MySQLError, OSError) as exc:
        safe_connection = {key: value for key, value in connection.items() if key != "password"}
        raise PipelineError(
            f"Could not read {source_key} using {safe_connection}: {exc}"
        ) from exc


def reject(source: str, raw: str, reason: str) -> dict[str, str]:
    return {"source_name": source, "raw_data": raw, "reason": reason}


def canonicalize(source: str, raw: dict[str, Any], policy: dict[str, Any]) -> dict[str, Any]:
    width = policy["id"]["padded_width"]
    reference_year = policy["reference_year"]
    priority = policy["priorities"][source]
    if source == "Excel":
        bac_year = as_int(raw["year_of_bac"], "Excel year_of_bac")
        registration_year = as_int(raw["first_register"], "Excel first_register")
        bac_id = padded(as_int(raw["bac_id"], "Excel bac_id"), width)
        birthday = parsed_date(raw["birthday"], policy["date_formats"]["excel"])
        student_id = last_two(bac_year) + last_two(registration_year) + bac_id
        family_name, given_name, email = raw.get("family_name"), raw.get("first_name"), raw.get("email")
        estimated = False
    elif source == "JSON":
        bac_year = as_int(raw["bac_year"], "JSON bac_year")
        registration_year = as_int(raw["registered"], "JSON registered")
        bac_id = padded(raw["bac_id"], width)
        student_id = last_two(bac_year) + last_two(registration_year) + bac_id
        birthday = date(reference_year - as_int(raw["age"], "JSON age"), 1, 1)
        family_name, given_name, email = raw.get("family_name"), raw.get("given_name"), raw.get("email")
        estimated = True
    elif source == "PostgreSQL":
        student_id = text(raw.get("student_id"))
        raw_birth_date = raw.get("birth_date")
        try:
            # Some DB drivers return a native DATE; otherwise Hop's source
            # contract is a string parsed strictly as dd/MM/yyyy.
            birthday = parsed_date(raw_birth_date, policy["date_formats"]["postgres"])
        except (ValueError, TypeError):
            return reject(
                source,
                f"{student_id} | {text(raw.get('family_name'))} | {text(raw_birth_date)}",
                f"Invalid birth_date: {text(raw_birth_date)}",
            )
        century = policy["century_prefix"]
        bac_year = as_int(century + student_id[0:2], "PostgreSQL bac_year")
        registration_year = as_int(century + student_id[2:4], "PostgreSQL registration_year")
        bac_id = student_id[4:12]
        family_name, given_name, email = raw.get("family_name"), raw.get("given_name"), raw.get("email")
        estimated = False
    elif source == "MySQL":
        student_id = text(raw.get("studentID"))
        id_len = len(student_id)
        if id_len != policy["id"]["mysql_required_length"]:
            return reject(
                source,
                f"{student_id} | {text(raw.get('last_name'))} {text(raw.get('first_name'))}",
                f"Invalid student_id length: {id_len}",
            )
        century = policy["century_prefix"]
        bac_year = as_int(century + student_id[0:2], "MySQL bac_year")
        registration_year = as_int(century + student_id[2:4], "MySQL registration_year")
        bac_id = student_id[4:12]
        birthday = date(reference_year - as_int(raw["age"], "MySQL age"), 1, 1)
        family_name, given_name, email = raw.get("last_name"), raw.get("first_name"), raw.get("email")
        estimated = True
    else:
        raise PipelineError(f"Unknown source: {source}")

    return {
        "student_id": student_id,
        "bac_year": bac_year,
        "registration_year": registration_year,
        "bac_id": bac_id,
        "family_name": family_name,
        "given_name": given_name,
        "birthday": birthday,
        "birthday_is_estimated": estimated,
        "email": email,
        "source_name": source,
        "priority": priority,
    }


def clean_text(value: Any, transform: str) -> Any:
    if value is None:
        return None
    result = str(value).strip()
    if transform == "upper":
        return result.upper()
    if transform == "lower":
        return result.lower()
    return result


def normalize(row: dict[str, Any]) -> dict[str, Any]:
    row = dict(row)
    row["student_id"] = clean_text(row["student_id"], "trim")
    row["bac_id"] = clean_text(row["bac_id"], "trim")
    row["family_name"] = clean_text(row["family_name"], "upper")
    row["given_name"] = clean_text(row["given_name"], "lower")
    row["email"] = clean_text(row["email"], "lower")
    return row


def execute(config: dict[str, Any]) -> tuple[list[dict[str, Any]], list[dict[str, str]]]:
    # Keep these reads aligned with the four sources and source names in etl.hpl.
    inputs: Iterable[tuple[str, list[dict[str, Any]]]] = (
        ("Excel", read_excel(config)),
        ("JSON", read_json(config)),
        ("PostgreSQL", sql_rows(config, "postgres")),
        ("MySQL", sql_rows(config, "mysql")),
    )
    policy = config["policy"]
    min_year, max_year = policy["valid_bac_year"]["min"], policy["valid_bac_year"]["max"]
    rejects: list[dict[str, str]] = []
    valid: list[dict[str, Any]] = []
    for source, records in inputs:
        for raw in records:
            row = canonicalize(source, raw, policy)
            if set(row) == {"source_name", "raw_data", "reason"}:
                rejects.append(row)
                continue
            if not min_year <= row["bac_year"] <= max_year:
                rejects.append(reject(
                    row["source_name"],
                    f"{row['student_id']} | {text(row['family_name'])} {text(row['given_name'])} "
                    f"| bac_year={row['bac_year']}",
                    f"bac_year out of valid range ({min_year}-{max_year})",
                ))
                continue
            valid.append(normalize(row))

    # Hop sorts IDs case-insensitively but Unique rows compares IDs case-sensitively.
    # The final keys make otherwise unspecified ties reproducible.
    valid.sort(key=lambda row: (
        row["student_id"].casefold(),
        row["birthday_is_estimated"],
        row["priority"],
        row["source_name"],
        _canonical_payload(row),
    ))
    winners: list[dict[str, Any]] = []
    seen: set[str] = set()
    for row in valid:
        if row["student_id"] not in seen:
            seen.add(row["student_id"])
            row.pop("priority")
            winners.append(row)
    return winners, rejects


def _canonical_payload(row: dict[str, Any]) -> tuple[str, ...]:
    return tuple(
        "<NULL>" if row.get(key) is None else row[key].isoformat() if isinstance(row.get(key), date)
        else str(row.get(key))
        for key in (
            "student_id", "bac_year", "registration_year", "bac_id", "family_name",
            "given_name", "birthday", "birthday_is_estimated", "email", "source_name", "priority",
        )
    )


def render_table(title: str, columns: list[str], rows: list[dict[str, Any]]) -> None:
    table = Table(title=f"{title} ({len(rows)} rows)", show_lines=False)
    for column in columns:
        table.add_column(column, overflow="ellipsis", no_wrap=True)
    for row in rows:
        table.add_row(*[
            row[column].isoformat() if isinstance(row.get(column), date)
            else "NULL" if row.get(column) is None else str(row.get(column, ""))
            for column in columns
        ])
    console.print(table)


def quote_identifier(identifier: str) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", identifier):
        raise PipelineError(f"Unsafe SQL identifier in target config: {identifier!r}")
    return f'"{identifier}"'


def load_targets(config: dict[str, Any], clean_rows: list[dict[str, Any]], rejects: list[dict[str, str]]) -> None:
    target = config["targets"]["student_dw"]
    reject_target = config["targets"]["student_reject"]
    connection = config["connections"][target["connection"]]
    if connection != config["connections"][reject_target["connection"]]:
        raise PipelineError("Both targets must share a PostgreSQL connection for atomic loading")
    try:
        with psycopg.connect(
            host=connection["host"], port=int(connection["port"]),
            dbname=connection["database"], user=connection["username"],
            password=connection["password"],
        ) as conn:
            with conn.cursor() as cursor:
                for spec in (target, reject_target):
                    if spec.get("truncate_on_load"):
                        cursor.execute(
                            f"TRUNCATE TABLE {quote_identifier(spec['schema'])}."
                            f"{quote_identifier(spec['table'])}"
                        )
                for spec, rows in ((target, clean_rows), (reject_target, rejects)):
                    columns = spec["columns"]
                    table = f"{quote_identifier(spec['schema'])}.{quote_identifier(spec['table'])}"
                    column_sql = ", ".join(quote_identifier(column) for column in columns)
                    placeholders = ", ".join(["%s"] * len(columns))
                    sql = f"INSERT INTO {table} ({column_sql}) VALUES ({placeholders})"
                    values = [tuple(row.get(column) for column in columns) for row in rows]
                    if values:
                        cursor.executemany(sql, values)
            conn.commit()
    except psycopg.Error as exc:
        raise PipelineError(f"Could not truncate/load target tables in etl_target: {exc}") from exc


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Standalone Apache Hop student ETL replacement")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--dry-run", action="store_true", help="read sources and print clean/reject tables only")
    mode.add_argument("--load", action="store_true", help="truncate and load student_dw and student_reject")
    args = parser.parse_args(argv)
    try:
        config = load_config()
        clean_rows, rejects = execute(config)
        if args.dry_run:
            render_table("Clean student_dw rows", config["targets"]["student_dw"]["columns"], clean_rows)
            render_table("Rejected student_reject rows", config["targets"]["student_reject"]["columns"], rejects)
            expected = config["output"]["expected_dry_run_counts"]
            console.print(
                f"Dry run complete — clean: [bold]{len(clean_rows)}[/bold] "
                f"(expected {expected['clean']}), rejects: [bold]{len(rejects)}[/bold] "
                f"(expected {expected['reject']}). No database writes performed."
            )
            if (len(clean_rows), len(rejects)) != (expected["clean"], expected["reject"]):
                return 1
        else:
            load_targets(config, clean_rows, rejects)
            console.print(f"Loaded {len(clean_rows)} student_dw rows and {len(rejects)} student_reject rows.")
        return 0
    except (PipelineError, OSError, KeyError, ValueError, yaml.YAMLError) as exc:
        Console(stderr=True).print(f"[bold red]ETL failed:[/bold red] {exc}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
