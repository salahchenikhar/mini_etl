"""Reusable readers and writers for file and SQL pipeline endpoints."""
from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any

import pandas as pd
from jsonpath_ng.ext import parse as parse_jsonpath
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL


class ConnectorError(RuntimeError):
    """Raised when a connector cannot read or write its configured endpoint."""


def expand_env(value: Any) -> Any:
    """Expand ${NAME}, ${NAME:-default}, and ${NAME-default} recursively."""
    pattern = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?:(:-|-)([^}]*))?\}")
    if isinstance(value, dict):
        return {key: expand_env(item) for key, item in value.items()}
    if isinstance(value, list):
        return [expand_env(item) for item in value]
    if isinstance(value, str):
        def replace(match: re.Match[str]) -> str:
            name, operator, default = match.groups()
            current = os.environ.get(name)
            if current is None or (operator == ":-" and current == ""):
                return default or ""
            return current
        return pattern.sub(replace, value)
    return value


def _path(spec: dict[str, Any]) -> Path:
    path = Path(str(spec["path"])).expanduser()
    if not path.is_absolute():
        base = Path(spec.get("base_dir", ".")).expanduser()
        path = base / path
    return path.resolve()


def _records_from_json(spec: dict[str, Any]) -> list[Any]:
    path = _path(spec)
    try:
        data = json.loads(path.read_text(encoding=spec.get("encoding", "utf-8")))
    except (OSError, json.JSONDecodeError) as exc:
        raise ConnectorError(f"Cannot read JSON source {path}: {exc}") from exc
    record_path = spec.get("records_path", "$[*]")
    try:
        matches = [match.value for match in parse_jsonpath(record_path).find(data)]
    except Exception as exc:
        raise ConnectorError(f"Invalid JSONPath records_path {record_path!r}: {exc}") from exc
    columns = spec.get("columns") or spec.get("fields")
    if not columns:
        return [item if isinstance(item, dict) else {"value": item} for item in matches]
    rows = []
    for index, item in enumerate(matches, 1):
        row: dict[str, Any] = {}
        for name, mapping in columns.items():
            if isinstance(mapping, str):
                json_path = mapping
            elif isinstance(mapping, dict):
                json_path = mapping.get("path")
            else:
                raise ConnectorError(f"JSON mapping for {name!r} must be a path or mapping")
            try:
                found = parse_jsonpath(json_path).find(item)
                value = found[0].value if found else None
                data_type = mapping.get("type") if isinstance(mapping, dict) else None
                if value is not None and data_type:
                    normalized_type = str(data_type).lower()
                    if normalized_type in {"int", "integer"}: value = int(value)
                    elif normalized_type in {"float", "number", "numeric"}: value = float(value)
                    elif normalized_type in {"str", "string", "text"}: value = str(value)
                    elif normalized_type in {"bool", "boolean"}:
                        if isinstance(value, str): value = value.strip().lower() in {"true", "1", "yes", "y"}
                        else: value = bool(value)
                row[name] = value
            except Exception as exc:
                raise ConnectorError(f"Invalid JSONPath {json_path!r} for {name!r}: {exc}") from exc
        row.setdefault("_source_record_id", f"json-{index:08d}")
        rows.append(row)
    return rows


def read_source(name: str, raw_spec: dict[str, Any], connections: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    spec = expand_env(dict(raw_spec))
    kind = str(spec.get("connector", spec.get("type", ""))).lower()
    if kind in {"excel", "xlsx", "xls"}:
        path = _path(spec)
        try:
            frame = pd.read_excel(path, sheet_name=spec.get("sheet_name", spec.get("sheet", 0)),
                                  header=0 if spec.get("header", True) else None,
                                  engine="openpyxl")
            if not spec.get("header", True):
                frame.columns = [f"column_{i}" for i in range(len(frame.columns))]
            return frame.where(pd.notna(frame), None).to_dict(orient="records")
        except Exception as exc:
            raise ConnectorError(f"Cannot read Excel source {name!r} at {path}: {exc}") from exc
    if kind == "csv":
        path = _path(spec)
        try:
            frame = pd.read_csv(path, encoding=spec.get("encoding", "utf-8"),
                                delimiter=spec.get("delimiter", ","),
                                header=0 if spec.get("header", True) else None)
            if not spec.get("header", True):
                frame.columns = [f"column_{i}" for i in range(len(frame.columns))]
            return frame.where(pd.notna(frame), None).to_dict(orient="records")
        except Exception as exc:
            raise ConnectorError(f"Cannot read CSV source {name!r} at {path}: {exc}") from exc
    if kind == "json":
        try:
            return _records_from_json(spec)
        except ConnectorError as exc:
            raise ConnectorError(f"JSON source {name!r}: {exc}") from exc
    if kind in {"mongodb", "mongo"}:
        fallback_path = spec.get("fallback_path")
        try:
            from pymongo import MongoClient
            uri = str(spec.get("uri", "mongodb://localhost:27017"))
            client = MongoClient(uri, serverSelectionTimeoutMS=int(spec.get("server_selection_timeout_ms", 1500)))
            try:
                database = client[str(spec["database"])]
                collection = database[str(spec["collection"])]
                cursor = collection.find(spec.get("query", {}), spec.get("projection"))
                if spec.get("limit"):
                    cursor = cursor.limit(int(spec["limit"]))
                documents = [{key: value for key, value in item.items() if key != "_id"} for item in cursor]
                record_path = spec.get("records_path", "$[*]")
                selected = [match.value for match in parse_jsonpath(record_path).find(documents)]
                columns = spec.get("columns") or spec.get("fields")
                if not columns:
                    return [item if isinstance(item, dict) else {"value": item} for item in selected]
                output = []
                for item in selected:
                    row = {}
                    for field, mapping in columns.items():
                        json_path = mapping if isinstance(mapping, str) else mapping.get("path")
                        found = parse_jsonpath(json_path).find(item)
                        row[field] = found[0].value if found else None
                    output.append(row)
                return output
            finally:
                client.close()
        except Exception as exc:
            if not fallback_path:
                raise ConnectorError(f"MongoDB source {name!r} failed and has no JSON fallback: {exc}") from exc
            fallback = {key: value for key, value in spec.items() if key not in {
                "connector", "type", "uri", "database", "collection", "query", "projection", "limit",
                "server_selection_timeout_ms", "fallback_path"}}
            fallback.update({"connector": "json", "path": fallback_path})
            try:
                return _records_from_json(fallback)
            except ConnectorError as fallback_exc:
                raise ConnectorError(f"MongoDB source {name!r} failed ({exc}); JSON fallback failed: {fallback_exc}") from fallback_exc
    if kind in {"postgres", "postgresql", "mysql", "sql"}:
        connection_name = spec.get("connection")
        connection = expand_env((connections or {}).get(connection_name, {}))
        if kind == "sql":
            kind = str(connection.get("driver", connection.get("kind", "postgresql"))).lower()
        if not connection:
            raise ConnectorError(f"Source {name!r} references unknown connection {connection_name!r}")
        query = spec.get("query")
        if not query:
            table = spec.get("table")
            if not table:
                raise ConnectorError(f"SQL source {name!r} needs query or table")
            query = f"SELECT * FROM {table}"
        engine = _sql_engine(kind, connection)
        try:
            with engine.connect() as conn:
                frame = pd.read_sql_query(text(query), conn, params=spec.get("params"))
            return frame.where(pd.notna(frame), None).to_dict(orient="records")
        except Exception as exc:
            raise ConnectorError(f"Could not read SQL source {name!r}: {exc}") from exc
        finally:
            engine.dispose()
    raise ConnectorError(f"Unsupported source connector {kind!r} for {name!r}")


def _sql_engine(kind: str, connection: dict[str, Any]):
    kind = kind.lower()
    if kind in {"postgres", "postgresql", "postgresql+psycopg2"}:
        driver = "postgresql+psycopg2"
    elif kind in {"mysql", "mysql+pymysql"}:
        driver = "mysql+pymysql"
    else:
        raise ConnectorError(f"Unsupported SQL driver {kind!r}")
    if connection.get("url") or connection.get("dsn"):
        return create_engine(str(connection.get("url", connection.get("dsn"))))
    url = URL.create(
        drivername=driver,
        username=connection.get("username", connection.get("user")),
        password=connection.get("password"),
        host=connection.get("host", "localhost"),
        port=int(connection["port"]) if connection.get("port") else None,
        database=connection.get("database", connection.get("dbname")),
        query=connection.get("query", {}),
    )
    return create_engine(url, pool_pre_ping=True)


def _write_upsert(conn, kind: str, schema: str | None, table: str, frame: pd.DataFrame,
                  conflict_keys: list[str], batch_size: int) -> None:
    if not conflict_keys:
        raise ConnectorError("SQL upsert requires conflict_keys")
    columns = list(frame.columns)
    if any(key not in columns for key in conflict_keys):
        raise ConnectorError(f"Upsert conflict_keys must be included in target columns: {conflict_keys}")
    identifiers = [*columns, *conflict_keys, table, *([schema] if schema else [])]
    if any(not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", str(item)) for item in identifiers):
        raise ConnectorError("Unsafe identifier in SQL upsert")
    quote = '"' if kind in {"postgres", "postgresql", "postgresql+psycopg2"} else "`"
    table_sql = f"{quote}{schema}{quote}.{quote}{table}{quote}" if schema else f"{quote}{table}{quote}"
    column_sql = ", ".join(f"{quote}{column}{quote}" for column in columns)
    placeholders = ", ".join(f":v{index}" for index in range(len(columns)))
    conflict_sql = ", ".join(f"{quote}{key}{quote}" for key in conflict_keys)
    updates = [column for column in columns if column not in conflict_keys]
    if kind in {"postgres", "postgresql", "postgresql+psycopg2"}:
        action = ("DO UPDATE SET " + ", ".join(
            f"{quote}{column}{quote} = EXCLUDED.{quote}{column}{quote}" for column in updates
        )) if updates else "DO NOTHING"
        statement = text(f"INSERT INTO {table_sql} ({column_sql}) VALUES ({placeholders}) ON CONFLICT ({conflict_sql}) {action}")
    elif kind in {"mysql", "mysql+pymysql"}:
        action = ("ON DUPLICATE KEY UPDATE " + ", ".join(
            f"{quote}{column}{quote} = VALUES({quote}{column}{quote})" for column in updates
        )) if updates else "ON DUPLICATE KEY UPDATE " + f"{quote}{conflict_keys[0]}{quote} = VALUES({quote}{conflict_keys[0]}{quote})"
        statement = text(f"INSERT INTO {table_sql} ({column_sql}) VALUES ({placeholders}) {action}")
    else:
        raise ConnectorError(f"SQL upsert is unsupported for driver {kind!r}")
    values = []
    for record in frame.to_dict(orient="records"):
        values.append({f"v{index}": record.get(column) for index, column in enumerate(columns)})
    for start in range(0, len(values), max(1, batch_size)):
        conn.execute(statement, values[start:start + max(1, batch_size)])


def write_target(name: str, raw_spec: dict[str, Any], rows: list[dict[str, Any]],
                 connections: dict[str, Any] | None = None) -> int:
    """Write rows to file/SQL targets with append, replace, truncate, or upsert modes."""
    spec = expand_env(dict(raw_spec))
    kind = str(spec.get("connector", spec.get("type", ""))).lower()
    mode = str(spec.get("mode", spec.get("write_mode", "append"))).lower()
    columns = spec.get("columns")
    frame = pd.DataFrame(rows)
    if columns:
        for column in columns:
            if column not in frame:
                frame[column] = None
        frame = frame[list(columns)]
    if kind == "csv":
        path = _path(spec)
        path.parent.mkdir(parents=True, exist_ok=True)
        append = mode == "append" and path.exists()
        frame.to_csv(path, index=False, mode="a" if append else "w", header=not append,
                     encoding=spec.get("encoding", "utf-8"))
        return len(frame)
    if kind in {"excel", "xlsx", "xls"}:
        path = _path(spec)
        path.parent.mkdir(parents=True, exist_ok=True)
        sheet = spec.get("sheet_name", spec.get("sheet", "Sheet1"))
        if mode == "append" and path.exists():
            try:
                previous = pd.read_excel(path, sheet_name=sheet, engine="openpyxl")
                frame = pd.concat([previous, frame], ignore_index=True)
            except Exception as exc:
                raise ConnectorError(f"Cannot append to Excel target {path}: {exc}") from exc
        try:
            with pd.ExcelWriter(path, engine="openpyxl", mode="w") as writer:
                frame.to_excel(writer, sheet_name=sheet, index=False)
        except Exception as exc:
            raise ConnectorError(f"Cannot write Excel target {path}: {exc}") from exc
        return len(rows)
    if kind == "json":
        path = _path(spec)
        path.parent.mkdir(parents=True, exist_ok=True)
        existing: list[Any] = []
        if mode == "append" and path.exists():
            existing = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(existing, list):
                raise ConnectorError(f"JSON target {path} must contain an array for append mode")
        path.write_text(json.dumps(existing + rows, indent=2, default=str, ensure_ascii=False), encoding="utf-8")
        return len(rows)
    if kind in {"postgres", "postgresql", "mysql", "sql"}:
        conn_name = spec.get("connection")
        connection = expand_env((connections or {}).get(conn_name, {}))
        if kind == "sql":
            kind = str(connection.get("driver", connection.get("kind", "postgresql"))).lower()
        engine = _sql_engine(kind, connection)
        table_spec = spec.get("table", {})
        if isinstance(table_spec, str):
            table = table_spec
            schema = spec.get("schema")
        else:
            table = table_spec.get("name", spec.get("table_name"))
            schema = table_spec.get("schema", spec.get("schema"))
        if not table or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", str(table)):
            raise ConnectorError(f"Unsafe or missing table name in target {name!r}")
        if schema and not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", str(schema)):
            raise ConnectorError(f"Unsafe schema name in target {name!r}")
        try:
            with engine.begin() as conn:
                if mode in {"replace", "truncate"}:
                    quote = "`" if kind in {"mysql", "mysql+pymysql"} else '"'
                    quoted = f"{quote}{schema}{quote}.{quote}{table}{quote}" if schema else f"{quote}{table}{quote}"
                    conn.execute(text(f"TRUNCATE TABLE {quoted}"))
                if not frame.empty and mode == "upsert":
                    keys = spec.get("conflict_keys", [])
                    if isinstance(keys, str): keys = [keys]
                    _write_upsert(conn, kind, schema, str(table), frame, list(keys),
                                  int(spec.get("batch_size", 1000)))
                elif not frame.empty:
                    frame.to_sql(str(table), conn, schema=schema,
                                 if_exists="append", index=False,
                                 chunksize=int(spec.get("batch_size", 1000)), method="multi")
            return len(frame)
        except Exception as exc:
            raise ConnectorError(f"Could not write SQL target {name!r}: {exc}") from exc
        finally:
            engine.dispose()
    raise ConnectorError(f"Unsupported target connector {kind!r} for {name!r}")
