"""Configuration loader and execution engine for mini_etl pipelines."""
from __future__ import annotations

import json
import os
import re
import uuid
from datetime import datetime, timezone
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml
from dotenv import load_dotenv

from .connectors import ConnectorError, expand_env, read_source, write_target
from . import transforms


class PipelineError(RuntimeError):
    """Invalid pipeline or failed pipeline execution."""


@dataclass
class RunResult:
    rows: list[dict[str, Any]]
    rejected: list[dict[str, Any]]
    metrics: list[dict[str, Any]] = field(default_factory=list)
    targets: dict[str, int] = field(default_factory=dict)


def load_pipeline(path: str | Path) -> dict[str, Any]:
    path = Path(path).expanduser().resolve()
    root = path.parent.parent if path.parent.name == "pipelines" else path.parent
    load_dotenv(root / ".env", override=False)
    load_dotenv(path.parent / ".env", override=False)
    os.environ.setdefault("PROJECT_HOME", str(root))
    try:
        config = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as exc:
        raise PipelineError(f"Cannot load pipeline {path}: {exc}") from exc
    validate_pipeline(config)
    config = expand_env(config)
    config["_pipeline_path"] = str(path)
    config["_base_dir"] = str(path.parent)
    return config


def validate_pipeline(config: Any) -> None:
    if not isinstance(config, dict):
        raise PipelineError("Pipeline YAML must be a mapping")
    if config.get("version") != 1:
        raise PipelineError("Pipeline must declare version: 1")
    if not isinstance(config.get("sources", {}), dict) or not config.get("sources"):
        raise PipelineError("Pipeline must define at least one source")
    if not isinstance(config.get("targets", {}), dict):
        raise PipelineError("targets must be a mapping")
    if not isinstance(config.get("connections", {}), dict):
        raise PipelineError("connections must be a mapping")
    pipeline_meta = config.get("pipeline", {}) or {}
    if not isinstance(pipeline_meta, dict):
        raise PipelineError("pipeline metadata must be a mapping")
    file_connectors = {"excel", "xlsx", "xls", "json", "csv"}
    sql_connectors = {"postgres", "postgresql", "mysql", "sql"}
    other_connectors = {"mongodb", "mongo"}
    for name, spec in config["sources"].items():
        if not isinstance(spec, dict) or not (spec.get("connector") or spec.get("type")):
            raise PipelineError(f"Source {name!r} must define a connector")
        connector = str(spec.get("connector", spec.get("type"))).lower()
        if connector not in file_connectors | sql_connectors | other_connectors:
            raise PipelineError(f"Source {name!r} uses unsupported connector {connector!r}")
        if connector in file_connectors and not spec.get("path"):
            raise PipelineError(f"File source {name!r} must define path")
        if connector in other_connectors and not spec.get("fallback_path") and not (spec.get("database") and spec.get("collection")):
            raise PipelineError(f"MongoDB source {name!r} needs fallback_path or database and collection")
        if connector in sql_connectors and not spec.get("connection"):
            raise PipelineError(f"SQL source {name!r} must define connection")
        if spec.get("connection") and spec["connection"] not in config.get("connections", {}):
            raise PipelineError(f"Source {name!r} references unknown connection {spec['connection']!r}")
        for step in spec.get("steps", []):
            op, _ = _unpack_step(step)
            if op not in transforms.OPERATORS:
                raise PipelineError(f"Unknown source operator {op!r} in {name!r}")
    for name, spec in config.get("targets", {}).items():
        if not isinstance(spec, dict) or not (spec.get("connector") or spec.get("type")):
            raise PipelineError(f"Target {name!r} must define a connector")
        connector = str(spec.get("connector", spec.get("type"))).lower()
        if connector not in file_connectors | sql_connectors:
            raise PipelineError(f"Target {name!r} uses unsupported connector {connector!r}")
        if connector in file_connectors and not spec.get("path"):
            raise PipelineError(f"File target {name!r} must define path")
        if connector in sql_connectors and not spec.get("connection"):
            raise PipelineError(f"SQL target {name!r} must define connection")
        if spec.get("connection") and spec["connection"] not in config.get("connections", {}):
            raise PipelineError(f"Target {name!r} references unknown connection {spec['connection']!r}")
        mode = str(spec.get("mode", spec.get("write_mode", "append"))).lower()
        if mode == "upsert" and connector not in sql_connectors:
            raise PipelineError(f"Upsert target {name!r} must use a SQL connector")
        if mode == "upsert" and not spec.get("conflict_keys"):
            raise PipelineError(f"Upsert target {name!r} requires conflict_keys")
    flow = config.get("steps", pipeline_meta.get("steps", []))
    for step in flow:
        op, args = _unpack_step(step)
        if op not in transforms.OPERATORS:
            raise PipelineError(f"Unknown operator {op!r}")
        required = {"union": "inputs", "formula": "columns", "filter": "condition", "cast_date": "field", "deduplicate": "keys", "explode": "path", "replace_text": "fields"}
        if op in required and required[op] not in args:
            raise PipelineError(f"Operator {op!r} requires {required[op]!r}")
    if config.get("steps") and pipeline_meta.get("steps"):
        raise PipelineError("Define pipeline steps either at root or under pipeline, not both")


def _unpack_step(step: Any) -> tuple[str, dict[str, Any]]:
    if not isinstance(step, dict):
        raise PipelineError(f"Each step must be a mapping, got {step!r}")
    if "op" in step:
        op = str(step["op"])
        args = {key: value for key, value in step.items() if key not in {"op", "id", "name"}}
    else:
        keys = [key for key in step if key in transforms.OPERATORS]
        if len(keys) != 1:
            raise PipelineError(f"Step must name exactly one operator: {step!r}")
        op = keys[0]
        args = step[op] or {}
    if not isinstance(args, dict):
        raise PipelineError(f"Configuration for operator {op!r} must be a mapping")
    return op, args


def _step_name(step: dict[str, Any], op: str, index: int) -> str:
    return str(step.get("id", step.get("name", f"{op}_{index + 1}")))


def _record_metric(metrics: list[dict[str, Any]], name: str, op: str,
                   read: int, written: int, rejected: int = 0) -> None:
    metrics.append({"step": name, "operator": op, "read": read,
                    "written": written, "rejected": rejected})


def _lookup_rows(join: dict[str, Any], connections: dict[str, Any], streams: dict[str, list[dict[str, Any]]]) -> list[dict[str, Any]]:
    """Load lookup rows from a named stream or a safe SQL table projection."""
    stream_name = join.get("stream")
    if stream_name:
        if stream_name not in streams:
            raise PipelineError(f"Lookup references unknown stream {stream_name!r}")
        return streams[stream_name]
    table = join.get("table")
    if not table:
        rows = join.get("rows")
        if rows is None:
            raise PipelineError("Lookup needs table, stream, or rows")
        return rows
    if isinstance(table, dict):
        schema, table_name = table.get("schema"), table.get("name")
    else:
        pieces = str(table).split(".")
        schema, table_name = (pieces if len(pieces) == 2 else (None, pieces[0]))
    lookup_keys = join.get("lookup_keys", join.get("lookup_key", join.get("input_keys", join.get("input_key", join.get("key")))))
    if isinstance(lookup_keys, str): lookup_keys = [lookup_keys]
    value_column = join.get("value_column", join.get("dimension_key", join.get("output_key", join.get("as"))))
    identifiers = [schema, table_name, *list(lookup_keys or []), value_column]
    if not table_name or not lookup_keys or not value_column or any(
            not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", str(value))
            for value in identifiers if value is not None):
        raise PipelineError(f"Unsafe or incomplete lookup table/column specification in {join!r}")
    connection_name = join.get("connection")
    if connection_name not in connections:
        raise PipelineError(f"Lookup references unknown connection {connection_name!r}")
    connection = expand_env(connections[connection_name])
    driver = str(connection.get("driver", connection.get("kind", "postgresql"))).lower()
    quote = "`" if driver.startswith("mysql") else '"'
    table_sql = f"{quote}{schema}{quote}.{quote}{table_name}{quote}" if schema else f"{quote}{table_name}{quote}"
    lookup_columns = ", ".join(f"{quote}{column}{quote}" for column in [*lookup_keys, value_column])
    query = f"SELECT {lookup_columns} FROM {table_sql}"
    try:
        return read_source("lookup", {"connector": "sql", "connection": connection_name, "query": query}, connections)
    except ConnectorError as exc:
        raise PipelineError(f"Could not load dimension lookup {table_name!r}: {exc}") from exc


def _run_operator(op: str, rows: list[dict[str, Any]], args: dict[str, Any], source_name: str | None,
                  connections: dict[str, Any] | None = None,
                  streams: dict[str, list[dict[str, Any]]] | None = None):
    rejects: list[dict[str, Any]] = []
    if op == "select_rename": output = transforms.select_rename(rows, args)
    elif op == "pad": output = transforms.pad(rows, args)
    elif op == "slice": output = transforms.slice_rows(rows, args)
    elif op == "formula": output = transforms.formula(rows, args)
    elif op == "cast_date": output, rejects = transforms.cast_date(rows, args, source_name)
    elif op == "add_constants": output = transforms.add_constants(rows, args)
    elif op == "filter": output, rejects = transforms.filter_rows(rows, args, source_name)
    elif op == "clean_string": output = transforms.clean_string(rows, args)
    elif op == "replace_text": output = transforms.replace_text(rows, args)
    elif op == "explode": output = transforms.explode(rows, args)
    elif op == "lookup":
        lookup_config = dict(args)
        joins = lookup_config.get("lookups")
        if joins is None:
            joins = [lookup_config]
        else:
            joins = [dict(join) for join in joins]
        for join in joins:
            if "rows" not in join:
                join["rows"] = _lookup_rows(join, connections or {}, streams or {})
        lookup_config["lookups"] = joins
        output, rejects = transforms.lookup(rows, lookup_config)
    elif op == "deduplicate": output = transforms.deduplicate(rows, args)
    elif op == "union": output = transforms.union(rows)
    else: raise PipelineError(f"Unsupported operator {op!r}")
    return output, rejects


def run_pipeline(config: dict[str, Any], *, dry_run: bool = True) -> RunResult:
    validate_pipeline({k: v for k, v in config.items() if not k.startswith("_")})
    connections = config.get("connections", {})
    streams: dict[str, list[dict[str, Any]]] = {}
    rejects: list[dict[str, Any]] = []
    metrics: list[dict[str, Any]] = []
    source_specs = config["sources"]
    for source_name, raw_spec in source_specs.items():
        spec = dict(raw_spec)
        spec.setdefault("base_dir", config.get("_base_dir", "."))
        try:
            rows = read_source(source_name, spec, connections)
        except ConnectorError as exc:
            raise PipelineError(str(exc)) from exc
        logical_source = str(spec.get("source_name", source_name))
        for index, row in enumerate(rows, 1):
            row.setdefault("_source_name", logical_source)
            row.setdefault("_source_record_id", f"{source_name}-{index:08d}")
        _record_metric(metrics, source_name, "read", len(rows), len(rows))
        current = rows
        for index, step in enumerate(spec.get("steps", [])):
            op, args = _unpack_step(step)
            name = _step_name(step, op, index)
            before = len(current)
            try:
                current, step_rejects = _run_operator(op, current, args, logical_source, connections, streams)
            except Exception as exc:
                raise PipelineError(f"Source {source_name!r}, step {name!r}: {exc}") from exc
            rejects.extend(step_rejects)
            _record_metric(metrics, name, op, before, len(current), len(step_rejects))
        streams[source_name] = current

    flow_steps = config.get("steps", config.get("pipeline", {}).get("steps", []))
    current_name = None
    if not flow_steps:
        if len(streams) == 1:
            current_name, current = next(iter(streams.items()))
        else:
            current_name = "union"
            current = transforms.union(streams.values())
            _record_metric(metrics, "union", "union", sum(map(len, streams.values())), len(current))
        streams[current_name] = current
    for index, step in enumerate(flow_steps):
        op, args = _unpack_step(step)
        name = _step_name(step, op, index)
        if op == "union":
            inputs = args.get("inputs", list(streams))
            missing = [input_name for input_name in inputs if input_name not in streams]
            if missing:
                raise PipelineError(f"Union {name!r} references unknown streams: {missing}")
            source_rows = [streams[input_name] for input_name in inputs]
            before = sum(map(len, source_rows))
            current = transforms.union(source_rows)
            step_rejects = []
        else:
            if current_name is None:
                if len(streams) == 1:
                    current_name, current = next(iter(streams.items()))
                else:
                    current_name, current = "union", transforms.union(streams.values())
            before = len(current)
            try:
                current, step_rejects = _run_operator(op, current, args, None, connections, streams)
            except Exception as exc:
                raise PipelineError(f"Pipeline step {name!r}: {exc}") from exc
        rejects.extend(step_rejects)
        _record_metric(metrics, name, op, before, len(current), len(step_rejects))
        streams[name] = current
        current_name = name

    if current_name is None:
        current_name = next(reversed(streams))
        current = streams[current_name]
    result = RunResult(rows=current, rejected=rejects, metrics=metrics)
    if not dry_run:
        target_items = list(config.get("targets", {}).items())
        run_id = str(uuid.uuid4())
        run_time = datetime.now(timezone.utc).isoformat()
        pipeline_name = str((config.get("pipeline", {}) or {}).get("name", "mini_etl"))
        # Write data first; metrics targets then capture source, transform, reject, and data-write activity.
        target_items.sort(key=lambda item: bool(item[1].get("metrics") or item[1].get("input") == "metrics"))
        for target_name, target_spec in target_items:
            input_name = target_spec.get("input", "rejects" if target_spec.get("rejects") else current_name)
            if target_spec.get("metrics") or input_name == "metrics":
                target_rows = [{
                    "run_id": run_id,
                    "pipeline_name": pipeline_name,
                    "step_name": metric["step"],
                    "operator": metric["operator"],
                    "rows_read": metric["read"],
                    "rows_written": metric["written"],
                    "rows_rejected": metric["rejected"],
                    "logged_at": run_time,
                } for metric in list(metrics)]
            elif input_name in {"rejects", "rejected", "reject_stream"}:
                target_rows = rejects
            elif input_name in streams:
                target_rows = streams[input_name]
            elif input_name == "rows":
                target_rows = current
            else:
                raise PipelineError(f"Target {target_name!r} references unknown input stream {input_name!r}")
            spec = dict(target_spec)
            spec.setdefault("base_dir", config.get("_base_dir", "."))
            try:
                count = write_target(target_name, spec, target_rows, connections)
            except ConnectorError as exc:
                raise PipelineError(str(exc)) from exc
            result.targets[target_name] = count
            _record_metric(metrics, target_name, "write", len(target_rows), count)
    return result


def serializable_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return json.loads(json.dumps(rows, default=lambda value: value.isoformat() if hasattr(value, "isoformat") else str(value)))
