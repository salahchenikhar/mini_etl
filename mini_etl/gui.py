"""Streamlit workbench for building and running mini_etl pipelines."""
from __future__ import annotations

import difflib
import json
import os
import re
import sys
import time
from pathlib import Path
from typing import Any

import pandas as pd
import streamlit as st
import yaml

ROOT = Path(__file__).resolve().parent.parent
PIPELINE_DIR = ROOT / "pipelines"
DEFAULT_PIPELINE = PIPELINE_DIR / "students.yaml"
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from mini_etl.ai_assistant import edit_yaml, generate_yaml
from mini_etl.engine import load_pipeline, run_pipeline, serializable_rows, validate_pipeline
from mini_etl.transforms import OPERATORS

CONNECTORS = ["excel", "json", "mongodb", "postgres", "mysql", "csv"]
STEP_OPERATORS = ["union", "select_rename", "pad", "slice", "formula", "cast_date",
                  "add_constants", "filter", "clean_string", "replace_text", "explode",
                  "lookup", "deduplicate"]
SOURCE_STEP_OPERATORS = [op for op in STEP_OPERATORS if op != "union"]
DATE_FORMATS = ["yyyy-MM-dd", "dd/MM/yyyy", "MM/dd/yyyy"]
CANONICAL_FIELDS = [
    "student_id", "bac_year", "registration_year", "bac_id", "family_name",
    "given_name", "birthday", "birthday_is_estimated", "email", "source_name", "priority",
]

st.set_page_config(page_title="Mini ETL", page_icon=":material/account_tree:", layout="wide")
st.markdown(
    """
    <style>
      :root {
        --mini-border: rgba(128, 128, 128, 0.2);
        --mini-radius: 6px;
      }
      body {
        color: var(--text-color);
        background: var(--background-color);
        font-family: Inter, ui-sans-serif, system-ui, sans-serif;
      }
      h1, h2, h3, label {
        font-family: Inter, ui-sans-serif, system-ui, sans-serif;
      }
      code, pre, .stCode, textarea {
        font-family: "JetBrains Mono", ui-monospace, monospace;
      }
      div[data-testid="stMetric"] {
        background: var(--secondary-background-color);
        border: 1px solid var(--mini-border);
        border-radius: var(--mini-radius);
        padding: 0.8rem 1rem;
      }
    </style>
    """,
    unsafe_allow_html=True,
)


def _pipeline_files() -> list[Path]:
    PIPELINE_DIR.mkdir(parents=True, exist_ok=True)
    return sorted(path.resolve() for path in PIPELINE_DIR.glob("*.yaml"))


def _raw_config(path: str | Path) -> dict[str, Any]:
    config = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    validate_pipeline(config)
    return config


def _config_from_editor() -> dict[str, Any]:
    config = yaml.safe_load(st.session_state["pipeline_yaml"])
    validate_pipeline(config)
    return config


def _yaml_text(config: dict[str, Any]) -> str:
    return yaml.safe_dump(config, sort_keys=False, allow_unicode=True, width=1000)


def _save_config(config: dict[str, Any], *, sync_raw_editor: bool = True) -> None:
    validate_pipeline(config)
    text = _yaml_text(config)
    path = Path(st.session_state["pipeline_path"])
    path.write_text(text, encoding="utf-8")
    st.session_state["pipeline_yaml"] = text
    if sync_raw_editor and "raw_yaml_editor" in st.session_state:
        st.session_state["raw_yaml_editor"] = text
    st.session_state["ui_notice"] = f"Saved {path.name}"


def _load_selected_pipeline() -> None:
    selected = st.session_state.get("pipeline_selector")
    if not selected:
        return
    try:
        config = _raw_config(selected)
        st.session_state["pipeline_path"] = str(Path(selected).resolve())
        text = _yaml_text(config)
        st.session_state["pipeline_yaml"] = text
        if "raw_yaml_editor" in st.session_state:
            st.session_state["raw_yaml_editor"] = text
        st.session_state["last_run"] = None
        st.session_state["selected_item"] = ""
        st.session_state["ui_error"] = ""
        st.session_state["ai_candidate"] = ""
        st.session_state["ui_notice"] = f"Loaded {Path(selected).name}"
    except Exception as exc:
        st.session_state["ui_error"] = str(exc)


def _create_pipeline() -> None:
    name = str(st.session_state.get("new_pipeline_name", "")).strip()
    safe_name = re.sub(r"[^A-Za-z0-9_-]+", "_", name).strip("_").lower()
    if not safe_name:
        st.session_state["ui_error"] = "Enter a pipeline name using letters or numbers."
        return
    PIPELINE_DIR.mkdir(parents=True, exist_ok=True)
    path = PIPELINE_DIR / f"{safe_name}.yaml"
    if path.exists():
        st.session_state["ui_error"] = f"A pipeline named {safe_name!r} already exists."
        return
    config = {
        "version": 1,
        "pipeline": {"name": name, "description": "New mini_etl pipeline"},
        "sources": {"source_1": {"connector": "csv", "path": "data/source_1.csv"}},
        "steps": [{"id": "append_sources", "op": "union", "inputs": ["source_1"]}],
        "targets": {},
    }
    try:
        validate_pipeline(config)
        path.write_text(_yaml_text(config), encoding="utf-8")
        st.session_state["pipeline_path"] = str(path.resolve())
        text = _yaml_text(config)
        st.session_state["pipeline_yaml"] = text
        if "raw_yaml_editor" in st.session_state:
            st.session_state["raw_yaml_editor"] = text
        st.session_state["pipeline_selector"] = str(path.resolve())
        st.session_state["last_run"] = None
        st.session_state["ui_notice"] = f"Created {path.name}"
        st.session_state["ui_error"] = ""
    except Exception as exc:
        st.session_state["ui_error"] = str(exc)


def _step_parts(step: dict[str, Any]) -> tuple[str, str, dict[str, Any]]:
    if "op" in step:
        op = str(step["op"])
        name = str(step.get("id", step.get("name", op)))
        args = {key: value for key, value in step.items() if key not in {"id", "name", "op"}}
        return name, op, args
    operators = [key for key in step if key in OPERATORS]
    if len(operators) != 1:
        return "step", "formula", {"columns": {}}
    op = operators[0]
    args = step.get(op) or {}
    return str(step.get("id", step.get("name", op))), op, args


def _step_label(step: dict[str, Any], index: int) -> str:
    name, op, _ = _step_parts(step)
    return f"{index + 1:02d}  {name}  ·  {op}"


def _all_steps(config: dict[str, Any]) -> list[dict[str, Any]]:
    if "steps" in config:
        return config["steps"]
    return (config.get("pipeline", {}) or {}).get("steps", [])


def _set_flow_steps(config: dict[str, Any], steps: list[dict[str, Any]]) -> None:
    config["steps"] = steps
    metadata = config.get("pipeline")
    if isinstance(metadata, dict):
        metadata.pop("steps", None)


def _known_fields(config: dict[str, Any]) -> list[str]:
    found = list(CANONICAL_FIELDS)

    def add(value: Any) -> None:
        if isinstance(value, str) and value and value not in found:
            found.append(value)

    def inspect_steps(steps: list[dict[str, Any]]) -> None:
        for step in steps:
            _, op, args = _step_parts(step)
            if op == "formula":
                for name in (args.get("columns") or args.get("fields") or {}): add(name)
            if op == "select_rename":
                for old, new in (args.get("rename") or {}).items(): add(old); add(new)
                for name in args.get("select", []) or []: add(name)
            if op == "slice":
                add(args.get("field"))
                for name in (args.get("outputs") or {}): add(name)
            if op == "pad":
                add(args.get("field"))
                for name in (args.get("fields") or {}): add(name)
            if op in {"cast_date", "filter"}:
                add(args.get("field"))
            if op == "deduplicate":
                keys = args.get("keys", args.get("unique_by", []))
                for name in ([keys] if isinstance(keys, str) else keys or []): add(name)
                for sort_spec in args.get("sort", args.get("sort_by", [])) or []:
                    add(sort_spec if isinstance(sort_spec, str) else sort_spec.get("field"))

    for spec in (config.get("sources") or {}).values():
        for name in (spec.get("columns") or {}): add(name)
        inspect_steps(spec.get("steps", []))
    inspect_steps(_all_steps(config))
    for spec in (config.get("targets") or {}).values():
        for name in spec.get("columns", []) or []: add(name)
    return found


def _available_streams(config: dict[str, Any]) -> list[str]:
    streams = list((config.get("sources") or {}).keys())
    for step in _all_steps(config):
        name, _, _ = _step_parts(step)
        if name not in streams: streams.append(name)
    for stream in ("rows", "rejects"):
        if stream not in streams: streams.append(stream)
    return streams


def _records(data: Any, columns: list[str]) -> list[dict[str, Any]]:
    if data is None:
        return []
    frame = data if isinstance(data, pd.DataFrame) else pd.DataFrame(data, columns=columns)
    frame = frame.astype(object).where(pd.notna(frame), None)
    output = []
    for record in frame.to_dict(orient="records"):
        if all(value is None or value == "" for value in record.values()):
            continue
        output.append(record)
    return output


def _field_options(config: dict[str, Any], existing: Any = None) -> list[str]:
    options = _known_fields(config)
    values = [existing] if isinstance(existing, str) else list(existing or [])
    for value in values:
        if value and value not in options: options.append(value)
    return options


def _new_step(op: str, index: int, config: dict[str, Any]) -> dict[str, Any]:
    args: dict[str, Any] = {}
    if op == "union": args = {"inputs": list((config.get("sources") or {}).keys())}
    elif op == "deduplicate": args = {"keys": [], "sort": []}
    elif op == "formula": args = {"columns": {}}
    elif op == "select_rename": args = {"rename": {}, "drop": []}
    elif op == "pad": args = {"fields": {}}
    elif op == "slice": args = {"field": "", "outputs": {}}
    elif op == "cast_date": args = {"field": "", "format": "yyyy-MM-dd", "on_error": "reject"}
    elif op == "add_constants": args = {"values": {}}
    elif op == "filter": args = {"condition": "True", "reject": {"reason": "Row did not match filter"}}
    elif op == "clean_string": args = {"fields": {}}
    elif op == "replace_text": args = {"fields": {}}
    elif op == "explode": args = {"path": ""}
    elif op == "lookup": args = {"lookups": []}
    return {"id": f"{op}_{index + 1}", "op": op, **args}


def _typed_constant(kind: str, value: Any) -> Any:
    if value is None: return None
    text = str(value)
    if kind == "integer": return int(text)
    if kind == "float": return float(text)
    if kind == "boolean": return text.strip().lower() in {"true", "1", "yes", "y"}
    if kind == "null": return None
    return text


def _render_operator_form(op: str, args: dict[str, Any], config: dict[str, Any], key: str) -> dict[str, Any]:
    fields = _field_options(config)
    updated = dict(args)

    if op == "formula":
        initial = [{"output_column": name, "expression": expr}
                   for name, expr in (args.get("columns", args.get("fields", {})) or {}).items()]
        edited = st.data_editor(
            pd.DataFrame(initial, columns=["output_column", "expression"]),
            key=f"{key}_formula_table", num_rows="dynamic", hide_index=True,
            column_config={
                "output_column": st.column_config.TextColumn("Output column", required=True),
                "expression": st.column_config.TextColumn("Expression", required=True),
            }, alt="Computed output columns and safe expressions",
        )
        updated["columns"] = {str(row["output_column"]): str(row["expression"])
                               for row in _records(edited, ["output_column", "expression"])
                               if row.get("output_column") and row.get("expression")}

    elif op == "filter":
        updated["condition"] = st.text_input("Condition", value=str(args.get("condition", args.get("where", ""))), key=f"{key}_condition")
        reject = args.get("reject", {}) or {}
        updated["reject"] = dict(reject)
        updated["reject"]["reason"] = st.text_input("Reject reason", value=str(reject.get("reason", args.get("reason", "Row did not match filter"))), key=f"{key}_reason")
        raw = reject.get("raw_data", "")
        updated["reject"]["raw_data"] = st.text_input("Raw data template", value=str(raw), key=f"{key}_raw_data")
        source = reject.get("source_name")
        if source is not None:
            updated["reject"]["source_name"] = source

    elif op == "slice":
        selected = args.get("field", args.get("input", ""))
        updated["field"] = st.selectbox("Source field", _field_options(config, selected),
                                        index=_field_options(config, selected).index(selected) if selected in _field_options(config, selected) else 0,
                                        accept_new_options=True, key=f"{key}_slice_field")
        output_rows = [{"output_field": name, "start": bounds.get("start", 0), "end": bounds.get("end", 0)}
                       for name, bounds in (args.get("outputs") or {}).items()]
        edited = st.data_editor(
            pd.DataFrame(output_rows, columns=["output_field", "start", "end"]),
            key=f"{key}_slice_table", num_rows="dynamic", hide_index=True,
            column_config={
                "output_field": st.column_config.TextColumn("Output field", required=True),
                "start": st.column_config.NumberColumn("Start", min_value=0, step=1, format="%d"),
                "end": st.column_config.NumberColumn("End", min_value=0, step=1, format="%d"),
            }, alt="Substring output fields and half-open ranges",
        )
        updated["outputs"] = {str(row["output_field"]): {"start": int(row["start"] or 0), "end": int(row["end"] or 0)}
                              for row in _records(edited, ["output_field", "start", "end"])
                              if row.get("output_field") and row.get("start") is not None and row.get("end") is not None}

    elif op == "cast_date":
        selected = str(args.get("format", "yyyy-MM-dd"))
        formats = list(DATE_FORMATS)
        if selected not in formats: formats.append(selected)
        field = str(args.get("field", ""))
        field_options = _field_options(config, field)
        updated["field"] = st.selectbox("Field", field_options, index=field_options.index(field) if field in field_options else 0,
                                        accept_new_options=True, key=f"{key}_date_field")
        updated["format"] = st.selectbox("Date format", formats, index=formats.index(selected), key=f"{key}_date_format")
        error_mode = str(args.get("on_error", args.get("error_route", "reject")))
        updated["on_error"] = st.selectbox("On error", ["reject", "fail"], index=0 if error_mode not in {"fail"} else 1,
                                           key=f"{key}_date_error")

    elif op == "select_rename":
        rename_rows = [{"source_column": source, "rename_to": target}
                       for source, target in (args.get("rename") or {}).items()]
        edited = st.data_editor(
            pd.DataFrame(rename_rows, columns=["source_column", "rename_to"]),
            key=f"{key}_rename_table", num_rows="dynamic", hide_index=True,
            column_config={
                "source_column": st.column_config.TextColumn("Source column"),
                "rename_to": st.column_config.TextColumn("Rename to"),
            }, alt="Source columns and their renamed output columns",
        )
        updated["rename"] = {str(row["source_column"]): str(row["rename_to"])
                              for row in _records(edited, ["source_column", "rename_to"])
                              if row.get("source_column") and row.get("rename_to")}
        had_selection = "select" in args or "columns" in args
        keep_columns = args.get("select", args.get("columns", [])) or []
        limit_columns = st.checkbox("Limit output to selected columns", value=had_selection, key=f"{key}_limit_columns")
        updated["select"] = st.multiselect("Columns to keep", _field_options(config, keep_columns),
                                           default=[field for field in keep_columns if field in _field_options(config, keep_columns)],
                                           accept_new_options=True, key=f"{key}_select_columns") if limit_columns else None
        drop_columns = args.get("drop", []) or []
        updated["drop"] = st.multiselect("Columns to drop", _field_options(config, drop_columns),
                                         default=[field for field in drop_columns if field in _field_options(config, drop_columns)],
                                         accept_new_options=True, key=f"{key}_drop_columns")
        order = args.get("reorder", args.get("order", [])) or []
        updated["reorder"] = st.multiselect("Column order (optional)", _field_options(config, order),
                                             default=[field for field in order if field in _field_options(config, order)],
                                             accept_new_options=True, key=f"{key}_reorder_columns")
        if not updated["select"] and not limit_columns: updated.pop("select", None)
        if not updated["reorder"]: updated.pop("reorder", None)

    elif op == "add_constants":
        values = args.get("values", args.get("constants", {})) or {}
        rows = []
        for name, value in values.items():
            kind = "boolean" if isinstance(value, bool) else "integer" if isinstance(value, int) else "float" if isinstance(value, float) else "null" if value is None else "string"
            rows.append({"field": name, "type": kind, "value": "" if value is None else str(value)})
        edited = st.data_editor(
            pd.DataFrame(rows, columns=["field", "type", "value"]), key=f"{key}_constants_table",
            num_rows="dynamic", hide_index=True,
            column_config={
                "field": st.column_config.TextColumn("Field", required=True),
                "type": st.column_config.SelectboxColumn("Type", options=["string", "integer", "float", "boolean", "null"]),
                "value": st.column_config.TextColumn("Value"),
            }, alt="Constant fields, data types, and values",
        )
        updated["values"] = {str(row["field"]): _typed_constant(str(row.get("type", "string")), row.get("value"))
                              for row in _records(edited, ["field", "type", "value"])
                              if row.get("field")}

    elif op == "clean_string":
        initial = []
        clean_fields = args.get("fields", {}) or {}
        if isinstance(clean_fields, list): clean_fields = {name: {"trim": True} for name in clean_fields}
        for name, opts in clean_fields.items():
            opts = opts if isinstance(opts, dict) else {"case": opts}
            initial.append({"field": name, "trim": opts.get("trim", True), "case": opts.get("case", opts.get("operation", "none")) or "none"})
        edited = st.data_editor(
            pd.DataFrame(initial, columns=["field", "trim", "case"]), key=f"{key}_clean_table",
            num_rows="dynamic", hide_index=True,
            column_config={
                "field": st.column_config.TextColumn("Field", required=True),
                "trim": st.column_config.CheckboxColumn("Trim"),
                "case": st.column_config.SelectboxColumn("Case", options=["none", "upper", "lower"]),
            }, alt="String cleanup rules by field",
        )
        updated["fields"] = {str(row["field"]): {"trim": bool(row.get("trim", True)), "case": row.get("case", "none")}
                              for row in _records(edited, ["field", "trim", "case"])
                              if row.get("field")}

    elif op == "union":
        existing = args.get("inputs", []) or []
        choices = list(dict.fromkeys([*_available_streams(config), *existing]))
        updated["inputs"] = st.multiselect("Streams to append", choices,
                                           default=[item for item in existing if item in choices],
                                           accept_new_options=True, key=f"{key}_union_inputs")

    elif op == "deduplicate":
        keys = args.get("keys", args.get("unique_by", [])) or []
        if isinstance(keys, str): keys = [keys]
        updated["keys"] = st.multiselect("Unique keys", _field_options(config, keys),
                                         default=[field for field in keys if field in _field_options(config, keys)],
                                         accept_new_options=True, key=f"{key}_unique_keys")
        sort = args.get("sort", args.get("sort_by", [])) or []
        if isinstance(sort, str): sort = [sort]
        sort_rows = []
        for item in sort:
            item = {"field": item} if isinstance(item, str) else item
            sort_rows.append({"field": item.get("field", ""), "order": str(item.get("order", item.get("direction", "asc"))).lower(),
                              "case_sensitive": item.get("case_sensitive", True)})
        st.caption("Sort rows from highest to lowest priority; the first row is kept for each unique key.")
        edited = st.data_editor(
            pd.DataFrame(sort_rows, columns=["field", "order", "case_sensitive"]), key=f"{key}_sort_table",
            num_rows="dynamic", hide_index=True,
            column_config={
                "field": st.column_config.TextColumn("Field", required=True),
                "order": st.column_config.SelectboxColumn("Order", options=["asc", "desc"]),
                "case_sensitive": st.column_config.CheckboxColumn("Case sensitive"),
            }, alt="Sort priority fields for deduplication",
        )
        updated["sort"] = [{"field": str(row["field"]), "order": str(row.get("order", "asc")),
                             "case_sensitive": bool(row.get("case_sensitive", True))}
                            for row in _records(edited, ["field", "order", "case_sensitive"])
                            if row.get("field")]
        updated["case_sensitive"] = bool(args.get("case_sensitive", True))

    elif op == "pad":
        old_fields = args.get("fields") or {}
        if not old_fields and args.get("field"):
            old_fields = {args["field"]: args}
        initial = [{"field": name, "side": opts.get("side", "left"), "char": opts.get("char", "0"), "width": opts.get("width", opts.get("length", 0))}
                   for name, opts in old_fields.items()]
        edited = st.data_editor(
            pd.DataFrame(initial, columns=["field", "side", "char", "width"]), key=f"{key}_pad_table",
            num_rows="dynamic", hide_index=True,
            column_config={
                "field": st.column_config.TextColumn("Field", required=True),
                "side": st.column_config.SelectboxColumn("Side", options=["left", "right"]),
                "char": st.column_config.TextColumn("Pad character", max_chars=1),
                "width": st.column_config.NumberColumn("Width", min_value=0, step=1, format="%d"),
            }, alt="Padding rules by field",
        )
        updated["fields"] = {str(row["field"]): {"side": row.get("side", "left"), "char": row.get("char", "0"), "width": int(row.get("width", 0) or 0)}
                              for row in _records(edited, ["field", "side", "char", "width"])
                              if row.get("field")}

    else:
        st.caption(f"No editable options are required for {op}.")

    return updated


def _step_form(step: dict[str, Any], config: dict[str, Any], key: str,
               allowed_ops: list[str] = STEP_OPERATORS) -> dict[str, Any] | None:
    old_name, old_op, old_args = _step_parts(step)
    op = st.selectbox("Operator", allowed_ops, index=allowed_ops.index(old_op) if old_op in allowed_ops else 0,
                      key=f"{key}_operator")
    with st.form(f"{key}_form", border=True):
        name = st.text_input("Step name", value=old_name, key=f"{key}_name")
        updated_args = _render_operator_form(op, old_args if op == old_op else {}, config, key)
        submitted = st.form_submit_button("Save step", type="primary")
    if not submitted:
        return None
    result = {"id": name.strip() or op, "op": op, **updated_args}
    for optional in ("select", "reorder"):
        if result.get(optional) is None: result.pop(optional, None)
    return result


def _source_mapping_rows(spec: dict[str, Any]) -> list[dict[str, Any]]:
    rows = []
    for name, mapping in (spec.get("columns") or {}).items():
        if isinstance(mapping, str): rows.append({"output_column": name, "json_path": mapping, "type": "string"})
        else: rows.append({"output_column": name, "json_path": mapping.get("path", ""), "type": mapping.get("type", "string")})
    return rows


def _render_source_detail(config: dict[str, Any], source_name: str) -> None:
    spec = config["sources"][source_name]
    st.subheader(source_name)
    current_connector = str(spec.get("connector", spec.get("type", "csv"))).lower()
    connector = st.selectbox("Connector", CONNECTORS,
                             index=CONNECTORS.index(current_connector) if current_connector in CONNECTORS else 0,
                             key=f"source_connector_{source_name}")
    with st.form(f"source_form_{source_name}", border=True):
        source_name_value = st.text_input("Source label", value=str(spec.get("source_name", source_name)), key=f"source_label_{source_name}")
        connection_names = list((config.get("connections") or {}).keys())
        updated = dict(spec)
        updated["connector"] = connector
        updated["source_name"] = source_name_value
        if connector in {"excel", "json", "csv"}:
            updated["path"] = st.text_input("File path", value=str(spec.get("path", "")), key=f"source_path_{source_name}")
        elif connector == "mongodb":
            updated["fallback_path"] = st.text_input("JSON fallback path", value=str(spec.get("fallback_path", "")), key=f"source_fallback_{source_name}")
            updated["database"] = st.text_input("MongoDB database", value=str(spec.get("database", "")), key=f"source_mongo_database_{source_name}")
            updated["collection"] = st.text_input("MongoDB collection", value=str(spec.get("collection", "")), key=f"source_mongo_collection_{source_name}")
            updated["uri"] = st.text_input("MongoDB URI", value=str(spec.get("uri", "mongodb://localhost:27017")), key=f"source_mongo_uri_{source_name}")
        if connector == "excel":
            updated["sheet_name"] = st.text_input("Sheet", value=str(spec.get("sheet_name", spec.get("sheet", "Sheet1"))), key=f"source_sheet_{source_name}")
        elif connector == "json":
            updated["records_path"] = st.text_input("Record path", value=str(spec.get("records_path", spec.get("record_path", "$[*]"))), key=f"source_record_path_{source_name}")
            mapping_rows = _source_mapping_rows(spec)
            mapping_editor = st.data_editor(
                pd.DataFrame(mapping_rows, columns=["output_column", "json_path", "type"]),
                key=f"source_json_columns_{source_name}", num_rows="dynamic", hide_index=True,
                column_config={
                    "output_column": st.column_config.TextColumn("Output column", required=True),
                    "json_path": st.column_config.TextColumn("JSONPath", required=True),
                    "type": st.column_config.SelectboxColumn("Type", options=["string", "integer", "float", "boolean"]),
                }, alt="JSONPath mappings from records into output columns",
            )
            updated["columns"] = {str(row["output_column"]): {"path": str(row["json_path"]), "type": str(row.get("type", "string"))}
                                   for row in _records(mapping_editor, ["output_column", "json_path", "type"])
                                   if row.get("output_column") and row.get("json_path")}
        elif connector in {"postgres", "mysql"}:
            if not connection_names:
                st.warning("Add a database connection in the raw YAML inspector before selecting a SQL source.")
                connection = str(spec.get("connection", ""))
            else:
                previous = str(spec.get("connection", connection_names[0]))
                connection = st.selectbox("Connection", connection_names,
                                          index=connection_names.index(previous) if previous in connection_names else 0,
                                          key=f"source_connection_{source_name}")
            updated["connection"] = connection
            updated["query"] = st.text_area("SQL query", value=str(spec.get("query", "SELECT * FROM table_name")),
                                             height=160, key=f"source_query_{source_name}")
        elif connector == "csv":
            updated["delimiter"] = st.text_input("Delimiter", value=str(spec.get("delimiter", ",")), key=f"source_delimiter_{source_name}")
        source_submitted = st.form_submit_button("Save source", type="primary")
    if source_submitted:
        config["sources"][source_name] = updated
        try:
            _save_config(config)
            st.success("Source settings saved")
            st.rerun()
        except Exception as exc:
            st.error(str(exc))

    st.markdown("#### Source transforms")
    branch_steps = spec.setdefault("steps", [])
    if branch_steps:
        branch_index = st.selectbox("Branch step", range(len(branch_steps)),
                                    format_func=lambda index: _step_label(branch_steps[index], index),
                                    key=f"branch_index_{source_name}")
        updated_step = _step_form(branch_steps[branch_index], config, f"branch_{source_name}_{branch_index}", SOURCE_STEP_OPERATORS)
        if updated_step is not None:
            branch_steps[branch_index] = updated_step
            try:
                _save_config(config)
                st.success("Branch step saved")
                st.rerun()
            except Exception as exc: st.error(str(exc))
        up_col, down_col, delete_col = st.columns(3, vertical_alignment="bottom")
        if up_col.button("Move up", key=f"branch_up_{source_name}", disabled=branch_index == 0):
            branch_steps[branch_index - 1], branch_steps[branch_index] = branch_steps[branch_index], branch_steps[branch_index - 1]
            _save_config(config); st.rerun()
        if down_col.button("Move down", key=f"branch_down_{source_name}", disabled=branch_index == len(branch_steps) - 1):
            branch_steps[branch_index + 1], branch_steps[branch_index] = branch_steps[branch_index], branch_steps[branch_index + 1]
            _save_config(config); st.rerun()
        if delete_col.button("Remove step", key=f"branch_delete_{source_name}"):
            branch_steps.pop(branch_index); _save_config(config); st.rerun()
    with st.form(f"add_branch_step_{source_name}", border=False):
        branch_op = st.selectbox("Add source transform", SOURCE_STEP_OPERATORS, key=f"branch_new_op_{source_name}")
        add_branch = st.form_submit_button("Add source step")
    if add_branch:
        branch_steps.append(_new_step(branch_op, len(branch_steps), config))
        _save_config(config); st.rerun()


def _rename_step_references(config: dict[str, Any], old_name: str, new_name: str) -> None:
    if not old_name or old_name == new_name: return
    for step in _all_steps(config):
        _, op, args = _step_parts(step)
        if op == "union" and isinstance(args.get("inputs"), list):
            args["inputs"] = [new_name if value == old_name else value for value in args["inputs"]]
            if "op" in step: step.update(args)
            else: step[op] = args
    for target in (config.get("targets") or {}).values():
        if target.get("input") == old_name: target["input"] = new_name


def _render_step_detail(config: dict[str, Any], index: int) -> None:
    steps = _all_steps(config)
    if index >= len(steps): return
    step = steps[index]
    old_name, _, _ = _step_parts(step)
    updated = _step_form(step, config, f"flow_{index}")
    if updated is not None:
        new_name = updated["id"]
        steps[index] = updated
        _set_flow_steps(config, steps)
        _rename_step_references(config, old_name, new_name)
        try:
            _save_config(config)
            st.success("Pipeline step saved")
            st.rerun()
        except Exception as exc: st.error(str(exc))
    up_col, down_col, delete_col = st.columns(3, vertical_alignment="bottom")
    if up_col.button("Move up", key=f"flow_up_{index}", disabled=index == 0):
        steps[index - 1], steps[index] = steps[index], steps[index - 1]
        _set_flow_steps(config, steps); _save_config(config); st.rerun()
    if down_col.button("Move down", key=f"flow_down_{index}", disabled=index == len(steps) - 1):
        steps[index + 1], steps[index] = steps[index], steps[index + 1]
        _set_flow_steps(config, steps); _save_config(config); st.rerun()
    if delete_col.button("Remove step", key=f"flow_delete_{index}"):
        removed_name, _, _ = _step_parts(steps.pop(index))
        for target in (config.get("targets") or {}).values():
            if target.get("input") == removed_name: target["input"] = "rows"
        _set_flow_steps(config, steps); _save_config(config); st.rerun()


def _render_target_detail(config: dict[str, Any], target_name: str) -> None:
    spec = config["targets"][target_name]
    st.subheader(target_name)
    current_connector = str(spec.get("connector", spec.get("type", "csv"))).lower()
    connector_options = ["csv", "json", "excel", "postgres", "mysql"]
    connector = st.selectbox("Connector", connector_options,
                             index=connector_options.index(current_connector) if current_connector in connector_options else 0,
                             key=f"target_connector_{target_name}")
    with st.form(f"target_form_{target_name}", border=True):
        updated = dict(spec)
        updated["connector"] = connector
        stream_options = _available_streams(config)
        current_input = str(spec.get("input", "rows"))
        if current_input not in stream_options: stream_options.append(current_input)
        updated["input"] = st.selectbox("Input stream", stream_options,
                                        index=stream_options.index(current_input), key=f"target_input_{target_name}")
        known = _field_options(config, spec.get("columns", []))
        updated["columns"] = st.multiselect("Columns", known,
                                            default=[column for column in spec.get("columns", []) if column in known],
                                            accept_new_options=True, key=f"target_columns_{target_name}")
        if connector in {"csv", "json", "excel"}:
            extension = "xlsx" if connector == "excel" else "json" if connector == "json" else "csv"
            updated["path"] = st.text_input("File path", value=str(spec.get("path", f"output/{target_name}.{extension}")), key=f"target_path_{target_name}")
            if connector == "excel":
                updated["sheet_name"] = st.text_input("Sheet", value=str(spec.get("sheet_name", "Sheet1")), key=f"target_sheet_{target_name}")
        else:
            connection_names = list((config.get("connections") or {}).keys())
            previous_connection = str(spec.get("connection", connection_names[0] if connection_names else ""))
            if connection_names:
                updated["connection"] = st.selectbox("Connection", connection_names,
                                                      index=connection_names.index(previous_connection) if previous_connection in connection_names else 0,
                                                      key=f"target_connection_{target_name}")
            else:
                st.warning("Add a database connection in the raw YAML inspector before selecting a SQL target.")
            table = spec.get("table", {})
            if isinstance(table, str): table = {"name": table, "schema": spec.get("schema", "")}
            table = table or {}
            updated["table"] = {
                "schema": st.text_input("Table schema", value=str(table.get("schema", spec.get("schema", "public"))), key=f"target_schema_{target_name}"),
                "name": st.text_input("Table name", value=str(table.get("name", target_name)), key=f"target_table_{target_name}"),
            }
        current_mode = str(spec.get("mode", spec.get("write_mode", "append")))
        mode_options = ["replace", "append", "upsert"] if connector in {"postgres", "mysql"} else ["replace", "append"]
        updated["mode"] = st.selectbox("Write mode", mode_options,
                                       index=mode_options.index(current_mode) if current_mode in mode_options else 1,
                                       key=f"target_mode_{target_name}")
        if updated["mode"] == "upsert":
            known_conflicts = _field_options(config, spec.get("conflict_keys", []))
            updated["conflict_keys"] = st.multiselect(
                "Conflict keys", known_conflicts, default=[key for key in spec.get("conflict_keys", []) if key in known_conflicts],
                accept_new_options=True, key=f"target_conflict_keys_{target_name}",
            )
        submitted = st.form_submit_button("Save target", type="primary")
    if submitted:
        config["targets"][target_name] = updated
        try:
            _save_config(config)
            st.success("Target settings saved")
            st.rerun()
        except Exception as exc: st.error(str(exc))


def _dot_quote(value: str) -> str:
    return json.dumps(str(value), ensure_ascii=False)


def _dot_id(prefix: str, value: str, index: int = 0) -> str:
    safe = re.sub(r"[^A-Za-z0-9_]", "_", str(value))
    return f"{prefix}_{safe}_{index}"


def _pipeline_dot(config: dict[str, Any]) -> str:
    theme = getattr(st.context, "theme", None)
    is_dark = getattr(theme, "type", "light") == "dark"
    edge_color = "gray65" if is_dark else "gray55"
    font_color = "gray85" if is_dark else "gray25"
    lines = [
        "digraph pipeline {",
        "  rankdir=LR;",
        '  graph [bgcolor="transparent", pad="0.16", nodesep="0.30", ranksep="0.55"];',
        f'  node [shape=box, style="rounded", color="{edge_color}", fontcolor="{font_color}", fontname="Inter", fontsize=10, margin="0.12,0.08"];',
        f'  edge [color="{edge_color}", arrowsize=0.65, penwidth=1.0];',
    ]
    sources = config.get("sources", {}) or {}
    stream_nodes: dict[str, str] = {}
    reject_origins: list[str] = []
    for index, (source, spec) in enumerate(sources.items()):
        node = _dot_id("source", source, index)
        connector = spec.get("connector", spec.get("type", "source"))
        lines.append(f"  {node} [label={_dot_quote(f'{source}\\n{connector}')}, shape=oval];")
        previous = node
        for step_index, step in enumerate(spec.get("steps", [])):
            name, op, _ = _step_parts(step)
            step_node = _dot_id(f"branch_{index}", name, step_index)
            lines.append(f"  {step_node} [label={_dot_quote(f'{name}\\n{op}')}, fontname=\"JetBrains Mono\"];")
            lines.append(f"  {previous} -> {step_node};")
            if op in {"filter", "cast_date"}: reject_origins.append(step_node)
            previous = step_node
        stream_nodes[source] = previous

    flow_steps = _all_steps(config)
    previous_flow: str | None = None
    if not flow_steps and len(sources) > 1:
        append_node = "implicit_append"
        lines.append(f"  {append_node} [label=\"Append streams\", shape=component];")
        for node in stream_nodes.values(): lines.append(f"  {node} -> {append_node};")
        previous_flow = append_node
        stream_nodes["rows"] = append_node
    elif not flow_steps and len(sources) == 1:
        previous_flow = next(iter(stream_nodes.values()))
        stream_nodes["rows"] = previous_flow

    for index, step in enumerate(flow_steps):
        name, op, args = _step_parts(step)
        node = _dot_id("flow", name, index)
        lines.append(f"  {node} [label={_dot_quote(f'{name}\\n{op}')}, fontname=\"JetBrains Mono\"];")
        if op in {"filter", "cast_date"}: reject_origins.append(node)
        if op == "union":
            inputs = args.get("inputs", list(sources))
            for input_name in inputs:
                source_node = stream_nodes.get(input_name)
                if source_node and source_node != node: lines.append(f"  {source_node} -> {node};")
        else:
            if previous_flow is None:
                if len(sources) > 1:
                    append_node = "implicit_append"
                    lines.append(f"  {append_node} [label=\"Append streams\", shape=component];")
                    for source_node in stream_nodes.values(): lines.append(f"  {source_node} -> {append_node};")
                    previous_flow = append_node
                elif stream_nodes:
                    previous_flow = next(iter(stream_nodes.values()))
            if previous_flow and previous_flow != node: lines.append(f"  {previous_flow} -> {node};")
        previous_flow = node
        stream_nodes[name] = node

    final_stream = previous_flow or (next(iter(stream_nodes.values())) if stream_nodes else None)
    rejects_node = "reject_stream"
    lines.append(f"  {rejects_node} [label=\"Rejected rows\", shape=diamond, style=\"dashed\"];")
    for origin in reject_origins:
        lines.append(f"  {origin} -> {rejects_node} [style=\"dashed\"];")
    targets = config.get("targets", {}) or {}
    if not targets:
        output_node = "clean_output"
        lines.append(f"  {output_node} [label=\"Clean output\", shape=folder];")
        if final_stream: lines.append(f"  {final_stream} -> {output_node};")
    for index, (target_name, target) in enumerate(targets.items()):
        node = _dot_id("target", target_name, index)
        input_name = target.get("input", "rows")
        reject_input = input_name in {"rejects", "rejected", "reject_stream"}
        lines.append(f"  {node} [label={_dot_quote(f'{target_name}\\n{target.get('connector', 'target')}')}, shape=folder];")
        input_node = rejects_node if reject_input else stream_nodes.get(input_name, final_stream)
        if input_node: lines.append(f"  {input_node} -> {node};")
    lines.append("}")
    return "\n".join(lines)


def _pipeline_title(config: dict[str, Any], path: str) -> str:
    metadata = config.get("pipeline", {}) or {}
    return str(metadata.get("name", metadata.get("id", Path(path).stem)))


def _update_flow_references(config: dict[str, Any], old: str, new: str) -> None:
    _rename_step_references(config, old, new)


def _render_builder() -> None:
    try:
        config = _config_from_editor()
    except Exception as exc:
        st.error(f"The active pipeline cannot be edited: {exc}", title="Pipeline validation error")
        return
    kind = st.segmented_control("Pipeline items", ["Sources", "Steps", "Targets"], default="Sources", key="builder_kind")
    left, right = st.columns([1, 2.6], gap="large")
    with left:
        st.markdown("#### Pipeline items")
        if kind == "Sources":
            items = list(config.get("sources", {}).keys())
            for name in items:
                if st.button(name, key=f"item_source_{name}", icon=":material/database:", width="stretch"):
                    st.session_state["selected_item"] = f"source:{name}"
            with st.form("add_source_form", border=False):
                new_name = st.text_input("Source name", placeholder="customers")
                new_connector = st.selectbox("Connector", CONNECTORS, key="new_source_connector")
                add_item = st.form_submit_button("Add source", icon=":material/add:", width="stretch")
            if add_item:
                source_id = re.sub(r"[^A-Za-z0-9_-]+", "_", new_name.strip()).strip("_")
                if not source_id: st.error("Enter a source name.")
                elif source_id in config["sources"]: st.error("That source already exists.")
                elif new_connector in {"postgres", "mysql"} and not config.get("connections"):
                    st.error("Add a database connection in the raw YAML inspector before creating a SQL source.")
                else:
                    ext = {"excel": "xlsx", "json": "json", "csv": "csv"}.get(new_connector)
                    if new_connector == "mongodb":
                        spec = {"connector": "mongodb", "fallback_path": f"data/{source_id}.json", "database": "", "collection": ""}
                    else:
                        spec = {"connector": new_connector, "path": f"data/{source_id}.{ext}"} if ext else {"connector": new_connector, "connection": next(iter(config.get("connections", {})), ""), "query": "SELECT * FROM table_name"}
                    config["sources"][source_id] = spec
                    _save_config(config)
                    st.session_state["selected_item"] = f"source:{source_id}"
                    st.rerun()

        elif kind == "Steps":
            items = _all_steps(config)
            for index, step in enumerate(items):
                name, _, _ = _step_parts(step)
                if st.button(_step_label(step, index), key=f"item_flow_{index}_{name}", icon=":material/transform:", width="stretch"):
                    st.session_state["selected_item"] = f"step:{index}"
            with st.form("add_step_form", border=False):
                new_op = st.selectbox("Operator", STEP_OPERATORS, key="new_flow_operator")
                add_item = st.form_submit_button("Add step", icon=":material/add:", width="stretch")
            if add_item:
                items.append(_new_step(new_op, len(items), config))
                _set_flow_steps(config, items)
                _save_config(config)
                st.session_state["selected_item"] = f"step:{len(items) - 1}"
                st.rerun()

        else:
            items = list(config.get("targets", {}).keys())
            for name in items:
                if st.button(name, key=f"item_target_{name}", icon=":material/output:", width="stretch"):
                    st.session_state["selected_item"] = f"target:{name}"
            with st.form("add_target_form", border=False):
                new_name = st.text_input("Target name", placeholder="clean_output")
                new_connector = st.selectbox("Connector", ["csv", "json", "excel", "postgres", "mysql"], key="new_target_connector")
                add_item = st.form_submit_button("Add target", icon=":material/add:", width="stretch")
            if add_item:
                target_id = re.sub(r"[^A-Za-z0-9_-]+", "_", new_name.strip()).strip("_")
                if not target_id: st.error("Enter a target name.")
                elif target_id in config["targets"]: st.error("That target already exists.")
                elif new_connector in {"postgres", "mysql"} and not config.get("connections"):
                    st.error("Add a database connection in the raw YAML inspector before creating a SQL target.")
                else:
                    ext = {"csv": "csv", "json": "json", "excel": "xlsx"}.get(new_connector)
                    target = {"connector": new_connector, "path": f"output/{target_id}.{ext}", "input": "rows"} if ext else {"connector": new_connector, "connection": next(iter(config.get("connections", {})), ""), "table": {"schema": "public", "name": target_id}, "input": "rows"}
                    config["targets"][target_id] = target
                    _save_config(config)
                    st.session_state["selected_item"] = f"target:{target_id}"
                    st.rerun()

    with right.container(border=True):
        selected = st.session_state.get("selected_item", "")
        if kind == "Sources":
            source_names = list(config.get("sources", {}))
            selected_name = selected.split(":", 1)[1] if selected.startswith("source:") else None
            if selected_name not in source_names:
                selected = f"source:{source_names[0]}" if source_names else ""
        elif kind == "Steps":
            steps = _all_steps(config)
            try: selected_index = int(selected.split(":", 1)[1]) if selected.startswith("step:") else -1
            except ValueError: selected_index = -1
            if not 0 <= selected_index < len(steps):
                selected = "step:0" if steps else ""
        else:
            target_names = list(config.get("targets", {}))
            selected_name = selected.split(":", 1)[1] if selected.startswith("target:") else None
            if selected_name not in target_names:
                selected = f"target:{target_names[0]}" if target_names else ""
        st.session_state["selected_item"] = selected
        if selected.startswith("source:") and selected.split(":", 1)[1] in config.get("sources", {}):
            source_name = selected.split(":", 1)[1]
            _render_source_detail(config, source_name)
            source_names = list(config["sources"])
            source_index = source_names.index(source_name)
            move_left, move_right, remove = st.columns(3, vertical_alignment="bottom")
            if move_left.button("Move source up", key=f"source_up_{source_name}", disabled=source_index == 0):
                source_names[source_index - 1], source_names[source_index] = source_names[source_index], source_names[source_index - 1]
                config["sources"] = {name: config["sources"][name] for name in source_names}
                _save_config(config); st.rerun()
            if move_right.button("Move source down", key=f"source_down_{source_name}", disabled=source_index == len(source_names) - 1):
                source_names[source_index + 1], source_names[source_index] = source_names[source_index], source_names[source_index + 1]
                config["sources"] = {name: config["sources"][name] for name in source_names}
                _save_config(config); st.rerun()
            if remove.button("Remove source", key=f"source_remove_{source_name}", disabled=len(source_names) <= 1):
                del config["sources"][source_name]
                for step in _all_steps(config):
                    _, op, args = _step_parts(step)
                    if op == "union":
                        args["inputs"] = [value for value in args.get("inputs", []) if value != source_name]
                        if "op" in step: step.update(args)
                        else: step[op] = args
                st.session_state["selected_item"] = ""
                _save_config(config); st.rerun()

        elif selected.startswith("step:"):
            index = int(selected.split(":", 1)[1])
            _render_step_detail(config, index)
        elif selected.startswith("target:") and selected.split(":", 1)[1] in config.get("targets", {}):
            target_name = selected.split(":", 1)[1]
            _render_target_detail(config, target_name)
            if st.button("Remove target", key=f"target_remove_{target_name}"):
                del config["targets"][target_name]
                _save_config(config); st.session_state["selected_item"] = ""; st.rerun()
        else:
            st.markdown("#### Choose an item")
            st.caption("Select a source, pipeline step, or target to edit its settings.")


def _render_ai_assistant() -> None:
    left, right = st.columns([1, 1.2], gap="large")
    with left:
        st.subheader("AI assistant")
        mode = st.segmented_control("Mode", ["Generate new", "Modify current"], default="Modify current", key="ai_mode")
        prompt = st.text_area("Request", placeholder="Describe the data flow, transformations, and output you need.", height=130, key="ai_prompt")
        schemas = st.text_area("Source schema notes", placeholder="Optional: fields and types from a sample source.", height=90, key="ai_schemas")
        with st.expander("Provider settings"):
            api_key = st.text_input("API key", value=os.getenv("MINI_ETL_AI_API_KEY", ""), type="password", key="ai_api_key")
            base_url = st.text_input("Base URL", value=os.getenv("MINI_ETL_AI_BASE_URL", ""), key="ai_base_url")
            model = st.text_input("Model", value=os.getenv("MINI_ETL_AI_MODEL", "gpt-4o-mini"), key="ai_model")
        if st.button("Generate proposal", type="primary", icon=":material/auto_awesome:", width="stretch", key="generate_proposal"):
            try:
                with st.spinner("Generating and validating the pipeline proposal"):
                    if mode == "Generate new":
                        candidate = generate_yaml(prompt, schemas, api_key=api_key or None,
                                                  base_url=base_url or None, model=model or None)
                    else:
                        candidate = edit_yaml(st.session_state["pipeline_yaml"], prompt,
                                              api_key=api_key or None, base_url=base_url or None,
                                              model=model or None)
                st.session_state["ai_candidate"] = candidate
                st.session_state["ui_error"] = ""
            except Exception as exc:
                st.session_state["ui_error"] = str(exc)
        if st.session_state.get("ui_error"):
            st.error(st.session_state["ui_error"], title="Assistant or pipeline error")

    with right.container(border=True):
        st.subheader("Proposal")
        candidate = st.session_state.get("ai_candidate", "")
        if not candidate:
            st.caption("The validated YAML diff and full preview will appear here.")
        else:
            current_lines = st.session_state["pipeline_yaml"].splitlines()
            candidate_lines = candidate.splitlines()
            diff = "\n".join(difflib.unified_diff(current_lines, candidate_lines,
                                                     fromfile="active pipeline", tofile="proposal", lineterm=""))
            diff_tab, yaml_tab = st.tabs(["Diff", "YAML preview"])
            with diff_tab:
                st.code(diff or "No changes", language="diff")
            with yaml_tab:
                st.code(candidate, language="yaml")
            if st.button("Apply changes", type="primary", icon=":material/check:", width="stretch", key="apply_ai_changes"):
                try:
                    proposed = yaml.safe_load(candidate)
                    validate_pipeline(proposed)
                    _save_config(proposed)
                    st.session_state["ai_candidate"] = ""
                    st.success("Proposal applied and saved")
                    st.rerun()
                except Exception as exc: st.error(str(exc), title="Could not apply proposal")


def _render_run_view() -> None:
    with st.container(horizontal=True, vertical_alignment="center"):
        do_dry = st.button("Dry run", type="primary", icon=":material/play_arrow:", key="dry_run")
        do_load = st.button("Load to target", icon=":material/database_upload:", key="load_targets",
                            help="Writes to the configured targets using their selected write modes.")
    if do_dry or do_load:
        started = time.perf_counter()
        try:
            runtime_config = load_pipeline(st.session_state["pipeline_path"])
            result = run_pipeline(runtime_config, dry_run=not do_load)
            elapsed = time.perf_counter() - started
            source_count = sum(metric["read"] for metric in result.metrics if metric["operator"] == "read")
            st.session_state["last_run"] = {
                "sources_read": source_count,
                "clean": serializable_rows(result.rows),
                "rejected": serializable_rows(result.rejected),
                "metrics": result.metrics,
                "duration": elapsed,
                "targets": result.targets,
                "loaded": do_load,
            }
            st.session_state["ui_error"] = ""
        except Exception as exc:
            st.session_state["ui_error"] = str(exc)
            st.session_state["last_run"] = {
                "sources_read": 0, "clean": [], "rejected": [], "metrics": [],
                "duration": time.perf_counter() - started, "targets": {}, "loaded": do_load,
            }
    if st.session_state.get("ui_error"):
        st.error(st.session_state["ui_error"], title="Pipeline run failed")
    summary = st.session_state.get("last_run")
    values = [
        ("Sources read", f"{summary['sources_read']:,}" if summary else "—"),
        ("Clean rows", f"{len(summary['clean']):,}" if summary else "—"),
        ("Rejected rows", f"{len(summary['rejected']):,}" if summary else "—"),
        ("Duration", f"{summary['duration']:.2f} s" if summary else "—"),
    ]
    cards = st.columns(4)
    for card, (label, value) in zip(cards, values):
        card.metric(label, value, border=True)
    if not summary:
        st.caption("Run a dry run to inspect clean output and rejected rows. Load writes to configured targets.")
        return
    if summary.get("loaded"):
        st.success(f"Load completed. Target row counts: {summary['targets']}")
    else:
        st.caption("Dry run completed without target writes." if not st.session_state.get("ui_error") else "No successful run result to display.")
    clean_rows = summary["clean"]
    reject_rows = summary["rejected"]
    clean_frame = pd.DataFrame(clean_rows) if clean_rows else pd.DataFrame(columns=CANONICAL_FIELDS[:-1])
    reject_frame = pd.DataFrame(reject_rows) if reject_rows else pd.DataFrame(columns=["source_name", "raw_data", "reason"])
    clean_col, reject_col = st.columns(2, gap="large")
    with clean_col:
        st.markdown(f"#### Clean output · {len(clean_frame):,}")
        st.dataframe(clean_frame, width="stretch", height=420, hide_index=True,
                     alt="Accepted rows after transformations and deduplication")
    with reject_col:
        st.markdown(f"#### Reject log · {len(reject_frame):,}")
        st.dataframe(reject_frame, width="stretch", height=420, hide_index=True,
                     alt="Rejected source rows with source, raw data, and reason")
    if summary.get("metrics"):
        with st.expander("Step metrics"):
            st.dataframe(pd.DataFrame(summary["metrics"]), width="stretch", hide_index=True,
                         alt="Rows read, written, and rejected at each pipeline step")
    if summary.get("targets"):
        st.caption(f"Target counts: {summary['targets']}")


# Session state and pipeline selection are initialized once per browser session.
files = _pipeline_files()
if "pipeline_path" not in st.session_state:
    default_path = Path(os.getenv("MINI_ETL_PIPELINE", str(DEFAULT_PIPELINE))).expanduser()
    if not default_path.is_absolute(): default_path = ROOT / default_path
    st.session_state["pipeline_path"] = str(default_path.resolve())
if "pipeline_selector" not in st.session_state:
    current = str(Path(st.session_state["pipeline_path"]).resolve())
    st.session_state["pipeline_selector"] = current if current in {str(path) for path in files} else (str(files[0]) if files else "")
if "pipeline_yaml" not in st.session_state:
    try:
        selected_path = st.session_state.get("pipeline_selector") or st.session_state["pipeline_path"]
        st.session_state["pipeline_yaml"] = _yaml_text(_raw_config(selected_path))
        st.session_state["pipeline_path"] = str(Path(selected_path).resolve())
    except Exception as exc:
        st.session_state["pipeline_yaml"] = "version: 1\nsources:\n  source_1:\n    connector: csv\n    path: data/source_1.csv\n"
        st.session_state["ui_error"] = str(exc)
st.session_state.setdefault("last_run", None)
st.session_state.setdefault("ai_candidate", "")
st.session_state.setdefault("selected_item", "")
st.session_state.setdefault("ui_notice", "")
st.session_state.setdefault("ui_error", "")

# Header and compact project picker.
header_col, badge_col = st.columns([1, 3], vertical_alignment="center")
header_col.title("Mini ETL")
try:
    active_config = _config_from_editor()
    pipeline_label = _pipeline_title(active_config, st.session_state["pipeline_path"])
except Exception:
    active_config = {"sources": {}, "steps": [], "targets": {}}
    pipeline_label = Path(st.session_state["pipeline_path"]).stem
badge_col.badge(pipeline_label, icon=":material/schema:")
with st.sidebar:
    st.subheader("Workspace")
    files = _pipeline_files()
    file_options = [str(path) for path in files]
    if file_options:
        selected_path = st.selectbox(
            "Active pipeline", file_options,
            index=file_options.index(st.session_state["pipeline_selector"]) if st.session_state["pipeline_selector"] in file_options else 0,
            format_func=lambda value: Path(value).stem,
            key="pipeline_selector", on_change=_load_selected_pipeline,
        )
        if selected_path != st.session_state["pipeline_path"]:
            _load_selected_pipeline()
    with st.form("new_pipeline_form", border=False):
        st.text_input("Pipeline name", placeholder="customer_import", key="new_pipeline_name")
        st.form_submit_button("New pipeline", icon=":material/add:", width="stretch", on_click=_create_pipeline)
    if st.session_state.get("ui_notice"):
        st.caption(st.session_state["ui_notice"])
    if st.session_state.get("ui_error") and not st.session_state.get("last_run"):
        st.error(st.session_state["ui_error"])

# Diagram stays visible above the editor and run views.
st.markdown("#### Pipeline flow")
st.graphviz_chart(_pipeline_dot(active_config), width="stretch", height="content",
                  alt="Pipeline diagram showing configured sources flowing through transforms to clean and reject targets")

builder_tab, ai_tab, run_tab = st.tabs(["Builder", "AI assistant", "Run & inspect"])
with builder_tab:
    _render_builder()
with ai_tab:
    _render_ai_assistant()
with run_tab:
    _render_run_view()

with st.expander("Inspect / edit raw YAML"):
    st.caption("Power-user view. Values are saved to the active pipeline file after validation; environment placeholders remain unexpanded.")
    raw_yaml = st.text_area("Pipeline YAML", st.session_state["pipeline_yaml"], height=420, key="raw_yaml_editor")
    if st.button("Validate and save raw YAML", key="save_raw_yaml", icon=":material/save:"):
        try:
            config = yaml.safe_load(raw_yaml)
            validate_pipeline(config)
            _save_config(config, sync_raw_editor=False)
            st.success("Raw YAML validated and saved")
            st.rerun()
        except Exception as exc: st.error(str(exc), title="Invalid pipeline YAML")
