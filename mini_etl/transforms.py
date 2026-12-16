"""Dataset-agnostic ETL operators and a deliberately small safe expression evaluator."""
from __future__ import annotations

import ast
import json
import operator
import re
from datetime import date, datetime
from typing import Any, Iterable


class TransformError(ValueError):
    """Invalid operator configuration or an unhandled row-level error."""


def _expr_value(node: ast.AST, row: dict[str, Any]) -> Any:
    binary = {ast.Add: operator.add, ast.Sub: operator.sub, ast.Mult: operator.mul,
              ast.Div: operator.truediv, ast.Mod: operator.mod}
    compare = {ast.Eq: operator.eq, ast.NotEq: operator.ne, ast.Lt: operator.lt,
               ast.LtE: operator.le, ast.Gt: operator.gt, ast.GtE: operator.ge}
    if isinstance(node, ast.Constant):
        return node.value
    if isinstance(node, ast.Name):
        if node.id in row:
            return row[node.id]
        if node.id in {"True", "False", "None"}:
            return {"True": True, "False": False, "None": None}[node.id]
        raise TransformError(f"Unknown expression field {node.id!r}")
    if isinstance(node, (ast.List, ast.Tuple)):
        values = [_expr_value(item, row) for item in node.elts]
        return values if isinstance(node, ast.List) else tuple(values)
    if isinstance(node, ast.BinOp) and type(node.op) in binary:
        return binary[type(node.op)](_expr_value(node.left, row), _expr_value(node.right, row))
    if isinstance(node, ast.UnaryOp):
        value = _expr_value(node.operand, row)
        if isinstance(node.op, ast.USub): return -value
        if isinstance(node.op, ast.UAdd): return +value
        if isinstance(node.op, ast.Not): return not value
    if isinstance(node, ast.BoolOp):
        values = [_expr_value(item, row) for item in node.values]
        return all(values) if isinstance(node.op, ast.And) else any(values)
    if isinstance(node, ast.Compare):
        left = _expr_value(node.left, row)
        for op, comparator in zip(node.ops, node.comparators):
            right = _expr_value(comparator, row)
            if type(op) not in compare or not compare[type(op)](left, right):
                return False
            left = right
        return True
    if isinstance(node, ast.IfExp):
        return _expr_value(node.body if _expr_value(node.test, row) else node.orelse, row)
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
        name = node.func.id
        args = [_expr_value(arg, row) for arg in node.args]
        functions = {
            "concat": lambda *values: "".join("" if v is None else str(v) for v in values),
            "text": lambda value, fmt="": _format_text(value, fmt),
            "value": lambda value: int(value) if re.fullmatch(r"[+-]?\d+", str(value).strip()) else float(value),
            "length": lambda value: len("" if value is None else str(value)),
            "right": lambda value, count: str(value)[-int(count):],
            "left": lambda value, count: str(value)[:int(count)],
            "upper": lambda value: None if value is None else str(value).upper(),
            "lower": lambda value: None if value is None else str(value).lower(),
            "trim": lambda value: None if value is None else str(value).strip(),
            "coalesce": lambda *values: next((v for v in values if v is not None), None),
            "str": lambda value: "" if value is None else str(value),
            "int": lambda value: int(value),
            "float": lambda value: float(value),
        }
        if name not in functions:
            raise TransformError(f"Unsupported expression function {name!r}")
        return functions[name](*args)
    raise TransformError(f"Unsupported expression syntax: {type(node).__name__}")


def _format_text(value: Any, fmt: str = "") -> str:
    if value is None:
        return ""
    if not fmt:
        return str(value)
    if fmt.endswith("d") and isinstance(value, (int, float)):
        value = int(value)
    return format(value, fmt)


def evaluate(expression: Any, row: dict[str, Any]) -> Any:
    """Evaluate a literal, $field reference, or safe Python-like expression."""
    if not isinstance(expression, str):
        if isinstance(expression, dict) and "expr" in expression:
            expression = expression["expr"]
        else:
            return expression
    text = expression.strip()
    if text.startswith("$") and re.fullmatch(r"\$[A-Za-z_][A-Za-z0-9_]*", text):
        key = text[1:]
        if key not in row:
            raise TransformError(f"Expression references missing field {key!r}")
        return row[key]
    text = re.sub(r"\$([A-Za-z_][A-Za-z0-9_]*)", r"\1", text)
    try:
        tree = ast.parse(text, mode="eval")
    except SyntaxError as exc:
        raise TransformError(f"Invalid expression {expression!r}: {exc.msg}") from exc
    return _expr_value(tree.body, row)


def _date_format(fmt: str) -> str:
    # Accept both strptime directives and common Hop/Java date masks.
    if "%" in fmt:
        return fmt
    replacements = [("yyyy", "%Y"), ("yyy", "%Y"), ("yy", "%y"),
                    ("MM", "%m"), ("dd", "%d"), ("HH", "%H"),
                    ("mm", "%M"), ("ss", "%S")]
    result = fmt
    for old, new in replacements:
        result = result.replace(old, new)
    return result


def parse_date(value: Any, fmt: str) -> date:
    if isinstance(value, datetime): return value.date()
    if isinstance(value, date): return value
    if value is None: raise ValueError("date value is null")
    raw = str(value)
    pattern = _date_format(fmt)
    parsed = datetime.strptime(raw, pattern)
    if parsed.strftime(pattern) != raw:
        raise ValueError(f"{raw!r} does not match the exact date format {fmt!r}")
    return parsed.date()


def _resolve_config_value(value: Any, row: dict[str, Any]) -> Any:
    if not isinstance(value, str):
        return value
    stripped = value.strip()
    if stripped.startswith("$") or any(stripped.startswith(name + "(") for name in ("concat", "text", "value", "length", "right", "left", "upper", "lower", "trim", "coalesce")):
        return evaluate(value, row)
    return value


def _reject(row: dict[str, Any], reason: str, source_name: str | None = None,
            raw_data: Any = None) -> dict[str, str]:
    return {"source_name": str(source_name or row.get("source_name") or row.get("_source_name") or "unknown"),
            "raw_data": str(raw_data if raw_data is not None else json.dumps(row, default=str, ensure_ascii=False)),
            "reason": str(reason)}


def select_rename(rows: Iterable[dict[str, Any]], config: dict[str, Any]) -> list[dict[str, Any]]:
    result = []
    rename = config.get("rename", {}) or {}
    for original in rows:
        row = dict(original)
        for old, new in rename.items():
            if old in row:
                row[new] = row.pop(old)
        for field in config.get("drop", []) or []:
            row.pop(field, None)
        selected = config.get("select", config.get("columns"))
        if selected:
            if isinstance(selected, dict):
                selected = list(selected)
            row = {field: row.get(field) for field in selected}
        order = config.get("reorder", config.get("order"))
        if order:
            row = {field: row.get(field) for field in order if field in row} | {k: v for k, v in row.items() if k not in order}
        result.append(row)
    return result


def pad(rows: Iterable[dict[str, Any]], config: dict[str, Any]) -> list[dict[str, Any]]:
    result = [dict(row) for row in rows]
    fields = config.get("fields") or {config.get("field"): config}
    for row in result:
        for field, options in fields.items():
            if not field: continue
            options = options if isinstance(options, dict) else {"width": options}
            value = row.get(field)
            if value is None: continue
            width = int(options.get("width", options.get("length", 0)))
            char = str(options.get("char", " "))
            side = options.get("side", "left").lower()
            if len(char) != 1: raise TransformError("pad char must be exactly one character")
            if isinstance(value, float) and value.is_integer(): value = int(value)
            value = str(value)
            row[field] = value.rjust(width, char) if side == "left" else value.ljust(width, char)
    return result


def slice_rows(rows: Iterable[dict[str, Any]], config: dict[str, Any]) -> list[dict[str, Any]]:
    result = []
    field = config.get("field", config.get("input"))
    outputs = config.get("outputs")
    for original in rows:
        row = dict(original)
        if outputs:
            source = config.get("field", config.get("input_field", field))
            value = row.get(source)
            for name, bounds in outputs.items():
                row[name] = None if value is None else str(value)[int(bounds.get("start", 0)):bounds.get("end")]
        else:
            start, end = int(config.get("start", 0)), config.get("end")
            row[config.get("output", field)] = None if row.get(field) is None else str(row[field])[start:int(end) if end is not None else None]
        result.append(row)
    return result


def formula(rows: Iterable[dict[str, Any]], config: dict[str, Any]) -> list[dict[str, Any]]:
    columns = config.get("columns", config.get("fields", {}))
    output = []
    for original in rows:
        row = dict(original)
        for name, expression in columns.items():
            row[name] = evaluate(expression, row)
        output.append(row)
    return output


def cast_date(rows: Iterable[dict[str, Any]], config: dict[str, Any], source_name: str | None = None):
    field = config.get("field")
    fmt = config.get("format", "%Y-%m-%d")
    output, rejects = [], []
    for original in rows:
        row = dict(original)
        try:
            row[field] = parse_date(row.get(field), fmt)
            output.append(row)
        except (ValueError, TypeError, OverflowError) as exc:
            route = config.get("on_error", config.get("error_route", "reject"))
            if route in (False, "fail", None):
                raise TransformError(f"Cannot parse {field!r} as {fmt!r}: {exc}") from exc
            reject_spec = config.get("reject", {}) or {}
            reason_expr = reject_spec.get("reason")
            if reason_expr is not None:
                reason = _resolve_config_value(reason_expr, row)
            else:
                reason = f"Invalid {field}: {row.get(field)}"
            raw_expr = reject_spec.get("raw_data")
            raw_data = _resolve_config_value(raw_expr, row) if raw_expr is not None else None
            rejected_source = _resolve_config_value(reject_spec.get("source_name"), row) if reject_spec.get("source_name") else source_name
            rejects.append(_reject(row, str(reason), str(rejected_source) if rejected_source else None, raw_data))
    return output, rejects


def add_constants(rows: Iterable[dict[str, Any]], config: dict[str, Any]) -> list[dict[str, Any]]:
    constants = config.get("values", config.get("constants", config))
    return [{**row, **constants} for row in rows]


def filter_rows(rows: Iterable[dict[str, Any]], config: dict[str, Any], source_name: str | None = None):
    condition = config.get("condition", config.get("where", config.get("expression")))
    accepted, rejected = [], []
    reject_spec = config.get("reject", {}) or {}
    for original in rows:
        row = dict(original)
        try:
            ok = bool(evaluate(condition, row))
        except (TransformError, TypeError, ValueError, ArithmeticError) as exc:
            if config.get("on_error", "reject") == "fail":
                raise TransformError(f"Filter evaluation failed: {exc}") from exc
            ok = False
            failure = f"Filter evaluation error: {exc}"
        else:
            failure = reject_spec.get("reason", config.get("reason", "row did not match filter"))
            if isinstance(failure, str):
                if re.match(r"^(concat|text|value|length|right|left|upper|lower|trim|coalesce)\(", failure.strip()):
                    failure = evaluate(failure, row)
                else:
                    try: failure = failure.format(**row)
                    except (KeyError, ValueError): pass
        if ok:
            accepted.append(row)
        else:
            source = _resolve_config_value(reject_spec.get("source_name", "$source_name"), row) if reject_spec.get("source_name") else source_name
            raw = reject_spec.get("raw_data")
            if raw is not None:
                raw = _resolve_config_value(raw, row)
            rejected.append(_reject(row, str(failure), source, raw))
    return accepted, rejected


def clean_string(rows: Iterable[dict[str, Any]], config: dict[str, Any]) -> list[dict[str, Any]]:
    fields = config.get("fields", {})
    if isinstance(fields, list): fields = {field: {"trim": True} for field in fields}
    default = {key: config[key] for key in ("trim", "case", "operation") if key in config}
    result = []
    for original in rows:
        row = dict(original)
        for field, raw_options in fields.items():
            options = {**default, **(raw_options if isinstance(raw_options, dict) else {"case": raw_options})}
            value = row.get(field)
            if value is None: continue
            value = str(value)
            if options.get("trim", True): value = value.strip()
            case = options.get("case", options.get("operation", ""))
            if case == "upper": value = value.upper()
            elif case == "lower": value = value.lower()
            row[field] = value
        result.append(row)
    return result


def union(streams: Iterable[Iterable[dict[str, Any]]]) -> list[dict[str, Any]]:
    return [dict(row) for stream in streams for row in stream]


def deduplicate(rows: Iterable[dict[str, Any]], config: dict[str, Any]) -> list[dict[str, Any]]:
    keys = config.get("keys", config.get("unique_by", []))
    if isinstance(keys, str): keys = [keys]
    sort_by = config.get("sort", config.get("sort_by", []))
    if isinstance(sort_by, str): sort_by = [{"field": sort_by}]
    sort_by = [{"field": key} if isinstance(key, str) else key for key in sort_by]
    case_sensitive = config.get("case_sensitive", True)
    def keyval(value: Any, spec: dict[str, Any]):
        if value is None: return (0, "")
        if isinstance(value, str) and not spec.get("case_sensitive", case_sensitive): value = value.casefold()
        return (1, value)
    ordered = list(rows)
    for spec in reversed(sort_by):
        field = spec["field"]
        reverse = str(spec.get("order", spec.get("direction", "asc"))).lower() in {"desc", "descending"}
        ordered.sort(key=lambda row: keyval(row.get(field), spec), reverse=reverse)
    seen, output = set(), []
    for row in ordered:
        identity = tuple(row.get(field) for field in keys)
        if identity not in seen:
            seen.add(identity)
            output.append(dict(row))
    return output


def replace_text(rows: Iterable[dict[str, Any]], config: dict[str, Any]) -> list[dict[str, Any]]:
    """Apply literal/regex replacements to selected fields, optionally normalizing decimal commas."""
    fields = config.get("fields", {}) or {}
    result = []
    for original in rows:
        row = dict(original)
        for field, raw_rules in fields.items():
            if field not in row or row[field] is None:
                continue
            options = raw_rules if isinstance(raw_rules, dict) else {"replace": raw_rules}
            value = str(row[field])
            rules = options.get("replacements", options.get("rules", []))
            if "old" in options or "find" in options:
                rules = [*rules, {"old": options.get("old", options.get("find")),
                                  "new": options.get("new", options.get("replace", "")),
                                  "regex": options.get("regex", False)}]
            for rule in rules:
                if isinstance(rule, (list, tuple)) and len(rule) == 2:
                    old, new = rule
                    regex = False
                else:
                    old = rule.get("old", rule.get("find", ""))
                    new = rule.get("new", rule.get("replace", ""))
                    regex = bool(rule.get("regex", False))
                value = re.sub(str(old), str(new), value) if regex else value.replace(str(old), str(new))
            if options.get("decimal_comma") or config.get("decimal_comma"):
                value = re.sub(r"(?<=\d),(?=\d)", ".", value)
            row[field] = value
        result.append(row)
    return result


def explode(rows: Iterable[dict[str, Any]], config: dict[str, Any]) -> list[dict[str, Any]]:
    """Flatten nested arrays along a path such as ``staff[].modules[]``."""
    path = str(config.get("path", config.get("field", "")))
    if not path:
        raise TransformError("explode requires a path")
    parts = path.split(".")
    result: list[dict[str, Any]] = []

    def descend(value: Any, index: int, accumulated: dict[str, Any]) -> None:
        if index >= len(parts):
            if isinstance(value, dict):
                result.append({**accumulated, **value})
            else:
                result.append({**accumulated, config.get("output", "value"): value})
            return
        token = parts[index]
        is_array = token.endswith("[]")
        field = token[:-2] if is_array else token
        child = value.get(field) if isinstance(value, dict) else None
        if is_array:
            if not isinstance(child, list):
                return
            for item in child:
                inherited = dict(accumulated)
                if isinstance(item, dict):
                    inherited.update({key: val for key, val in item.items() if key != field})
                else:
                    inherited[field] = item
                descend(item, index + 1, inherited)
        else:
            if index == len(parts) - 1:
                if isinstance(child, dict):
                    result.append({**accumulated, **child})
                elif child is not None:
                    result.append({**accumulated, field: child})
            else:
                descend(child, index + 1, accumulated)

    for original in rows:
        row = dict(original)
        descend(row, 0, {key: value for key, value in row.items() if key != parts[0].removesuffix("[]")})
    return result


def lookup(rows: Iterable[dict[str, Any]], config: dict[str, Any]):
    """Resolve one or more natural keys against supplied dimension rows."""
    joins = config.get("lookups")
    if joins is None:
        joins = [config]
    output = [dict(row) for row in rows]
    rejected: list[dict[str, str]] = []
    for join in joins:
        dimension_rows = join.get("rows", [])
        input_key = join.get("input_keys", join.get("input_key", join.get("key")))
        lookup_key = join.get("lookup_keys", join.get("lookup_key", input_key))
        output_key = join.get("output_key", join.get("as"))
        dimension_value = join.get("value_column", join.get("dimension_key", output_key))
        input_keys = [input_key] if isinstance(input_key, str) else list(input_key or [])
        lookup_keys = [lookup_key] if isinstance(lookup_key, str) else list(lookup_key or [])
        if not input_keys or not lookup_keys or not output_key or not dimension_value or len(input_keys) != len(lookup_keys):
            raise TransformError("lookup requires matching input_key(s), lookup_key(s), and output_key/value_column")
        index = {tuple(item.get(key) for key in lookup_keys): item.get(dimension_value) for item in dimension_rows}
        accepted = []
        for row in output:
            identity = tuple(row.get(key) for key in input_keys)
            value = index.get(identity)
            if value is None:
                if join.get("required", config.get("required", True)):
                    shown = {key: row.get(key) for key in input_keys}
                    rejected.append(_reject(row, str(join.get("reason", f"No dimension match for {shown}"))))
                    continue
            else:
                row[output_key] = value
            accepted.append(row)
        output = accepted
    return output, rejected


OPERATORS = {"select_rename", "pad", "slice", "formula", "cast_date", "add_constants",
             "filter", "clean_string", "replace_text", "explode", "lookup", "union", "deduplicate"}
