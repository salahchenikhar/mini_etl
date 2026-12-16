"""OpenAI-compatible YAML copilot with conservative pipeline validation."""
from __future__ import annotations

import os
from typing import Any

import yaml
from openai import OpenAI

from .engine import validate_pipeline


class AssistantError(RuntimeError):
    """AI request or generated pipeline validation failed."""


def _client(api_key: str | None = None, base_url: str | None = None) -> OpenAI:
    endpoint = base_url or os.getenv("MINI_ETL_AI_BASE_URL") or None
    key = api_key or os.getenv("MINI_ETL_AI_API_KEY") or os.getenv("OPENAI_API_KEY")
    # Ollama's OpenAI-compatible endpoint accepts a placeholder API key.
    if not key and endpoint and ("localhost" in endpoint or "127.0.0.1" in endpoint):
        key = "ollama"
    if not key:
        raise AssistantError("Set MINI_ETL_AI_API_KEY (or OPENAI_API_KEY) to use the AI copilot")
    return OpenAI(api_key=key, base_url=endpoint)


def _validate_yaml(content: str) -> str:
    try:
        config = yaml.safe_load(content)
    except yaml.YAMLError as exc:
        raise AssistantError(f"The assistant returned invalid YAML: {exc}") from exc
    try:
        validate_pipeline(config)
    except Exception as exc:
        raise AssistantError(f"The assistant returned an invalid mini_etl pipeline: {exc}") from exc
    return yaml.safe_dump(config, sort_keys=False, allow_unicode=True, width=1000)


def generate_yaml(prompt: str, sample_schemas: str | dict[str, Any] | None = None,
                  *, api_key: str | None = None, base_url: str | None = None,
                  model: str | None = None) -> str:
    if not prompt.strip():
        raise AssistantError("Enter a description of the pipeline to generate")
    schemas = sample_schemas if isinstance(sample_schemas, str) else yaml.safe_dump(sample_schemas or {}, sort_keys=False)
    response = _client(api_key, base_url).chat.completions.create(
        model=model or os.getenv("MINI_ETL_AI_MODEL", "gpt-4o-mini"),
        temperature=0.1,
        messages=[
            {"role": "system", "content": (
                "Generate only a complete YAML document for mini_etl version 1. "
                "Required root keys are version: 1 and sources: mapping. Sources use connector excel/json/csv/postgres/mysql; "
                "optional root keys are connections, steps, pipeline, targets. Steps use one of select_rename, pad, slice, "
                "formula, cast_date, add_constants, filter, clean_string, union, deduplicate. Formula expressions use safe "
                "Python-like arithmetic/comparison and allowed functions concat, text, value, length, right, left, upper, lower, trim, coalesce. "
                "Never invent credentials; use ${ENV_VAR} placeholders. Do not include markdown fences."
            )},
            {"role": "user", "content": f"Request:\n{prompt}\n\nSample source schemas (if provided):\n{schemas}"},
        ],
    )
    content = (response.choices[0].message.content or "").strip()
    if content.startswith("```"):
        content = content.strip("`").removeprefix("yaml").strip()
    return _validate_yaml(content)


def edit_yaml(existing_yaml: str, instruction: str, *, api_key: str | None = None,
              base_url: str | None = None, model: str | None = None) -> str:
    if not instruction.strip():
        raise AssistantError("Enter the change you want to make")
    _validate_yaml(existing_yaml)
    response = _client(api_key, base_url).chat.completions.create(
        model=model or os.getenv("MINI_ETL_AI_MODEL", "gpt-4o-mini"),
        temperature=0.1,
        messages=[
            {"role": "system", "content": (
                "Edit the supplied mini_etl YAML pipeline according to the user's instruction. "
                "Return the entire valid YAML document only, without markdown fences or explanation. "
                "Preserve unrelated configuration and never add literal credentials."
            )},
            {"role": "user", "content": f"Current YAML:\n{existing_yaml}\n\nRequested changes:\n{instruction}"},
        ],
    )
    content = (response.choices[0].message.content or "").strip()
    if content.startswith("```"):
        content = content.strip("`").removeprefix("yaml").strip()
    return _validate_yaml(content)
