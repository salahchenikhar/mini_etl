# mini_etl

`mini_etl` is a reusable, YAML-driven batch ETL runner with a CLI and Streamlit editor. It supports Excel, JSON/JSONPath, CSV, optional MongoDB (with JSON fallback), PostgreSQL, and MySQL sources and targets. SQL targets support `mode: upsert` with `conflict_keys`. Credentials and file paths can use `${ENV_VAR}`, `${ENV_VAR:-default}`, or `${ENV_VAR-default}` interpolation; keep secrets in the environment or an untracked `.env` file.

## Install and run

From the repository root (the directory containing `mini_etl/` and `pipelines/`):

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r mini_etl/requirements.txt
.venv/bin/python -m mini_etl.cli run pipelines/students.yaml --dry-run
.venv/bin/python -m mini_etl.cli run pipelines/students.yaml --load
.venv/bin/streamlit run mini_etl/gui.py
```

Dry runs never write to targets. Loads write the stream selected by each target's `input` setting. SQL source and target connections are declared in `connections` and reference environment-substituted connection properties.

## Deploy on Streamlit Community Cloud

Push the repository containing the `mini_etl/` directory, then create an app with `mini_etl/gui.py` as its main file. The dependency file is alongside the entrypoint at `mini_etl/requirements.txt`, which Community Cloud supports for apps in a subdirectory. Add provider settings under the app's **Secrets** settings, for example:

```toml
AI_API_KEY = "your-provider-key"
AI_BASE_URL = "https://your-provider.example/v1"
AI_MODEL = "your-model-name"
```

Never commit real credentials. Pipeline `${NAME}` substitutions are read from process environment variables (or a local `.env` file); this app does not automatically copy arbitrary Streamlit secrets into the process environment. Configure any database credentials through an environment-variable mechanism available to your deployment, or add explicit secret integration before using those substitutions.

The app does not provide its own login, and users who can access it can edit and run pipelines with the app's configured permissions. Restrict access to trusted users and use least-privilege database credentials. Pipeline YAML and file-based inputs/outputs live on the app's local filesystem; changes and generated files are not durable across redeployments or instance replacement. Store important pipeline definitions and data in version control or a durable external service, and use database/object-storage targets when persistent outputs are required.

## AI assistant

The AI assistant requires an OpenAI-compatible chat-completions endpoint. Set `AI_API_KEY` in Streamlit secrets or the environment; optionally set `AI_BASE_URL` and `AI_MODEL` for a compatible provider (the default model is `gpt-4o-mini`). Settings entered in the UI last only for the current session.

In the app, use **Test API connection** to request a specific response from the configured provider, then submit your actual question in the Ask chat box. A failed test can mean the endpoint did not forward the request to a model or the model did not follow the test instruction exactly. If Ask receives only an acknowledgement, check that `AI_MODEL` and `AI_BASE_URL` identify a model endpoint that forwards chat-completion requests; the test cannot guarantee a useful answer to every question.

The provider test disables SDK retries and limits connection setup to 10 seconds and network inactivity to 60 seconds. These are network timeouts, not a strict total-duration deadline; a timeout does not prove that the configured key or model is invalid. Check the endpoint and network/provider status, then try again. Normal Ask and pipeline-generation requests retain the SDK's default timeout and retry behavior.

For Google AI Studio keys, select **Google Gemini**, enter the key, and use the preset's `https://generativelanguage.googleapis.com/v1beta/openai/` base URL and `gemini-4-hydrogen` model, or another text model available to your account. This is the [OpenAI-compatible endpoint](https://ai.google.dev/gemini-api/docs/openai), not the separate native Interactions API. The Gemini connection test requests low reasoning effort and allows up to 4096 output tokens to accommodate thinking; usage may be billable. A token-limit failure or an empty response may still require trying another model or checking account access.

GitHub Copilot's [SDK](https://docs.github.com/en/copilot/how-tos/copilot-sdk) uses Copilot CLI and is not directly supported by this application. A Copilot subscription or token alone does not configure an OpenAI-compatible endpoint: use a compatible chat-completions gateway if you have one, with its documented base URL, model, and credentials. The GitHub Copilot local proxy preset does not install or run a proxy; its URL and model are examples. Do not share API keys when seeking help. GitHub Models was a separate service and [has been retired](https://docs.github.com/en/github-models).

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
