# Data Engineering and ETL Projects

This repository contains several data-engineering and ETL projects. One of them, [`mini_etl`](mini_etl/), is a YAML-driven batch ETL runner with a command-line interface and a Streamlit editor. It supports file-based sources and targets, optional MongoDB, and PostgreSQL/MySQL integrations.

## Get started with Mini ETL

From the repository root:

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r mini_etl/requirements.txt
.venv/bin/python -m mini_etl.cli --help
.venv/bin/streamlit run mini_etl/gui.py
```

To try the included student workflow, see [`pipelines/students.yaml`](pipelines/students.yaml). It uses bundled Excel/JSON fixtures and expects PostgreSQL on port 5433 and MySQL on port 3306; see the detailed guide before running it. Dry runs do not write to targets.

For supported connectors, pipeline configuration, AI provider setup, and deployment instructions, read the [Mini ETL README](mini_etl/README.md).

## Credentials and deployment

Never commit API keys, database passwords, or other credentials. For local development, create a root `.env` file if needed; it is ignored by Git and is not included in this repository. Configure deployment secrets through the deployment platform and review the Mini ETL guide's Streamlit warnings before publishing: the app has no built-in authentication, and its local files are not durable storage.