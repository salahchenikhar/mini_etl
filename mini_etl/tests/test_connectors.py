import json
import tempfile
import unittest
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text

from mini_etl.connectors import _write_upsert, read_source


class UpsertTests(unittest.TestCase):
    def test_upsert_updates_conflicts_without_duplicate_rows(self):
        engine = create_engine("sqlite+pysqlite:///:memory:")
        try:
            with engine.begin() as connection:
                connection.execute(text("CREATE TABLE students (student_id TEXT PRIMARY KEY, name TEXT NOT NULL)"))
                initial = pd.DataFrame([{"student_id": "S1", "name": "Ada"}])
                _write_upsert(connection, "postgresql", None, "students", initial, ["student_id"], 100)
                update = pd.DataFrame([
                    {"student_id": "S1", "name": "Ada Lovelace"},
                    {"student_id": "S2", "name": "Grace Hopper"},
                ])
                _write_upsert(connection, "postgresql", None, "students", update, ["student_id"], 100)
                rows = connection.execute(text("SELECT student_id, name FROM students ORDER BY student_id")).all()
            self.assertEqual(rows, [("S1", "Ada Lovelace"), ("S2", "Grace Hopper")])
        finally:
            engine.dispose()

    def test_mongodb_connector_uses_json_fallback(self):
        with tempfile.TemporaryDirectory() as directory:
            fixture = Path(directory) / "fixture.json"
            fixture.write_text(json.dumps([{"id": "S1"}]), encoding="utf-8")
            rows = read_source("mongo_fixture", {
                "connector": "mongodb",
                "database": "sample",
                "collection": "records",
                "server_selection_timeout_ms": 10,
                "fallback_path": str(fixture),
                "records_path": "$[*]",
            })
        self.assertEqual(rows[0]["id"], "S1")


if __name__ == "__main__":
    unittest.main()
