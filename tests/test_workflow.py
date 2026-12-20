"""End-to-end API workflow on the in-memory D1 stand-ins: upload, parse, query, and delete."""

import unittest
from pathlib import Path
from unittest import mock

from fastapi.testclient import TestClient

import fixtures
import main
from lib.database import connect, megabase
from parsers import orchestrator
from parsers.llm import LlmEngine
from routes import logs

SAMPLES = Path(__file__).resolve().parents[1] / "samples"


def run_now(process_id, group_id, file_inputs_json=None, file_ids_json=None):
    orchestrator.run_parse_job(process_id, group_id, file_inputs_json, file_ids_json)


class OfflinePreprocessor(orchestrator.LogPreprocessorService):
    """The preprocessor without its LLM classification, so tests never call OpenRouter."""

    def __init__(self, *args, **kwargs):
        kwargs["use_llm"] = False
        super().__init__(*args, **kwargs)


class WorkflowTest(unittest.TestCase):
    def setUp(self):
        fixtures.reset()
        patches = [
            mock.patch.object(logs, "enqueue_process", run_now),
            mock.patch.object(
                orchestrator, "LogPreprocessorService", OfflinePreprocessor
            ),
            mock.patch.object(
                LlmEngine, "discover_schema_from_records", return_value=None
            ),
        ]
        for patch in patches:
            patch.start()
            self.addCleanup(patch.stop)
        self.client = TestClient(main.app)
        self.client.__enter__()
        self.addCleanup(self.client.__exit__, None, None, None)
        self.addCleanup(fixtures.reset)

    def sign_in(self):
        credentials = {"email": "analyst@example.com", "password": "correct horse"}
        response = self.client.post("/auth/register", json=credentials)
        self.assertEqual(response.status_code, 201, response.text)
        response = self.client.post("/auth/login", json=credentials)
        self.assertEqual(response.status_code, 200, response.text)
        token = response.json()["access_token"]
        self.client.headers["Authorization"] = f"Bearer {token}"

    def test_upload_parse_query_and_delete(self):
        self.sign_in()
        response = self.client.post("/logs", json={"name": "Fab 7"})
        self.assertEqual(response.status_code, 201, response.text)
        group_id = response.json()["id"]

        sample = SAMPLES / "chamber_sensors.csv"
        response = self.client.post(
            f"/logs/{group_id}/files/upload",
            files=[("files", (sample.name, sample.read_bytes(), "text/csv"))],
        )
        self.assertEqual(response.status_code, 202, response.text)
        upload = response.json()
        file_id = upload["files"][0]["id"]
        process_id = upload["process_ids"][0]

        process = self.client.get(f"/logs/{group_id}/processes/{process_id}").json()
        self.assertEqual(process["status"], "completed", process)

        tables = (
            connect()
            .execute('SELECT "table" FROM log_tables WHERE group_id=?', (group_id,))
            .all()
        )
        self.assertTrue(tables)
        table = tables[0].table
        registered = megabase().execute(
            "SELECT table_name FROM tables WHERE table_name=?", (table,)
        )
        self.assertIsNotNone(registered.first())

        stats = self.client.get(f"/logs/{group_id}/stats").json()
        self.assertEqual(stats["file_count"], 1)
        self.assertGreater(stats["total_rows"], 0)

        response = self.client.post(
            f"/logs/{group_id}/query",
            json={"sql": f'SELECT COUNT(*) AS total FROM "{table}"'},
        )
        result = response.json()
        self.assertEqual(result["status"], "ok", result)
        self.assertEqual(result["columns"], ["total"])
        self.assertEqual(result["rows"][0][0], stats["total_rows"])

        # Parsed tables are the only thing a query can reach.
        response = self.client.post(
            f"/logs/{group_id}/query", json={"sql": "SELECT * FROM users"}
        )
        self.assertEqual(response.json()["status"], "error")

        response = self.client.get(f"/logs/{group_id}/files/{file_id}/download")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.content, sample.read_bytes())

        response = self.client.delete(f"/logs/{group_id}")
        self.assertEqual(response.status_code, 200, response.text)
        self.assertIsNone(
            megabase()
            .execute("SELECT table_name FROM tables WHERE table_name=?", (table,))
            .first()
        )
        self.assertEqual(connect().execute("SELECT COUNT(*) FROM assets").scalar(), 0)
        self.assertEqual(
            connect().execute("SELECT COUNT(*) FROM log_files").scalar(), 0
        )


if __name__ == "__main__":
    unittest.main()
