"""End-to-end API workflow on the in-memory D1 stand-ins: upload, parse, query, and delete."""

import csv
import io
import json
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest import mock

from fastapi.testclient import TestClient
from openpyxl import load_workbook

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

    def upload(self, name, content, group_name="Fab 7"):
        """Create a group, upload one file, and return the group ID and its finished process."""
        group_id = self.client.post("/logs", json={"name": group_name}).json()["id"]
        response = self.client.post(
            f"/logs/{group_id}/files/upload", files=[("files", (name, content))]
        )
        self.assertEqual(response.status_code, 202, response.text)
        return group_id, self.client.get(f"/logs/{group_id}/processes").json()[0]

    def test_columns_keep_the_values_of_headers_with_spaces(self):
        self.sign_in()
        _, process = self.upload(
            "tools.csv", b"Tool ID,id,Wafer-Lot\nETCH-1,7,A\nETCH-2,7,B\n"
        )
        self.assertEqual(process["status"], "completed", process["error"])
        table = process["result"]["table_definitions"][0]["table_name"]
        rows = megabase().execute(f'SELECT * FROM "{table}"').all()
        self.assertEqual({row["Tool_ID"] for row in rows}, {"ETCH-1", "ETCH-2"})
        self.assertEqual({row["Wafer_Lot"] for row in rows}, {"A", "B"})
        # The log's own IDs repeat, so they cannot be the key.
        self.assertEqual([row["id_2"] for row in rows], ["7", "7"])

    def test_row_totals_count_every_row_of_the_latest_result(self):
        self.sign_in()
        content = "count,state\n" + "".join(f"{n},ok\n" for n in range(1500))
        group_id, process = self.upload("large.csv", content.encode())
        self.assertEqual(process["status"], "completed", process["error"])
        records = next(iter(process["result"]["records"].values()))
        self.assertEqual(len(records), 1000)
        self.client.post(f"/logs/{group_id}/processes", json={})
        stats = self.client.get("/stats").json()
        self.assertEqual(stats["total_rows"], 1500)
        self.assertEqual(stats["processes"]["completed"], 2)
        self.assertIsNotNone(stats["avg_parser_confidence"])

    def test_exports_neutralize_formulas_and_control_characters(self):
        self.sign_in()
        group_id, process = self.upload(
            "notes.csv",
            b"note,delta\n=cmd|calc,-5\nbell\x07,-6\n",
            group_name="=1+1 \u65e5\u5fd7",
        )
        self.assertEqual(process["status"], "completed", process["error"])
        table = process["result"]["table_definitions"][0]["table_name"]
        base = f"/logs/{group_id}/tables/{table}/download"
        rows = list(csv.DictReader(io.StringIO(self.client.get(f"{base}/csv").text)))
        self.assertIn("'=cmd|calc", {row["note"] for row in rows})
        self.assertEqual({row["delta"] for row in rows}, {"-5", "-6"})

        for response in (
            self.client.get(f"{base}/xlsx"),
            self.client.post(f"/logs/{group_id}/workbook-report"),
        ):
            self.assertEqual(response.status_code, 200)
            workbook = load_workbook(io.BytesIO(response.content))
            cells = [
                cell
                for sheet in workbook
                for row in sheet.iter_rows()
                for cell in row
                if cell.value is not None
            ]
            self.assertIn("=cmd|calc", {cell.value for cell in cells})
            self.assertNotIn("f", {cell.data_type for cell in cells})

        report = {"title": "R\x07", "sections": [{"heading": "H", "content": "a\x00"}]}
        response = self.client.post(f"/logs/{group_id}/report", json=report)
        self.assertEqual(response.status_code, 200)

    def test_interrupted_processes_fail_and_recent_ones_stay(self):
        self.sign_in()
        with mock.patch.object(logs, "enqueue_process"):
            group_id, process = self.upload("a.log", b"one\n")
        self.assertEqual(process["status"], "queued")
        now = datetime.now(UTC)
        self.assertEqual(
            orchestrator.fail_interrupted_processes(now - timedelta(minutes=1)), 0
        )
        self.assertEqual(
            orchestrator.fail_interrupted_processes(now + timedelta(minutes=1)), 1
        )
        process = self.client.get(f"/logs/{group_id}/processes").json()[0]
        self.assertEqual(process["status"], "failed")
        self.assertIn("Try again", process["error"])

    def test_large_chat_messages_keep_their_text(self):
        self.sign_in()
        group_id = self.client.post("/logs", json={"name": "Fab 7"}).json()["id"]
        messages: list[dict] = [
            {"id": str(n), "role": "user", "content": "x"} for n in range(500)
        ]
        messages.append(
            {
                "id": "500",
                "role": "user",
                "content": "last",
                "parts": [{"content": "y" * 3_000_000}],
            }
        )
        response = self.client.put(
            f"/logs/{group_id}/chat/messages", json={"messages": messages}
        )
        self.assertEqual(response.status_code, 200, response.text)
        saved = self.client.get(f"/logs/{group_id}/chat/messages").json()["messages"]
        self.assertEqual(len(saved), 500)
        self.assertEqual(saved[0]["id"], "1")
        self.assertEqual(saved[-1], {"id": "500", "role": "user", "content": "last"})

    def test_internal_errors_and_documentation_stay_private(self):
        self.assertEqual(self.client.get("/docs").status_code, 404)
        self.assertEqual(self.client.get("/openapi.json").status_code, 404)
        self.sign_in()
        with mock.patch.object(
            logs, "enqueue_process", side_effect=RuntimeError("secret detail")
        ):
            group_id, process = self.upload("a.log", b"one\n")
        self.assertEqual(process["status"], "failed")
        self.assertNotIn("secret", json.dumps(process))
        with mock.patch.object(
            logs, "get_generative_model", side_effect=RuntimeError("secret detail")
        ):
            response = self.client.post(f"/logs/{group_id}/insights")
        self.assertEqual(response.status_code, 502)
        self.assertNotIn("secret", response.text)

    def test_registration_checks_the_email_and_password(self):
        for email, password in (
            ("not-an-email", "correct horse"),
            ("a@example.com", "short"),
            (f"{'a' * 250}@example.com", "correct horse"),
        ):
            response = self.client.post(
                "/auth/register", json={"email": email, "password": password}
            )
            self.assertEqual(response.status_code, 422, response.text)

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
