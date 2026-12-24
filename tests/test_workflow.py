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

from helpers import fixtures
from lib.database import SqlError, connect, megabase
from main import app
from parsers import orchestrator
from parsers.llm import LlmEngine
from routes import auth, logs

SAMPLES = Path(__file__).resolve().parents[1] / "samples"


class WorkflowTest(unittest.TestCase):
    def setUp(self):
        fixtures.reset()
        patches = [
            mock.patch.object(logs, "enqueue_process", orchestrator.run_parse_job),
            mock.patch.object(
                LlmEngine, "discover_schema_from_records", return_value=None
            ),
        ]
        for patch in patches:
            patch.start()
            self.addCleanup(patch.stop)
        self.client = TestClient(app)
        self.client.__enter__()
        self.addCleanup(self.client.__exit__, None, None, None)
        self.addCleanup(fixtures.reset)

    def sign_in(self, email="analyst@example.com"):
        credentials = {"email": email, "password": "correct horse"}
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
        group_id, process = self.upload(
            "tools.csv", b"Tool ID,id,Wafer-Lot\nETCH-1,7,A\nETCH-2,7,B\n"
        )
        self.assertEqual(process["status"], "completed", process["error"])
        table = process["result"]["table_definitions"][0]["table_name"]
        rows = megabase(group_id).execute(f'SELECT * FROM "{table}"').all()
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

    def test_dashboard_lists_recent_and_failed_files(self):
        self.sign_in()
        first, process = self.upload("a.csv", b"a,b\n1,2\n3,4\n", "First")
        second, _ = self.upload("empty.log", b"\n", "Second")
        stats = self.client.get("/stats").json()
        self.assertEqual(
            [group["name"] for group in stats["recent_groups"]], ["Second", "First"]
        )
        self.assertEqual(stats["recent_groups"][1]["table_count"], 1)
        empty, parsed = stats["recent_files"]
        self.assertEqual((empty["name"], empty["status"]), ("empty.log", "failed"))
        self.assertEqual((parsed["group_id"], parsed["row_count"]), (first, 2))
        self.assertEqual(
            parsed["table_id"], process["result"]["table_definitions"][0]["table_name"]
        )
        [failed] = stats["failed_files"]
        self.assertEqual((failed["group_id"], failed["table_id"]), (second, None))
        self.assertTrue(failed["error"])

        self.sign_in("other@example.com")
        stats = self.client.get("/stats").json()
        self.assertEqual(stats["recent_files"] + stats["recent_groups"], [])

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

    def test_exports_include_every_row_and_match_the_page_filters(self):
        self.sign_in()
        content = "count,place,timestamp\n" + "".join(
            f"{n},{'M\u00fcnchen' if n % 2 else 'Oslo'},2025-01-01T0{n % 3}:00:00\n"
            for n in range(12_000)
        )
        group_id, process = self.upload("Fab: 7/large.csv", content.encode())
        self.assertEqual(process["status"], "completed", process["error"])
        definition = process["result"]["table_definitions"][0]
        base = f"/logs/{group_id}/tables/{definition['table_name']}/download"

        rows = list(csv.DictReader(io.StringIO(self.client.get(f"{base}/csv").text)))
        self.assertEqual(
            [row["count"] for row in rows], [str(n) for n in range(12_000)]
        )
        workbook = load_workbook(
            io.BytesIO(self.client.get(f"{base}/xlsx").content), read_only=True
        )
        self.assertEqual(sum(1 for _ in workbook.worksheets[0].iter_rows()), 12_001)

        def matches(**filters):
            response = self.client.post(
                f"{base}/filtered", json={"format": "json", **filters}
            )
            self.assertEqual(response.status_code, 200, response.text)
            return len(response.json())

        self.assertEqual(matches(search="m\u00fcnchen"), 6000)
        # Column names are not part of a row's values.
        self.assertEqual(matches(search="place"), 0)
        self.assertEqual(matches(timestamp_from="2025-01-01T02:00:00.000Z"), 4000)

        workbook = load_workbook(
            io.BytesIO(self.client.post(f"/logs/{group_id}/workbook-report").content)
        )
        sheet = workbook.worksheets[1]
        self.assertNotEqual(sheet.title, definition["table_name"][:31])
        self.assertEqual(sheet.max_row, 10_001)
        summary = [
            [cell.value for cell in row[:3]] for row in workbook["Summary"].iter_rows()
        ]
        self.assertIn([sheet.title, 12_000, 10_000], summary)

    def test_a_failed_parse_keeps_the_earlier_tables(self):
        self.sign_in()
        group_id, process = self.upload("a.csv", b"a,b\n1,2\n3,4\n")
        table = process["result"]["table_definitions"][0]["table_name"]
        url = f"/logs/{group_id}/tables/{table}/download/csv"
        with mock.patch.object(
            orchestrator, "_parse_and_merge", side_effect=RuntimeError("model down")
        ):
            self.client.post(f"/logs/{group_id}/processes", json={})
        latest = self.client.get(f"/logs/{group_id}/processes").json()[0]
        self.assertEqual(latest["status"], "failed")
        self.assertEqual(self.client.get(url).status_code, 200)

        connect().execute(
            "INSERT INTO log_table_summaries (id,group_id,table_name,content) VALUES ('s',?,?,'{}')",
            (group_id, table),
        )
        self.client.post(f"/logs/{group_id}/processes", json={})
        latest = self.client.get(f"/logs/{group_id}/processes").json()[0]
        self.assertEqual(latest["status"], "completed")
        # The new result replaces the earlier table, its summary, and nothing is left over.
        self.assertEqual(self.client.get(url).status_code, 404)
        replacement = latest["result"]["table_definitions"][0]["table_name"]
        self.assertEqual(self.table_names(group_id), [replacement])
        self.assertEqual(
            connect().execute("SELECT count(*) FROM log_table_summaries").scalar(), 0
        )
        file_id = latest["file_id"]
        response = self.client.delete(f"/logs/{group_id}/files/{file_id}")
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(self.table_names(group_id), [])

    def table_names(self, group_id):
        registered = megabase(group_id).execute("SELECT * FROM tables")
        return [row.table_name for row in registered]

    def test_each_group_has_its_own_database(self):
        self.sign_in()
        first, process = self.upload("a.csv", b"a,b\n1,2\n3,4\n")
        second, _ = self.upload("b.csv", b"a,b\n5,6\n7,8\n")
        table = process["result"]["table_definitions"][0]["table_name"]
        self.assertEqual(self.table_names(first), [table])
        self.assertNotIn(table, self.table_names(second))
        with self.assertRaisesRegex(SqlError, "no such table"):
            megabase(second).execute(f'SELECT * FROM "{table}"')
        self.client.delete(f"/logs/{first}")
        self.assertEqual(len(self.table_names(second)), 1)

    def test_a_file_is_not_parsed_twice_at_once(self):
        self.sign_in()
        with mock.patch.object(logs, "enqueue_process") as enqueue:
            group_id, _ = self.upload("a.log", b"one\n")
            response = self.client.post(f"/logs/{group_id}/processes", json={})
            self.assertEqual(response.status_code, 409, response.text)
            self.assertEqual(enqueue.call_count, 1)

    def test_users_cannot_reach_each_others_data(self):
        self.sign_in()
        group_id, process = self.upload("a.csv", b"a,b\n1,2\n3,4\n")
        table = process["result"]["table_definitions"][0]["table_name"]
        file_id = process["file_id"]
        self.sign_in("other@example.com")
        own_group, _ = self.upload("b.csv", b"a,b\n1,2\n3,4\n")
        base = f"/logs/{group_id}"
        attempts = [
            ("GET", base, None),
            ("PATCH", base, {"name": "x"}),
            ("GET", f"{base}/files", None),
            ("GET", f"{base}/files/{file_id}/download", None),
            ("DELETE", f"{base}/files/{file_id}", None),
            ("GET", f"{base}/processes", None),
            ("POST", f"{base}/processes", {}),
            ("GET", f"{base}/stats", None),
            ("GET", f"{base}/insights", None),
            ("POST", f"{base}/insights", None),
            ("GET", f"{base}/chat/messages", None),
            ("PUT", f"{base}/chat/messages", {"messages": []}),
            ("POST", f"{base}/chat", {"message": "x"}),
            ("POST", f"{base}/query", {"sql": f'SELECT * FROM "{table}"'}),
            ("GET", f"{base}/tables/{table}/download/csv", None),
            ("GET", f"{base}/tables/{table}/download/xlsx", None),
            ("POST", f"{base}/tables/{table}/download/filtered", {}),
            ("GET", f"{base}/tables/{table}/summarize", None),
            ("POST", f"{base}/tables/{table}/summarize", None),
            ("POST", f"{base}/report", {"title": "x", "sections": []}),
            ("POST", f"{base}/workbook-report", None),
            ("DELETE", base, None),
            # The other user's own group does not open someone else's file or table.
            ("GET", f"/logs/{own_group}/files/{file_id}/download", None),
            ("POST", f"/logs/{own_group}/processes", {"file_ids": [file_id]}),
            ("GET", f"/logs/{own_group}/tables/{table}/download/csv", None),
        ]
        for method, url, body in attempts:
            response = self.client.request(method, url, json=body)
            self.assertEqual(response.status_code, 404, f"{method} {url}")
        query = {"sql": f'SELECT * FROM "{table}"'}
        response = self.client.post(f"/logs/{own_group}/query", json=query)
        self.assertEqual(response.json()["status"], "error")

    def test_sign_in_takes_as_long_for_unknown_addresses(self):
        with mock.patch.object(auth, "verify_password", return_value=False) as verify:
            response = self.client.post(
                "/auth/login", json={"email": "no@example.com", "password": "x"}
            )
        self.assertEqual(response.status_code, 401)
        self.assertTrue(verify.call_args.args[1].startswith("$2"))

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
            logs, "GenerativeModel", side_effect=RuntimeError("secret detail")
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
        registered = megabase(group_id).execute(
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
        remaining = megabase(group_id).execute("SELECT name FROM sqlite_schema")
        self.assertEqual(remaining.all(), [])
        self.assertEqual(connect().execute("SELECT COUNT(*) FROM assets").scalar(), 0)
        self.assertEqual(
            connect().execute("SELECT COUNT(*) FROM log_files").scalar(), 0
        )


if __name__ == "__main__":
    unittest.main()
