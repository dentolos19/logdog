import sqlite3
import sys
import unittest
from pathlib import Path

from pglast import parse_sql

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src" / "server"))

from lib.sql import QueryValidationError, prepare_query


class QueryValidationTests(unittest.TestCase):
    def setUp(self):
        self.allowed = {"owned"}

    def prepare(self, query: str, dialect: str = "postgresql") -> str:
        schema = "main" if dialect == "sqlite" else "public"
        return prepare_query(query, self.allowed, schema, dialect, 2)

    def test_rejects_hidden_relations_and_writes(self):
        queries = [
            "SELECT * FROM owned WHERE EXISTS (SELECT 1 FROM other)",
            "SELECT (SELECT count(*) FROM other) FROM owned",
            "SELECT * FROM owned UNION SELECT * FROM other",
            "SELECT * FROM owned JOIN other ON true",
            "SELECT * FROM owned WHERE EXISTS (WITH other AS (SELECT * FROM owned) SELECT * FROM other) AND EXISTS (SELECT * FROM other)",
            "WITH removed AS (DELETE FROM other RETURNING *) SELECT * FROM owned",
            "SELECT * INTO other FROM owned",
            "SELECT * FROM owned; DELETE FROM other",
            "SELECT pg_read_file('/etc/passwd') FROM owned",
            "SELECT set_config('search_path', 'public', false) FROM owned",
            "SELECT * FROM owned WHERE id IN (VALUES (pg_read_file('/etc/passwd')))",
            "SELECT * FROM owned WHERE id OPERATOR(public.=) id",
            "SELECT * FROM pg_catalog.pg_class",
        ]
        for query in queries:
            with self.subTest(query=query), self.assertRaises(QueryValidationError):
                self.prepare(query)

    def test_scoped_analysis_and_outer_limit(self):
        queries = [
            "SELECT COUNT(*) FROM owned",
            "SELECT kind, COUNT(*) FROM owned WHERE value BETWEEN 1 AND 5 GROUP BY kind ORDER BY COUNT(*) DESC",
            "WITH selected AS (SELECT * FROM owned) SELECT * FROM selected",
            "SELECT * FROM owned WHERE EXISTS (SELECT 1 FROM owned)",
            "SELECT CAST(AVG(value) AS INTEGER) FROM owned",
            "SELECT EXTRACT(EPOCH FROM timestamp) FROM owned",
            "SELECT row_number() OVER (ORDER BY timestamp), lag(timestamp) OVER (ORDER BY timestamp) FROM owned",
            "SELECT * FROM owned LIMIT (SELECT 100) -- inner limit",
        ]
        for query in queries:
            with self.subTest(query=query):
                prepared = self.prepare(query)
                self.assertEqual(len(parse_sql(prepared)), 1)
                self.assertTrue(prepared.endswith("AS logdog_result LIMIT 2"))

    def test_sqlite_queries_stay_scoped_and_bounded(self):
        with sqlite3.connect(":memory:") as database:
            database.execute("CREATE TABLE owned (kind TEXT, value INTEGER)")
            database.executemany(
                "INSERT INTO owned VALUES (?, ?)", [("a", 1), ("b", 2), ("c", 3)]
            )
            rows = database.execute(
                self.prepare("SELECT kind FROM owned ORDER BY value", "sqlite")
            ).fetchall()
            self.assertEqual(rows, [("a",), ("b",)])


if __name__ == "__main__":
    unittest.main()
