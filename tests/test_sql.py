import sqlite3
import unittest
from contextlib import closing

from pglast import parse_sql

from helpers import fixtures  # noqa: F401
from lib.sql import QueryValidationError, check_sqlite_query, prepare_query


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

    def test_rejects_deep_nesting_with_a_clear_message(self):
        query = f"SELECT {'+'.join(['1'] * 8000)} FROM owned"
        with self.assertRaisesRegex(QueryValidationError, "nested too deeply"):
            self.prepare(query)

    def test_rejects_text_sqlite_would_run(self):
        """PostgreSQL reads the brackets as a subscript; SQLite would close them early and run the rest."""
        queries = [
            "SELECT kind['], (SELECT group_concat(name) FROM sqlite_master) FROM owned) --'] FROM owned",
            "SELECT kind['] FROM owned); DROP TABLE other; SELECT 1 --'] FROM owned",
            "SELECT ARRAY['], (SELECT 1)'] FROM owned",
            "SELECT CAST(kind AS text[]) FROM owned",
            "WITH RECURSIVE n AS (SELECT 1 AS i UNION ALL SELECT i + 1 FROM n) SELECT count(*) FROM n, owned",
        ]
        for query in queries:
            with self.subTest(query=query), self.assertRaises(QueryValidationError):
                self.prepare(query, "sqlite")

    def test_sqlite_compiler_only_accepts_reads_of_the_given_tables(self):
        tables = {"owned": ["kind", "value"]}
        check_sqlite_query(
            """WITH s AS (SELECT kind, count(*) AS n FROM main.owned GROUP BY kind)
            SELECT upper(kind), n, 'a' LIKE kind FROM s UNION SELECT kind, value, 1 FROM owned""",
            tables,
        )
        for query in [
            "SELECT name FROM sqlite_master",
            "SELECT 1; DROP TABLE owned",
            "DELETE FROM owned",
            "SELECT * FROM other",
            "SELECT * FROM pragma_table_info('owned')",
            "SELECT value FROM json_each('[1]')",
            "ATTACH ':memory:' AS other",
        ]:
            with self.subTest(query=query), self.assertRaises(QueryValidationError):
                check_sqlite_query(query, tables)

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
        with closing(sqlite3.connect(":memory:")) as database:
            database.execute("CREATE TABLE owned (kind TEXT, value INTEGER)")
            database.executemany(
                "INSERT INTO owned VALUES (?, ?)", [("a", 1), ("b", 2), ("c", 3)]
            )
            rows = database.execute(
                self.prepare("SELECT kind FROM owned ORDER BY value", "sqlite")
            ).fetchall()
            self.assertEqual(rows, [("a",), ("b",)])

    def test_sqlite_functions_run_on_d1(self):
        """D1's date, JSON, and aggregate functions pass validation and run as written."""
        with closing(sqlite3.connect(":memory:")) as database:
            database.execute("CREATE TABLE owned (kind TEXT, ts TEXT, data TEXT)")
            database.execute(
                "INSERT INTO owned VALUES ('a', '2026-12-20T01:02:03.000Z', '{\"n\":1}')"
            )
            prepared = self.prepare(
                """SELECT strftime('%Y', ts) AS year, date(ts) AS day, ifnull(kind, '-') AS kind,
                json_extract(data, '$.n') AS n, data ->> 'n' AS m, group_concat(kind, ',') AS kinds
                FROM owned GROUP BY ts, kind, data""",
                "sqlite",
            )
            rows = database.execute(prepared).fetchall()
            self.assertEqual(rows, [("2026", "2026-12-20", "a", 1, 1, "a")])


if __name__ == "__main__":
    unittest.main()
