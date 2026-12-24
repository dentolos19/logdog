"""D1 access through the Worker's data bridge.

The container cannot use D1 directly, so it sends SQL to the Worker at `LOGDOG_DATA_URL` (decision 0004). There are
two databases: `main` for accounts, log groups, and processes, and `megabase` for the parsed tables. D1 runs one
statement at a time and has no interactive transactions: read with `execute`, and write several statements
atomically with `batch`. Rows from `main` decode `*_at` timestamps to aware datetimes, and JSON columns stay text for
the caller to parse; rows from `megabase` come back as stored.
"""

import json
import math
import os
import re
import sqlite3
import threading
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime
from functools import cache
from pathlib import Path
from typing import Any
from uuid import UUID

import requests

NOW = "strftime('%Y-%m-%dT%H:%M:%fZ','now')"
TIMESTAMP = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z")
# D1 limits a statement to 100 KB, so bulk rows travel as JSON arrays below that size.
JSON_CHUNK_BYTES = 90_000
# D1 stores rows and values of up to 2 MB.
MAX_ROW_BYTES = 1_900_000


def timestamp(value: datetime) -> str:
    """The stored timestamp text: UTC ISO 8601 with milliseconds."""
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return (
        value.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    )


def now() -> str:
    return timestamp(datetime.now(UTC))


class DataError(RuntimeError):
    """The data bridge could not be reached or answered unsuccessfully."""


class SqlError(DataError):
    """The database rejected a statement; nothing in its batch was applied."""


def is_unique_violation(error: Exception) -> bool:
    return isinstance(error, SqlError) and "UNIQUE" in str(error).upper()


def bind(value: Any) -> Any:
    if value is None or isinstance(value, bool | int | str):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("SQL parameters must be finite")
        return value
    if isinstance(value, datetime):
        return timestamp(value)
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, dict | list | tuple):
        return json.dumps(
            finite(value), allow_nan=False, separators=(",", ":"), default=_json
        )
    raise TypeError(f"Unsupported SQL parameter: {type(value).__name__}")


def _json(value: Any) -> Any:
    if isinstance(value, datetime):
        return timestamp(value)
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, bytes):
        return value.hex()
    raise TypeError(f"Unsupported JSON value: {type(value).__name__}")


def finite(value: Any) -> Any:
    """JSON has no NaN or infinity; store them as null."""
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, dict):
        return {key: finite(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [finite(item) for item in value]
    return value


def json_chunks(rows: Sequence[Any]) -> Iterator[str]:
    """Yield JSON arrays of `rows`, each at most about `JSON_CHUNK_BYTES`, for statements that read `json_each(?)`."""
    chunk: list[str] = []
    size = 0
    for row in rows:
        text = json.dumps(
            finite(row), allow_nan=False, separators=(",", ":"), default=_json
        )
        if len(text) > MAX_ROW_BYTES:
            raise ValueError("A record is larger than the 1.9 MB a table row can hold.")
        if chunk and size + len(text) > JSON_CHUNK_BYTES:
            yield "[" + ",".join(chunk) + "]"
            chunk, size = [], 0
        chunk.append(text)
        size += len(text) + 1
    if chunk:
        yield "[" + ",".join(chunk) + "]"


def decode(key: str, value: Any) -> Any:
    """Timestamp columns, named `*_at`, read back as aware datetimes."""
    if key.endswith("_at") and isinstance(value, str) and TIMESTAMP.fullmatch(value):
        return datetime.fromisoformat(value)
    return value


class Row(dict):
    """A result row whose columns read as keys or attributes."""

    def __getattr__(self, name: str) -> Any:
        try:
            return self[name]
        except KeyError as error:
            raise AttributeError(name) from error


@dataclass(frozen=True)
class Statement:
    sql: str
    params: Sequence[Any] = ()

    def payload(self):
        return {"sql": self.sql, "params": [bind(value) for value in self.params]}


class Result:
    def __init__(self, rows: list[dict[str, Any]], changes: int, decoded: bool):
        self.rows = [
            Row(
                {
                    key: decode(key, value) if decoded else value
                    for key, value in row.items()
                }
            )
            for row in rows
        ]
        self.rowcount = changes

    def first(self) -> Row | None:
        return self.rows[0] if self.rows else None

    def scalar(self) -> Any:
        row = self.first()
        return next(iter(row.values())) if row else None

    def all(self) -> list[Row]:
        return list(self.rows)

    def __iter__(self) -> Iterator[Row]:
        return iter(self.rows)


class Bridge:
    """The Worker's data bridge over HTTP."""

    def __init__(self, url: str):
        self.url = url.rstrip("/")
        self._local = threading.local()

    @property
    def session(self) -> requests.Session:
        session = getattr(self._local, "session", None)
        if session is None:
            session = self._local.session = requests.Session()
        return session

    def request(self, method: str, path: str, **kwargs) -> requests.Response:
        try:
            return self.session.request(
                method, f"{self.url}/{path}", timeout=(15, 120), **kwargs
            )
        except requests.RequestException as error:
            raise DataError(
                f"The data bridge is unreachable ({type(error).__name__})"
            ) from error

    def sql(self, path: str, body: dict[str, Any]) -> dict[str, Any]:
        response = self.request("POST", path, json=body)
        if response.status_code == 500:
            raise SqlError(response.json().get("error", "The statement failed"))
        if not response.ok:
            raise DataError(f"The data bridge answered HTTP {response.status_code}")
        return response.json()


class Remote:
    """One database behind the bridge."""

    def __init__(self, bridge: Bridge, name: str):
        self.bridge = bridge
        self.name = name

    def all(self, statement: Statement):
        result = self.bridge.sql(f"{self.name}/query", statement.payload())
        return result["rows"], result["changes"]

    def batch(self, statements: Sequence[Statement]):
        result = self.bridge.sql(
            f"{self.name}/batch",
            {"statements": [statement.payload() for statement in statements]},
        )
        return [(item["rows"], item["changes"]) for item in result["results"]]


class Local:
    """A SQLite database standing in for D1 in tests."""

    def __init__(self, path: str):
        self.connection = sqlite3.connect(
            path, check_same_thread=False, isolation_level=None
        )
        self.connection.row_factory = sqlite3.Row
        # D1 enforces foreign keys.
        self.connection.execute("PRAGMA foreign_keys=ON")
        self._lock = threading.Lock()

    def _run(self, statement: Statement):
        before = self.connection.total_changes
        cursor = self.connection.execute(
            statement.sql, [bind(value) for value in statement.params]
        )
        rows = [dict(row) for row in cursor.fetchall()]
        return rows, self.connection.total_changes - before

    def all(self, statement: Statement):
        with self._lock:
            try:
                return self._run(statement)
            except sqlite3.Error as error:
                raise SqlError(str(error)) from error

    def batch(self, statements: Sequence[Statement]):
        with self._lock:
            self.connection.execute("BEGIN")
            try:
                results = [self._run(statement) for statement in statements]
            except sqlite3.Error as error:
                self.connection.execute("ROLLBACK")
                raise SqlError(str(error)) from error
            self.connection.execute("COMMIT")
            return results

    def close(self):
        self.connection.close()

    def script(self, sql: str):
        """Run a migration file, split on Drizzle's statement breakpoints."""
        with self._lock:
            for part in sql.split("--> statement-breakpoint"):
                if part.strip():
                    self.connection.execute(part)


class Batch:
    """Statements applied together, in order, when the `with database.batch()` block exits."""

    def __init__(self):
        self.statements: list[Statement] = []
        self.results: list[Result] = []
        # Called when the batch fails, to raise a specific error, such as a missing row, instead of the SQL error.
        self.explain: list[Callable[[], None]] = []

    def execute(self, sql: str, params: Sequence[Any] = ()) -> int:
        """Queue a statement and return its index in `results`."""
        self.statements.append(Statement(sql, tuple(params)))
        return len(self.statements) - 1

    def guard(self, condition: str, params: Sequence[Any] = ()):
        """Abort the whole batch unless `condition` holds when the batch runs.

        SQLite has no `RAISE` outside triggers, so a failed condition passes invalid text to `json()`; the SQL
        error rolls the batch back. This replaces Postgres's `SELECT ... FOR UPDATE` checks.
        """
        self.execute(
            f"SELECT json(CASE WHEN ({condition}) THEN '1' ELSE 'guard failed' END) AS held",
            params,
        )

    def insert_json(self, sql: str, rows: Sequence[Any], params: Sequence[Any] = ()):
        """Queue `sql` once per chunk of `rows`; it reads the chunk as `json_each(?)` through its first parameter."""
        for chunk in json_chunks(rows):
            self.execute(sql, (chunk, *params))


class Database:
    def __init__(self, backend: Remote | Local, decoded: bool = True):
        self.backend = backend
        self.decoded = decoded

    def execute(self, sql: str, params: Sequence[Any] = ()) -> Result:
        rows, changes = self.backend.all(Statement(sql, tuple(params)))
        return Result(rows, changes, self.decoded)

    @contextmanager
    def batch(self):
        batch = Batch()
        yield batch
        if not batch.statements:
            return
        try:
            results = self.backend.batch(batch.statements)
        except SqlError:
            for explain in batch.explain:
                explain()
            raise
        batch.results = [
            Result(rows, changes, self.decoded) for rows, changes in results
        ]


def data_url() -> str:
    return os.environ["LOGDOG_DATA_URL"]


@cache
def bridge() -> Bridge:
    return Bridge(data_url())


# Tests open in-memory databases with the migrations Alchemy applies to D1.
MIGRATIONS = {"main": "migrations", "megabase": "migrations-megabase"}
ROOT = Path(__file__).resolve().parents[3]


def connect(name: str = "main") -> Database:
    """Open the `main` or `megabase` database at `LOGDOG_DATA_URL`.

    A `sqlite:` URL opens in-memory databases with the migrations applied, for tests; `disconnect()` resets them.
    """
    if name not in MIGRATIONS:
        raise ValueError(f"Unknown database: {name}")
    with _opening:
        database = _open.get(name)
        if database is None:
            database = _open[name] = _connect(name)
        return database


def _connect(name: str) -> Database:
    if data_url().startswith("sqlite:"):
        backend = Local(":memory:")
        for path in sorted((ROOT / MIGRATIONS[name]).glob("*/migration.sql")):
            backend.script(path.read_text())
    else:
        backend = Remote(bridge(), name)
    return Database(backend, decoded=name == "main")


_open: dict[str, Database] = {}
_opening = threading.Lock()


def disconnect():
    """Close the in-memory test databases so the next `connect` starts empty."""
    with _opening:
        databases = list(_open.values())
        _open.clear()
    for database in databases:
        if isinstance(database.backend, Local):
            database.backend.close()


def get_database() -> Database:
    """The main database, as a FastAPI dependency."""
    return connect("main")


def megabase() -> Database:
    return connect("megabase")
