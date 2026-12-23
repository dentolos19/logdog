"""The parsed tables, one SQLite table each, in the `megabase` D1 database (decision 0004).

Each parsed table is created at runtime from its column schema and recorded in the `tables` registry. Values are
stored as SQLite understands them: timestamps as UTC ISO 8601 text with milliseconds, booleans as `0` and `1`, JSON
as text, and bytes as hex text.
"""

import json
import secrets
import uuid
from datetime import UTC, datetime
from typing import Any

from lib.database import Database
from parsers.normalization import sanitize_db_value

PAGE_ROWS = 5000

TYPES = {
    "uuid": "TEXT",
    "string": "TEXT",
    "text": "TEXT",
    "integer": "INTEGER",
    "bigint": "INTEGER",
    "float": "REAL",
    "boolean": "INTEGER",
    "datetime": "TEXT",
    "json": "TEXT",
    "bytea": "TEXT",
}


def quote(identifier: str) -> str:
    if not identifier or "\x00" in identifier:
        raise ValueError("Invalid identifier.")
    return '"' + identifier.replace('"', '""') + '"'


def uuid7() -> str:
    """A UUIDv7 string, time-ordered, for record IDs."""
    timestamp_ms = int(datetime.now(tz=UTC).timestamp() * 1000) & ((1 << 48) - 1)
    rand_a = secrets.randbits(12)
    rand_b = secrets.randbits(62)

    value = bytearray(16)
    value[0:6] = timestamp_ms.to_bytes(6, byteorder="big")
    value[6] = 0x70 | ((rand_a >> 8) & 0x0F)
    value[7] = rand_a & 0xFF

    rand_b_bytes = rand_b.to_bytes(8, byteorder="big")
    value[8] = 0x80 | (rand_b_bytes[0] & 0x3F)
    value[9:16] = rand_b_bytes[1:8]

    return str(uuid.UUID(bytes=bytes(value)))


def _normalize_record_id(value: object) -> str | None:
    """Any non-empty string or UUID is a valid record ID; missing and empty values get a new one."""
    if value is None:
        return None
    if isinstance(value, str):
        stripped = value.strip()
        return stripped if stripped else None
    return str(value)


def _ensure_id_column(schema: dict) -> dict:
    columns = [
        column for column in schema.get("columns", []) if column.get("name") != "id"
    ]
    existing = next(
        (column for column in schema.get("columns", []) if column.get("name") == "id"),
        {},
    )
    identifier = {
        **existing,
        "name": "id",
        "type": "text",
        "primary_key": True,
        "nullable": False,
        "index": True,
        "description": existing.get("description") or "Primary identifier.",
    }
    return {**schema, "columns": [identifier, *columns]}


def _column_sql(column: dict) -> str:
    name = column["name"]
    if name == "id":
        return f"{quote(name)} TEXT PRIMARY KEY NOT NULL"
    column_type = column.get("type", "string")
    if column_type not in TYPES:
        raise ValueError(f"Unknown column type: {column_type}")
    parts = [quote(name), TYPES[column_type]]
    if column.get("nullable") is False:
        parts.append("NOT NULL")
    return " ".join(parts)


def create_table(db: Database, table_name: str, schema: dict) -> dict:
    """Create a parsed table and record its schema; raise `ValueError` if it already exists."""
    schema = _ensure_id_column(schema)
    if (
        db.execute("SELECT 1 FROM tables WHERE table_name=?", (table_name,)).first()
        is not None
    ):
        raise ValueError(f"Table '{table_name}' already exists")
    columns = ", ".join(_column_sql(column) for column in schema["columns"])
    with db.batch() as batch:
        batch.execute(f"CREATE TABLE IF NOT EXISTS {quote(table_name)} ({columns})")
        batch.execute(
            "INSERT INTO tables (table_name, schema_json) VALUES (?,?)",
            (table_name, json.dumps(schema)),
        )
    return schema


def drop_table(db: Database, table_name: str) -> bool:
    with db.batch() as batch:
        batch.execute(f"DROP TABLE IF EXISTS {quote(table_name)}")
        batch.execute("DELETE FROM tables WHERE table_name=?", (table_name,))
    return True


def describe_table(db: Database, table_name: str) -> dict:
    row = db.execute(
        "SELECT schema_json FROM tables WHERE table_name=?", (table_name,)
    ).first()
    if row is None:
        raise ValueError(f"Table '{table_name}' not found in registry")
    return json.loads(row["schema_json"])


def _value(value: Any) -> Any:
    value = sanitize_db_value(value)
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, dict | list):
        return json.dumps(value, ensure_ascii=True, default=str)
    if isinstance(value, bytes):
        return value.hex()
    return value


def insert_records(db: Database, table_name: str, records: list[dict]) -> list[str]:
    """Insert rows in as few statements as D1's size limit allows; returns their IDs."""
    schema = describe_table(db, table_name)
    names = [column["name"] for column in schema["columns"]]
    rows = []
    for record in records:
        row = {name: _value(record[name]) for name in names if name in record}
        row["id"] = _normalize_record_id(record.get("id")) or uuid7()
        rows.append(row)
    if not rows:
        return []
    columns = ", ".join(quote(name) for name in names)
    values = ", ".join(f"value->>{_json_path(name)}" for name in names)
    with db.batch() as batch:
        batch.insert_json(
            f"INSERT INTO {quote(table_name)} ({columns}) SELECT {values} FROM json_each(?)",
            rows,
        )
    return [row["id"] for row in rows]


def _json_path(name: str) -> str:
    # A right operand that does not start with `$` is an object key, read exactly whatever its characters.
    if name.startswith("$"):
        raise ValueError(f"Unsupported column name: {name}")
    return "'" + name.replace("'", "''") + "'"


def insert_record(db: Database, table_name: str, data: dict) -> str:
    return insert_records(db, table_name, [data])[0]


def query_records(db: Database, table_name: str, limit: int = 100, offset: int = 0):
    if (
        db.execute("SELECT 1 FROM tables WHERE table_name=?", (table_name,)).first()
        is None
    ):
        raise ValueError(f"Table '{table_name}' not found")
    return [
        dict(row)
        for row in db.execute(
            f"SELECT * FROM {quote(table_name)} LIMIT ? OFFSET ?",
            (limit, offset),
        )
    ]


def all_records(db: Database, table_name: str) -> list[dict]:
    """Every row in insertion order, read in pages so one response never has to hold a large table."""
    records: list[dict] = []
    while True:
        page = query_records(db, table_name, PAGE_ROWS, len(records))
        records.extend(page)
        if len(page) < PAGE_ROWS:
            return records


def sample_rows(db: Database, table_name: str, limit: int) -> list[dict]:
    return [
        dict(row)
        for row in db.execute(f"SELECT * FROM {quote(table_name)} LIMIT ?", (limit,))
    ]


def count_rows(db: Database, table_name: str) -> int:
    return int(
        db.execute(f"SELECT count(*) AS n FROM {quote(table_name)}").scalar() or 0
    )
