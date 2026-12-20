"""Copies Logdog's Postgres databases into D1 and its S3 `main` bucket into R2 for one stage (decision 0004).

Run it from the repository root with the old server environment file, which holds the source credentials, and the
Cloudflare credentials in the shell:

    uv run --env-file src/server/.env.production --with "psycopg[binary]" --with boto3 \
        python scripts/migrate-neon.py --stage production load
    uv run --env-file src/server/.env.production --with "psycopg[binary]" --with boto3 \
        python scripts/migrate-neon.py --stage production sync
    uv run --env-file src/server/.env.production --with "psycopg[binary]" --with boto3 \
        python scripts/migrate-neon.py --stage production verify

- `DATABASE_URL`: the main Postgres database, with accounts, log groups, files, and processes.
- `MEGABASE_URL`: the Postgres database with the parsed tables and their `tables` registry.
- `AWS_ENDPOINT_URL_S3`, `AWS_REGION`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`: the storage holding uploads.
- `CLOUDFLARE_ACCOUNT_ID`, `CLOUDFLARE_API_TOKEN`: a token with D1 and R2 write access.

The target D1 databases and R2 bucket must exist with their migrations applied, so deploy them first with
`just plan --include Database --include Megabase --include Bucket` reviewed and the same arguments to `just deploy`.

`load` fills empty D1 databases: it upserts every main table row with bound parameters, bulk-imports the parsed tables
through the D1 import API, and copies every object. `sync` upserts the main tables again, deletes rows and parsed
tables removed since, loads parsed tables created since, and copies new or changed objects, so it can run again right
before the cutover. Parsed tables never change after their parse job, so `sync` does not compare their rows. Never run
`sync` after the cutover: it deletes D1 rows and parsed tables that Postgres lacks, which by then includes new work.
`verify` compares every main table row, the parsed table registry, each parsed table's row count, and every object's
size and MD5.

SQLite matches column names case-insensitively, so a parsed table with columns such as `timestamp` and `Timestamp`
renames the later one to `Timestamp_2`, as new parse jobs do, in both its registry schema and its `log_tables` entry.
"""

import argparse
import hashlib
import json
import math
import os
import sys
import time
import urllib.parse
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import boto3  # ty: ignore[import-not-found] - installed with `uv run --with`, as the docstring shows.
import psycopg  # ty: ignore[import-not-found] - installed with `uv run --with`, as the docstring shows.
import requests
from botocore.config import Config  # ty: ignore[import-not-found]
from psycopg import sql  # ty: ignore[import-not-found]

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src" / "server"))

from lib.megabase import _column_sql, _ensure_id_column, quote

WORKER = "logdog"
SOURCE_BUCKET = "main"
STATEMENT_LIMIT = 90_000
FILE_LIMIT = 400_000_000
API = "https://api.cloudflare.com/client/v4"

# Parents before children, so foreign keys hold at every step; deletions run in reverse.
MAIN_TABLES = [
    "users",
    "assets",
    "log_groups",
    "log_files",
    "log_tables",
    "log_messages",
    "log_processes",
    "log_reports",
    "log_table_summaries",
    "revoked_refresh_tokens",
]
PRIMARY_KEYS = {"revoked_refresh_tokens": "token_hash"}


def resource_name(stage, resource=None):
    """Matches `names` in alchemy.run.ts."""
    base = WORKER + (f"-{resource}" if resource else "")
    if stage == "production":
        return base
    return (
        base
        + "-"
        + "".join(c if c.isalnum() or c == "-" else "-" for c in stage.lower())
    )


def convert(value):
    """Converts a Postgres value to the D1 representation in decision 0004."""
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, uuid.UUID):
        return str(value).lower()
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=UTC)
        return (
            value.astimezone(UTC)
            .isoformat(timespec="milliseconds")
            .replace("+00:00", "Z")
        )
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, (bytes, memoryview)):
        return bytes(value).hex()
    if isinstance(value, (dict, list)):
        return json.dumps(value, separators=(",", ":"), ensure_ascii=True, default=str)
    raise TypeError(f"Unsupported value {type(value).__name__}")


def literal(value):
    if value is None:
        return "NULL"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return repr(value)
    text = str(value)
    if "\x00" in text:
        text = text.replace("\x00", "")
    return "'" + text.replace("'", "''") + "'"


def distinct_names(names):
    """Renames columns that differ only in case, keeping an exact `id`; mirrors `_distinct_columns` in the server."""
    seen, renames = {"id"}, {}
    for name in names:
        if name == "id":
            continue
        candidate, suffix = name, 2
        while candidate.lower() in seen:
            candidate, suffix = f"{name}_{suffix}", suffix + 1
        seen.add(candidate.lower())
        if candidate != name:
            renames[name] = candidate
    return renames


class Cloudflare:
    def __init__(self, stage):
        self.account = os.environ["CLOUDFLARE_ACCOUNT_ID"]
        self.session = requests.Session()
        self.session.headers["Authorization"] = (
            f"Bearer {os.environ['CLOUDFLARE_API_TOKEN']}"
        )
        self.bucket = resource_name(stage)
        self.databases = {
            "main": self.find_database(resource_name(stage)),
            "megabase": self.find_database(resource_name(stage, "megabase")),
        }

    def find_database(self, name):
        matches = [
            d
            for d in self.call("GET", f"/d1/database?name={name}")
            if d["name"] == name
        ]
        if len(matches) != 1:
            sys.exit(
                f"D1 database {name} not found; deploy the Database, Megabase, and Bucket resources first."
            )
        return matches[0]["uuid"]

    def call(self, method, path, **kwargs):
        for attempt in range(6):
            response = self.session.request(
                method, f"{API}/accounts/{self.account}{path}", timeout=300, **kwargs
            )
            if response.status_code in (429, 500, 502, 503, 504) and attempt < 5:
                time.sleep(2**attempt)
                continue
            body = response.json()
            if not body.get("success", False):
                raise RuntimeError(
                    f"{method} {path.split('?')[0]} failed: {body.get('errors')}"
                )
            return body["result"]
        raise RuntimeError("unreachable")

    def query(self, database, statement, params=()):
        result = self.call(
            "POST",
            f"/d1/database/{self.databases[database]}/query",
            json={"sql": statement, "params": list(params)},
        )
        return result[-1]["results"]

    def import_sql(self, database, path):
        """Runs one SQL file through the D1 import API: init, upload, ingest, and poll."""
        data = path.read_bytes()
        # The import API names uploads by their MD5, as an integrity check rather than a signature.
        # nosemgrep: python.lang.security.insecure-hash-algorithms-md5.insecure-hash-algorithm-md5
        etag = hashlib.md5(data).hexdigest()
        url = f"/d1/database/{self.databases[database]}/import"
        init = self.call("POST", url, json={"action": "init", "etag": etag})
        upload = requests.put(
            init["upload_url"],
            data=data,
            headers={"Content-Length": str(len(data))},
            timeout=3600,
        )
        if (
            upload.status_code != 200
            or upload.headers.get("ETag", "").strip('"') != etag
        ):
            raise RuntimeError(
                f"Upload of {path.name} failed with HTTP {upload.status_code}"
            )
        status = self.call(
            "POST",
            url,
            json={"action": "ingest", "etag": etag, "filename": init["filename"]},
        )
        while True:
            if not status.get("success", True):
                raise RuntimeError(
                    f"Import of {path.name} failed: {status.get('error')}"
                )
            if status.get("status") == "complete":
                break
            if status.get("status") == "error":
                raise RuntimeError(
                    f"Import of {path.name} failed: {status.get('errors')} {status.get('messages')}"
                )
            time.sleep(5)
            status = self.call(
                "POST",
                url,
                json={"action": "poll", "current_bookmark": status["at_bookmark"]},
            )
        print(f"  imported {path.name} ({len(data) / 1e6:.1f} MB)", flush=True)

    def objects(self):
        found, cursor = {}, None
        while True:
            params = {"per_page": 1000, **({"cursor": cursor} if cursor else {})}
            response = self.session.get(
                f"{API}/accounts/{self.account}/r2/buckets/{self.bucket}/objects",
                params=params,
                timeout=120,
            )
            body = response.json()
            if not body.get("success"):
                raise RuntimeError(f"R2 listing failed: {body.get('errors')}")
            for item in body["result"]:
                found[item["key"]] = {
                    "size": item["size"],
                    "etag": item["etag"].strip('"'),
                }
            info = body.get("result_info") or {}
            cursor = info.get("cursor")
            if not info.get("is_truncated") or not cursor:
                return found

    def put_object(self, key, data, headers):
        path = f"/r2/buckets/{self.bucket}/objects/{urllib.parse.quote(key, safe='/')}"
        self.call("PUT", path, data=data, headers=headers)


def postgres(variable):
    """A read-only connection; SQLAlchemy URLs name their driver, such as `postgresql+psycopg://`, which libpq rejects."""
    url = os.environ[variable]
    scheme, rest = url.split("://", 1)
    connection = psycopg.connect(scheme.split("+")[0] + "://" + rest)
    connection.read_only = True
    return connection


def source_storage():
    return boto3.client(
        "s3",
        endpoint_url=os.environ["AWS_ENDPOINT_URL_S3"],
        aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
        region_name=os.environ.get("AWS_REGION"),
        config=Config(
            s3={"addressing_style": "path"},
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ),
    )


def target_columns(cloudflare, database, table):
    return [
        row["name"]
        for row in cloudflare.query(database, f"PRAGMA table_info({quote(table)})")
    ]


def rows(connection, table, names, order):
    """Streams converted rows; a named cursor keeps large tables out of memory."""
    query = sql.SQL("SELECT {} FROM {} ORDER BY {}").format(
        sql.SQL(", ").join(sql.Identifier(name) for name in names),
        sql.Identifier(table),
        sql.SQL(order),
    )
    with connection.cursor(name=f"read_{uuid.uuid4().hex[:12]}") as cursor:
        cursor.itersize = 2000
        cursor.execute(query)
        for row in cursor:
            yield [convert(value) for value in row]


def source_columns(connection, table):
    return [
        row[0]
        for row in connection.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_schema='public' AND table_name=%s"
            " ORDER BY ordinal_position",
            (table,),
        ).fetchall()
    ]


# Main database


def main_columns(main, cloudflare, table):
    names = target_columns(cloudflare, "main", table)
    missing = set(source_columns(main, table)) - set(names)
    if missing:
        sys.exit(f"{table} has columns D1 lacks: {sorted(missing)}")
    return names


def renamed_schemas(megabase):
    """The `log_tables.schema` rewrites for parsed tables whose columns collide in SQLite, keyed by table name."""
    rewrites = {}
    for table, schema_json in megabase.execute(
        "SELECT table_name, schema_json FROM tables"
    ).fetchall():
        names = [column["name"] for column in json.loads(schema_json)["columns"]]
        renames = distinct_names(names)
        if renames:
            rewrites[table] = renames
    return rewrites


def upsert_main(main, megabase, cloudflare):
    """Upserts every main table row with bound parameters, which may exceed D1's statement limit."""
    rewrites = renamed_schemas(megabase)
    for table in MAIN_TABLES:
        names = main_columns(main, cloudflare, table)
        key = PRIMARY_KEYS.get(table, "id")
        updates = ", ".join(
            f"{quote(n)}=excluded.{quote(n)}" for n in names if n != key
        )
        statement = (
            f"INSERT INTO {quote(table)} ({', '.join(quote(n) for n in names)})"
            f" VALUES ({', '.join('?' for _ in names)})"
            f" ON CONFLICT({quote(key)}) DO UPDATE SET {updates}"
        )
        count = 0
        for record in rows(main, table, names, key):
            if table == "log_tables":
                record = rewrite_log_table(record, names, rewrites)
            cloudflare.query("main", statement, record)
            count += 1
        print(f"  upserted {count} {table} rows", flush=True)


def rewrite_log_table(record, names, rewrites):
    renames = rewrites.get(record[names.index("table")])
    if not renames:
        return record
    record = list(record)
    columns = json.loads(record[names.index("schema")])
    for column in columns:
        column["name"] = renames.get(column["name"], column["name"])
    record[names.index("schema")] = json.dumps(columns, ensure_ascii=True)
    return record


def delete_removed_main(main, cloudflare):
    """Deletes D1 rows whose source rows were deleted after the last run, children first."""
    for table in reversed(MAIN_TABLES):
        key = PRIMARY_KEYS.get(table, "id")
        source = {
            convert(row[0])
            for row in main.execute(
                sql.SQL("SELECT {} FROM {}").format(
                    sql.Identifier(key), sql.Identifier(table)
                )
            ).fetchall()
        }
        target = {
            row[key]
            for row in cloudflare.query(
                "main", f"SELECT {quote(key)} FROM {quote(table)}"
            )
        }
        removed = sorted(target - source)
        for start in range(0, len(removed), 90):
            chunk = removed[start : start + 90]
            cloudflare.query(
                "main",
                f"DELETE FROM {quote(table)} WHERE {quote(key)} IN ({', '.join('?' for _ in chunk)})",
                chunk,
            )
        if removed:
            print(f"  deleted {len(removed)} {table} rows", flush=True)


# Megabase


def parsed_table_statements(megabase, table, schema_json, created_at, oversized):
    """Yields the CREATE TABLE, registry row, and multi-row INSERTs for one parsed table."""
    schema = json.loads(schema_json)
    renames = distinct_names([column["name"] for column in schema["columns"]])
    for column in schema["columns"]:
        column["name"] = renames.get(column["name"], column["name"])
    schema = _ensure_id_column(schema)
    target = [column["name"] for column in schema["columns"]]
    reverse = {new: old for old, new in renames.items()}
    available = set(source_columns(megabase, table))
    selected = [name for name in target if reverse.get(name, name) in available]

    definitions = ", ".join(_column_sql(column) for column in schema["columns"])
    yield f"CREATE TABLE IF NOT EXISTS {quote(table)} ({definitions});\n"
    yield (
        "INSERT INTO tables (table_name, schema_json, created_at) VALUES "
        f"({literal(table)}, {literal(json.dumps(schema))}, {literal(convert(created_at))});\n"
    )
    head = (
        f"INSERT INTO {quote(table)} ({', '.join(quote(n) for n in selected)}) VALUES "
    )
    batch, size = [], len(head)
    order = '"id"' if "id" in available else "1"
    for record in rows(
        megabase, table, [reverse.get(name, name) for name in selected], order
    ):
        value = "(" + ",".join(literal(v) for v in record) + ")"
        if len(head) + len(value) > STATEMENT_LIMIT:
            oversized.append((table, selected, record))
            continue
        if batch and size + len(value) + 1 > STATEMENT_LIMIT:
            yield head + ",".join(batch) + ";\n"
            batch, size = [], len(head)
        batch.append(value)
        size += len(value) + 1
    if batch:
        yield head + ",".join(batch) + ";\n"


def write_files(directory, chunks):
    directory.mkdir(parents=True, exist_ok=True)
    for path in directory.glob("*.sql"):
        path.unlink()
    files, handle, size = [], None, 0
    for chunk in chunks:
        if handle is None or size + len(chunk) > FILE_LIMIT:
            if handle:
                handle.close()
            path = directory / f"{len(files):03}.sql"
            files.append(path)
            handle, size = path.open("w", encoding="utf-8"), 0
        handle.write(chunk)
        size += len(chunk.encode())
    if handle:
        handle.close()
    return files


def load_parsed_tables(megabase, cloudflare, names, directory):
    """Bulk-imports the named parsed tables; rows too large for one statement are inserted with bound parameters."""
    if not names:
        return
    registry = {
        row[0]: (row[1], row[2])
        for row in megabase.execute(
            "SELECT table_name, schema_json, created_at FROM tables"
        ).fetchall()
    }
    oversized = []

    def chunks():
        for table in sorted(names):
            schema_json, created_at = registry[table]
            yield from parsed_table_statements(
                megabase, table, schema_json, created_at, oversized
            )

    files = write_files(directory, chunks())
    print(f"Wrote {len(files)} SQL files for {len(names)} parsed tables", flush=True)
    for path in files:
        cloudflare.import_sql("megabase", path)
    for table, selected, record in oversized:
        cloudflare.query(
            "megabase",
            f"INSERT INTO {quote(table)} ({', '.join(quote(n) for n in selected)})"
            f" VALUES ({', '.join('?' for _ in selected)})",
            record,
        )
    if oversized:
        print(f"  inserted {len(oversized)} oversized rows", flush=True)


def registered(cloudflare):
    return {
        row["table_name"]
        for row in cloudflare.query("megabase", "SELECT table_name FROM tables")
    }


def source_registry(megabase):
    return {row[0] for row in megabase.execute("SELECT table_name FROM tables")}


def sync_parsed_tables(megabase, cloudflare, directory):
    source, target = source_registry(megabase), registered(cloudflare)
    for table in sorted(target - source):
        cloudflare.query("megabase", f"DROP TABLE IF EXISTS {quote(table)}")
        cloudflare.query("megabase", "DELETE FROM tables WHERE table_name=?", [table])
    if target - source:
        print(f"  dropped {len(target - source)} removed parsed tables", flush=True)
    load_parsed_tables(megabase, cloudflare, source - target, directory)


# Objects


def list_source(s3):
    source = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=SOURCE_BUCKET):
        for item in page.get("Contents", []):
            source[item["Key"]] = {
                "size": item["Size"],
                "etag": item["ETag"].strip('"'),
            }
    return source


def copy_objects(cloudflare, workers=8):
    s3 = source_storage()
    source = list_source(s3)
    target = cloudflare.objects()
    pending = [key for key, value in source.items() if target.get(key) != value]
    print(
        f"Objects: {len(source)} in S3, {len(target)} in R2, {len(pending)} to copy",
        flush=True,
    )

    def copy(key):
        response = s3.get_object(Bucket=SOURCE_BUCKET, Key=key)
        data = response["Body"].read()
        # S3 and R2 ETags of single-part uploads are MD5 digests, compared for integrity only.
        # nosemgrep: python.lang.security.insecure-hash-algorithms-md5.insecure-hash-algorithm-md5
        digest = hashlib.md5(data).hexdigest()
        if len(data) != source[key]["size"] or (
            "-" not in source[key]["etag"] and digest != source[key]["etag"]
        ):
            raise RuntimeError(f"{key} does not match its source ETag")
        headers = {
            "Content-Type": response.get("ContentType") or "application/octet-stream"
        }
        cloudflare.put_object(key, data, headers)

    with ThreadPoolExecutor(workers) as pool:
        for done, _ in enumerate(pool.map(copy, pending), 1):
            if done % 50 == 0:
                print(f"  copied {done}/{len(pending)}", flush=True)


# Verification


def same(left, right):
    if right is None or len(left) != len(right):
        return False
    for a, b in zip(left, right, strict=True):
        if isinstance(a, float) or isinstance(b, float):
            if a is None or b is None or not math.isclose(a, b, rel_tol=1e-12):
                return False
        elif isinstance(a, str) and a[:1] in "[{" and isinstance(b, str):
            try:
                if json.loads(a) != json.loads(b):
                    return False
            except json.JSONDecodeError:
                if a != b:
                    return False
        elif a != b:
            return False
    return True


def verify(main, megabase, cloudflare):
    problems = []
    rewrites = renamed_schemas(megabase)
    for table in MAIN_TABLES:
        names = main_columns(main, cloudflare, table)
        key = PRIMARY_KEYS.get(table, "id")
        expected = {}
        for record in rows(main, table, names, key):
            if table == "log_tables":
                record = rewrite_log_table(record, names, rewrites)
            expected[record[names.index(key)]] = record
        actual = {
            row[key]: [row[n] for n in names]
            for row in cloudflare.query(
                "main",
                f"SELECT {', '.join(quote(n) for n in names)} FROM {quote(table)}",
            )
        }
        print(f"  {table}: Postgres {len(expected)}, D1 {len(actual)}")
        if len(expected) != len(actual):
            problems.append(
                f"{table} has {len(expected)} rows in Postgres and {len(actual)} in D1"
            )
        problems += [
            f"{table} row {identity} differs"
            for identity, record in expected.items()
            if not same(record, actual.get(identity))
        ]

    source, target = source_registry(megabase), registered(cloudflare)
    print(f"  parsed tables: Postgres {len(source)}, D1 {len(target)}")
    if source != target:
        problems.append(
            f"Parsed tables differ: {len(source - target)} missing and {len(target - source)} extra in D1"
        )
    for table in sorted(source & target):
        expected = megabase.execute(
            sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(table))
        ).fetchone()[0]
        actual = cloudflare.query(
            "megabase", f"SELECT count(*) AS n FROM {quote(table)}"
        )[0]["n"]
        if expected != actual:
            problems.append(
                f"Parsed table {table} has {expected} rows in Postgres and {actual} in D1"
            )

    objects, stored = list_source(source_storage()), cloudflare.objects()
    mismatched = [key for key, value in objects.items() if stored.get(key) != value]
    print(
        f"  objects: S3 {len(objects)}, R2 {len(stored)}, mismatched {len(mismatched)}"
    )
    problems += [f"Object {key} is missing or differs in R2" for key in mismatched[:20]]
    return problems


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--stage", required=True)
    parser.add_argument("command", choices=["load", "sync", "verify"])
    parser.add_argument("--directory", type=Path, default=Path(".tmp/migrate-neon"))
    args = parser.parse_args()
    cloudflare = Cloudflare(args.stage)
    directory = args.directory / resource_name(args.stage, "megabase")
    print(
        f"Target: D1 {resource_name(args.stage)} and {resource_name(args.stage, 'megabase')}, R2 {cloudflare.bucket}",
        flush=True,
    )

    with postgres("DATABASE_URL") as main_db, postgres("MEGABASE_URL") as megabase:
        if args.command == "load":
            counts = {
                table: cloudflare.query(
                    "main", f"SELECT count(*) AS n FROM {quote(table)}"
                )[0]["n"]
                for table in MAIN_TABLES
            }
            if any(counts.values()) or registered(cloudflare):
                sys.exit("The D1 databases already hold data. Use `sync` instead.")
            upsert_main(main_db, megabase, cloudflare)
            load_parsed_tables(
                megabase, cloudflare, source_registry(megabase), directory
            )
        elif args.command == "sync":
            sync_parsed_tables(megabase, cloudflare, directory)
            delete_removed_main(main_db, cloudflare)
            upsert_main(main_db, megabase, cloudflare)
        if args.command != "verify":
            copy_objects(cloudflare)
        problems = verify(main_db, megabase, cloudflare)
    if problems:
        print("Verification failed:", *problems[:50], sep="\n  ")
        sys.exit(1)
    print("Verified: every table and object matches.")


if __name__ == "__main__":
    main()
