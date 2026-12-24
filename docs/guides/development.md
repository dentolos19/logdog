# Local Development

`just start` runs the Worker, both D1 databases, R2, and the server container on this machine and creates nothing in Cloudflare. It reads secrets from Infisical's `dev` environment, or from `.env` when one exists, which then needs `OPENROUTER_API_KEY`, `OPENROUTER_MODEL`, and `SECRET_KEY`. Delete `.alchemy/` to start again with empty databases.

The Python server runs only from its image. After changing Python code or [`pyproject.toml`](../../pyproject.toml), restart `just start` to rebuild it; hot reload keeps the old image running.

## Databases

`DATABASE` holds accounts, log groups, files, processes, and chats. `MEGABASE` holds the parsed tables, which the server creates at runtime, and a registry of them, so chat queries can never reach accounts. See [0004](../decisions/0004-d1-r2-and-data-bridge.md).

- After changing [`schema.ts`](../../src/lib/database/schema.ts), run `bun x drizzle-kit generate --name <change>`. After changing [`megabase.ts`](../../src/lib/database/megabase.ts), add `--config drizzle.megabase.config.ts`. The migration applies on the next `just start` or deployment. Never edit one that has been deployed.
- D1 is SQLite. Store UUIDs as lowercase text, timestamps as UTC ISO 8601 text with milliseconds, booleans as `0` and `1`, JSON as text, and bytes as hex text. The Python server writes raw SQL, so nothing converts these for it.
- D1 has no interactive transactions or row locks. In Python, write related statements in one `with database.batch()` block, and add `batch.guard(...)` to abort the batch when a condition no longer holds.
- D1 limits a statement to 100 KB and 100 bound parameters. Insert many rows with `batch.insert_json`, which passes them as one JSON array.
- SQLite matches column names case-insensitively, so the parser renames `Timestamp` beside `timestamp` to `Timestamp_2`.

## Data Bridge

The container cannot use Worker bindings, so it holds no data credentials and reaches D1 and R2 through the Worker. The Worker intercepts its requests to `192.0.2.1`, an address reserved for documentation, and answers them in [`data-bridge.server.ts`](../../src/lib/data-bridge.server.ts). [`database.py`](../../src/backend/lib/database.py) and [`storage.py`](../../src/backend/lib/storage.py) are the other side of this protocol, so change them together.

## Tests

Tests run against in-memory SQLite databases with every migration applied. Python tests must import [`tests/helpers/fixtures.py`](../../tests/helpers/fixtures.py) before any server module, because it selects those databases, and call `fixtures.reset()` to empty them.
