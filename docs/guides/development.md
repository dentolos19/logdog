# Local Development

`just start` runs the Worker, D1, the Durable Objects, R2, and the server container on this machine and creates nothing in Cloudflare. It reads secrets from Infisical's `dev` environment. A local `.env` overrides the values it lists. [`.env.template`](../../.env.template) lists them. Delete `.alchemy/` to start again with empty databases.

The Python server runs only from its image. After changing Python code or [`pyproject.toml`](../../pyproject.toml), restart `just start` to rebuild it; hot reload keeps the old image running.

## Secrets

Connect Alchemy to Infisical once.

```sh
bunx alchemy profile edit --add Infisical
```

To try another value, set only that one in `.env`. Without Infisical access, copy [`.env.template`](../../.env.template) to `.env` and fill in your own keys, or ask the owner for them. Production never reads `.env`.

## Databases

The `DATABASE` D1 database holds accounts, log groups, files, processes, and chats. `MEGABASE` holds the parsed tables in one Durable Object per log group, so chat queries can never reach accounts or another group. The server creates the tables, and a registry of them, at runtime. See [0012](../decisions/0012-one-megabase-per-log-group.md).

- After changing [`schema.ts`](../../src/lib/database/schema.ts), run `bun x drizzle-kit generate --name <change>`. The migration applies on the next `just start` or deployment. Never edit one that has been deployed.
- Both are SQLite. Store UUIDs as lowercase text, timestamps as UTC ISO 8601 text with milliseconds, booleans as `0` and `1`, JSON as text, and bytes as hex text. The Python server writes raw SQL, so nothing converts these for it.
- Neither has interactive transactions or row locks. In Python, write related statements in one `with database.batch()` block, and add `batch.guard(...)` to abort the batch when a condition no longer holds.
- Both limit a statement to 100 KB and 100 bound parameters. Insert many rows with `batch.insert_json`, which passes them as one JSON array.
- SQLite matches column names case-insensitively, so the parser renames `Timestamp` beside `timestamp` to `Timestamp_2`.

## Data Bridge

The container cannot use Worker bindings, so it holds no data credentials and reaches its data through the Worker. The Worker intercepts its requests to `192.0.2.1`, an address reserved for documentation, and answers them in [`data-bridge.server.ts`](../../src/lib/data-bridge.server.ts). [`database.py`](../../src/backend/lib/database.py) and [`storage.py`](../../src/backend/lib/storage.py) are the other side of this protocol, so change them together.

## Tests

Tests run against in-memory SQLite databases, the main one with every migration applied. Python tests must import [`tests/helpers/fixtures.py`](../../tests/helpers/fixtures.py) before any server module, because it selects those databases, and call `fixtures.reset()` to empty them.
