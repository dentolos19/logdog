# Local Development

This guide covers the local stack, the data layer, the server, and checks. Follow the [README Setup](../../README.md#setup) for prerequisites and the first run. Product behavior is in [`PRODUCT.md`](../../PRODUCT.md).

## Local Stack

- `just start` runs `alchemy dev` from [`alchemy.run.ts`](../../alchemy.run.ts). The app, both D1 databases, R2, the `Server` Durable Object, and the server container run on this machine, and the stage's state stays in `.alchemy/`. Nothing is created in Cloudflare.
- Both local D1 databases apply their migrations when `just start` begins, and local data persists between runs.
- The server runs only inside its container, also in development. After changing Python code or [`pyproject.toml`](../../pyproject.toml), restart `just start` so the image is rebuilt; frontend hot reload alone keeps the older image running.
- The app sends `/api/*` to the container without the `/api` prefix through `forward` in [`container.server.ts`](../../src/lib/container.server.ts).

## Secrets

The app reads its secrets from the `logdog` project in [Infisical](https://infisical.com): `just start` and every stage other than `production` use the `dev` environment. A local `.env` replaces Infisical for every stage except `production`, so someone without Infisical access can write the keys to `.env` and run `just start`. The keys are `OPENROUTER_API_KEY`, `OPENROUTER_MODEL`, and `SECRET_KEY`. `alchemy.run.ts` derives `OPENROUTER_REFERER` and `OPENROUTER_TITLE` from the stage instead ([decision 0006](../decisions/0006-derive-openrouter-attribution.md)).

The Worker passes these keys and the two derived ones to the container as environment variables. Neither holds data credentials: D1 and R2 are bindings, and the container reaches them through the [data bridge](#data-bridge).

## Databases

Logdog has two D1 databases. See [decision 0004](../decisions/0004-d1-r2-and-data-bridge.md).

| Binding    | Name (production) | Holds                                                                   | Schema                                                                      |
| ---------- | ----------------- | ----------------------------------------------------------------------- | --------------------------------------------------------------------------- |
| `DATABASE` | `logdog`          | Accounts, revoked tokens, assets, log groups, files, processes, chats   | [`schema.ts`](../../src/lib/database/schema.ts), `migrations/`              |
| `MEGABASE` | `logdog-megabase` | One table per parsed log, created at runtime, and the `tables` registry | [`megabase.ts`](../../src/lib/database/megabase.ts), `migrations-megabase/` |

- Change a schema file, then write a migration with `bun x drizzle-kit generate` for the main database or `bun x drizzle-kit generate --config drizzle.megabase.config.ts` for the megabase. Alchemy applies pending migrations on the next `just start` or `just deploy`.
- Store lowercase text UUIDs, ISO 8601 UTC timestamps with milliseconds (`strftime('%Y-%m-%dT%H:%M:%fZ','now')`), JSON as text, booleans as `0` and `1`, and bytes as hex text.
- D1 has no interactive transactions or row locks. Write related statements in one `with database.batch()` block; add `batch.guard(...)` to abort the batch when a condition no longer holds. A parse job claims its process with one conditional `UPDATE ... RETURNING`, and its completion batch is guarded on the process still running.
- D1 limits a statement to 100 KB and 100 bound parameters, so bulk inserts pass rows as one JSON array read with `json_each(?)` through `batch.insert_json`.
- SQLite matches column names case-insensitively. The orchestrator renames columns that differ only in case, such as `Timestamp` beside `timestamp`, to `Timestamp_2`.
- Chat SQL is parsed and validated by [`sql.py`](../../src/backend/lib/sql.py), then runs only on the megabase.

## Data Bridge

The Python container cannot use Worker bindings, so it reaches D1 and R2 through the Worker. When the container starts, `Server` in [`container.server.ts`](../../src/lib/container.server.ts) intercepts its requests to `http://192.0.2.1`, the `LOGDOG_DATA_URL` it receives, and hands them to the `DataBridge` entrypoint, which serves them with `env.DATABASE`, `env.MEGABASE`, and `env.BUCKET` through [`data-bridge.server.ts`](../../src/lib/data-bridge.server.ts). The address is reserved for documentation, so the requests never reach a real host.

| Request                                    | Body                                                | Response                                                                                  |
| ------------------------------------------ | --------------------------------------------------- | ----------------------------------------------------------------------------------------- |
| `POST /main/query`, `POST /megabase/query` | `{"sql": "...", "params": [...]}`                   | `{"rows": [{...}], "changes": 0}`                                                         |
| `POST /main/batch`, `POST /megabase/batch` | `{"statements": [{"sql": "...", "params": [...]}]}` | `{"results": [{"rows": [...], "changes": 0}]}`, applied atomically                        |
| `GET /objects/<key>`                       |                                                     | Object bytes with `ETag`, `Content-Type`, and `Content-Length`; `404` when missing        |
| `HEAD /objects/<key>`                      |                                                     | The same headers                                                                          |
| `PUT /objects/<key>`                       | Object bytes with `Content-Type`                    | `{"etag": "..."}`                                                                         |
| `DELETE /objects/<key>`                    |                                                     | `204`                                                                                     |
| `GET /objects?prefix=&cursor=`             |                                                     | `{"objects": [{"key", "size", "etag", "uploaded"}], "cursor": "...", "truncated": false}` |

Parameters are JSON values: strings, numbers, `null`, and booleans, bound as `0` and `1`. A rejected statement returns `500` with `{"error": "..."}`, and nothing in its batch is applied. [`database.py`](../../src/backend/lib/database.py) and [`storage.py`](../../src/backend/lib/storage.py) speak this protocol. Uploads are stored under their asset ID.

## Tests

- `just test` runs the TypeScript suites in `tests/*.test.ts` with Bun and the Python suites in `tests/test_*.py` with `unittest`. Neither needs `just start` or Docker.
- TypeScript tests use an in-memory `bun:sqlite` database with the migrations applied ([`tests/helpers/sqlite.ts`](../../tests/helpers/sqlite.ts)) and an in-memory R2 bucket ([`tests/helpers/bucket.ts`](../../tests/helpers/bucket.ts)).
- Python tests import [`tests/helpers/fixtures.py`](../../tests/helpers/fixtures.py) first. It sets `LOGDOG_DATA_URL=sqlite:`, so `connect()` opens in-memory databases with the migrations applied and storage keeps objects in memory; `fixtures.reset()` empties both. [`test_workflow.py`](../../tests/test_workflow.py) uploads a sample, parses it without OpenRouter, queries it, and deletes it.

## Checks

- `just check` runs lint fixes, formatting, and type checks for TypeScript (`bun lint --fix`, `bun fmt`, `bun check --no-script`) and Python (`ruff check --fix`, `ruff format`, `ty check`). It can rewrite files.
- `just secure` runs the [security checks](security-checks.md).
- The [Quality Gate](../../.github/workflows/test.yml) runs `just check` and `just test` on pull requests and before every deployment.
