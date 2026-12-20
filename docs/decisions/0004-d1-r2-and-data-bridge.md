# 0004. Store Data in D1 and R2 Through a Data Bridge

- Status: Accepted
- Date: 2026-12-20

## Context

Logdog kept accounts, log groups, and processes in one Neon Postgres database, the parsed tables in a second one called the megabase, and uploads in Neon's S3-compatible storage, all reached with credentials passed from the Worker to the Python container. Tekong and Denizen keep their data in D1 and R2. The user asked on December 20, 2026 to move Logdog to D1 and R2 as well.

D1 is SQLite: it has no interactive transactions, row locks, `jsonb`, or case-sensitive column names, and it limits a statement to 100 KB and each database to 10 GB. Cloudflare Containers cannot use Worker bindings.

## Decision

- **Two Databases**: The main tables go to the `DATABASE` D1 database and the parsed tables to `MEGABASE`, as before. Parsed tables are created at runtime and queried with user-written and AI-written SQL, so keeping them apart means chat SQL can never reach accounts, password hashes, or tokens, whatever the validator misses, and their volume cannot fill the main database's 10 GB. Only the megabase's `tables` registry is migrated.
- **Schema**: [Drizzle](https://orm.drizzle.team) defines both schemas and generates their SQL migrations, which Alchemy applies. The Python server writes raw SQL. UUIDs are lowercase text, timestamps ISO 8601 UTC text with milliseconds, JSON text, booleans `0` and `1`, and bytes hex text.
- **Objects**: A private R2 bucket keeps each upload under its asset ID, the same keys as the old `main` bucket.
- **Concurrency**: Related writes run as one atomic batch, with guard statements that abort it when a condition no longer holds. A parse job claims its queued process with one conditional `UPDATE ... RETURNING`, and its final batch, which records the tables and completes the process, is guarded on the process still running, so a file deleted mid-parse leaves no orphaned rows. Logdog had no advisory locks, so no lease rows are needed.
- **Data Bridge**: The Worker serves the container's requests to `192.0.2.1` with its D1 and R2 bindings, over a small JSON protocol for queries, batches, and objects. Neither the Worker nor the container holds data credentials.
- **Parsed Columns**: Columns that differ only in case are renamed, such as `Timestamp` to `Timestamp_2`, since SQLite would reject them in one table. The chat SQL validator still parses with the Postgres grammar and allows SQLite's date and JSON functions.

### Alternatives Considered

- **One D1 database.** It halves the bindings and migrations, but puts runtime-created, user-queried tables beside the accounts and shares one 10 GB limit.
- **Keep Neon.** It needs no rewrite, but keeps database and storage credentials in two runtimes and a provider outside Alchemy.
- **Give the container D1 and R2 API tokens.** The REST API is slower than bindings and would put account-wide credentials in the container.

## Consequences

- SQLAlchemy, Alembic, `psycopg`, `boto3`, and Docker Compose are gone, and both test suites run on in-memory SQLite without services.
- The chat assistant writes SQLite. Postgres-only functions pass validation but fail when run.
- D1 stops a query after 30 seconds instead of the old five-second Postgres timeout.
- The production data must be copied from Neon before the cutover in the [migration plan](../plans/2026-12-20-alchemy-d1-r2-migration.md).
