# 0012. One Megabase per Log Group

- Status: Accepted
- Date: 2026-12-24

## Context

Every log group's parsed tables shared one D1 database, the megabase. Users and the AI write their own SQL against it, so only the query checks kept one group's data from another, and all groups shared its 10 GB and its one query at a time. The user asked on December 24, 2026 to give each log group its own Durable Object and to keep parsing in the container.

## Decision

- **Storage**: The `Megabase` Durable Object class holds one log group's parsed tables in its own SQLite database, addressed by the group's ID. The data bridge's `megabase/<group>` paths forward a request to that object, which runs the SQL beside its data. This replaces the `MEGABASE` D1 database in [decision 0004](0004-d1-r2-and-data-bridge.md); the rest of that decision stands.
- **Schema**: The Python server creates the table registry with a group's first table, so the object needs no migrations and an unused group stores nothing.
- **Deletion**: Deleting a log group clears its object, which frees all of its storage.
- **Query Checks**: The SQL validator stays. A query can now only reach its own group's tables, but it must still not change them.
- **Parsing**: It stays in the container. Durable Objects run JavaScript, so moving it would mean rewriting the Python parsers for a runtime with less memory.

### Alternatives Considered

- **One D1 database per log group.** It separates groups as well, but the Worker would have to create databases at runtime through the Cloudflare API and could not bind them.
- **One object per parsed table.** Chat queries join a group's tables, which one object cannot do across others.

## Consequences

- Each group has its own 10 GB, and a slow query delays only its own group.
- Cloudflare stops a query after 30 seconds of processing time, and restarts that group's object when it does. Its stored data is not affected.
- Durable Objects have no export like D1's. The uploads stay in R2, so parsing a file again rebuilds its tables.
- The old `logdog-megabase` database stays in the production stack, unused, until its copy is confirmed.
