# 0013. Name the Container for Its Work

- Status: Accepted
- Date: 2026-12-26

## Context

The container was `logdog-backend`, on a Durable Object class named `Server`. The two names differed for one thing, and neither said what it does. [Decision 0010](0010-python-backend-folder.md) kept them, because renaming them would replace live resources.

## Decision

The container is `logdog-analyzer`, on the `Analyzer` class behind the `ANALYZER` binding. It parses files, answers questions about them, and writes insights and reports. The Python code stays in `src/backend/`.

Alchemy cannot rename a container application, and Cloudflare allows one application for each Durable Object namespace. The new container is therefore a new resource, and production switches in three deployments:

1. Add `Analyzer` beside `Server`, send requests to it, and lift the App's removal protection.
2. Remove `Server` and its container.
3. Restore the protection.

`Server` stored nothing, so nothing is copied. The database, bucket, and `Megabase` objects are untouched, and the first two stay protected throughout.

## Consequences

- Requests always have a container to reach during the switch. A parse that runs during the switch can be marked as failed, as with any deployment that changes the image, and can be run again.
- This replaces the container names in decisions [0002](0002-single-project.md), [0003](0003-alchemy-and-infisical.md), and [0010](0010-python-backend-folder.md).
