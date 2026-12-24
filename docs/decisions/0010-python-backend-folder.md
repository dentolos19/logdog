# 0010. Python Backend Folder

- Status: Accepted
- Date: 2026-12-24

## Context

[Decision 0002](0002-single-project.md) put the Python API in `src/server/`, beside `src/server.ts`, the Worker's entry. The two names look like one thing but run in different places. Skywander, the other app with a Python container, keeps its Python code in `src/backend/`. The owner asked for one structure across the projects.

## Decision

The Python API moves to `src/backend/`, with its `Dockerfile`. Test helpers move to `tests/helpers/`, away from the tests. The rest of decision 0002 stands.

The `Server` Durable Object class, the `SERVER` binding, and the `logdog-backend` container keep their names, because renaming them would replace live resources.

## Consequences

- `server` now means the Worker or the container class, and `backend` the Python code.
- The next deployment builds a new image, because the files' paths inside it changed.
