# 0002. Single Project With One Server Container

- Status: Accepted
- Date: 2026-12-20

## Context

Logdog was two projects: the TanStack Start app in `src/app` with its own `package.json`, and the FastAPI server in `src/server` with its own `pyproject.toml`, Alembic migrations, and Docker Compose services. Each had its own environment files, ignore files, and commands, and local development ran the Python server on the host while production ran it in a Cloudflare Container. Tekong and Denizen, the user's other Cloudflare apps, are single projects. The user asked on December 20, 2026 to restructure Logdog the same way.

## Decision

- **Layout**: The app lives at the repository root (`package.json`, `src/`, `tests/`), and the server's modules move to `src/server/` beside its `Dockerfile`. `pyproject.toml`, `uv.lock`, and `.python-version` sit at the root, and one `tests/` folder holds the Bun and Python suites. One `Justfile`, `.gitignore`, and `.dockerignore` serve both.
- **Server**: The whole Python API stays one container application on the `Server` Durable Object class with one `standard-1` instance named `singleton`, as before. It was `logdog-server` and is `logdog-backend` since the cutover in [0003](0003-alchemy-and-infisical.md). It runs in its container in development too, so local and deployed runs share one path.

### Alternatives Considered

- **Keep two projects.** Each would keep its own tooling, but every change to a shared contract touches two configurations, and the app could not run the server the way production does.
- **Split the API across several container instances.** Parse jobs run on a thread pool in one process, and one instance is enough for the current load.

## Consequences

- Commands run from the repository root, and the Docker build context is the root.
- Local development needs Docker for the server container, but no longer Docker Compose.
- A restart of the single instance interrupts running parse jobs, which the user can start again.
