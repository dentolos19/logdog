# Agent Instructions

Logdog parses uploaded log files of any format into queryable tables and lets users explore them with tables, an AI chat assistant, and generated reports. It runs as a Cloudflare Worker that fronts a Python server container.

## Commands

- `just setup`: Install dependencies, then create the local databases and apply migrations with Docker Compose.
- `just install`: Install dependencies for the app with Bun and for the server with uv.
- `just start`: Start Docker Compose, then run the app and the server together.
- `just compose`: Start PostgreSQL and an S3 mock with Docker Compose, unless `CI=true`.
- `just decompose`: Stop Docker Compose, unless `CI=true`.
- `just build`: Build the app and its container.
- `just check`: Lint, format, and type check the app with Bun, and the server with Ruff and ty.
- `just test`: Run the app tests with Bun and the server tests with `unittest`.
- `just migrate`: Create the local databases and apply Alembic migrations to both databases.
- `just deploy`: Build, migrate, and deploy the Worker with combined app and server secrets. Use `just environment=production deploy` to select the `.env.production` files.

## Stack

TanStack Start on Cloudflare Workers with a Durable Object that fronts a server container in [`src/app`](src/app), and FastAPI with SQLAlchemy, Alembic, PostgreSQL, S3-compatible storage, and OpenRouter in [`src/server`](src/server).

## Rules

- Run every command from the repository root.
- Define the main database models in [`src/server/src/lib/models.py`](src/server/src/lib/models.py) and the parsed-table store models in [`src/server/src/lib/megabase_models.py`](src/server/src/lib/megabase_models.py). Generate Alembic migrations into `src/server/migrations/versions/`.
- Keep app values in `src/app/.env` and server values in `src/server/.env`. Declare each Worker secret in [`src/app/cloudflare.config.ts`](src/app/cloudflare.config.ts), [`deploy-secrets.py`](src/app/scripts/deploy-secrets.py), the matching `.env.template`, and the deployment workflow ([0001](docs/decisions/0001-per-project-env-files.md)).
- Use the files in [`samples`](samples) to exercise the parsers.

## Documentation

- [Product Specifications](PRODUCT.md)
- [Design System](DESIGN.md)
- [Documentation Guidelines](docs/README.md)
- [Cloudflare Development](docs/guides/cloudflare.md)
