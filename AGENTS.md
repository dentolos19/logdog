# Agent Instructions

Logdog parses uploaded log files of any format into queryable tables and lets users explore them with tables, an AI chat assistant, and generated reports.

## Commands

Run every command from the repository root. Local commands start PostgreSQL and an S3 mock with Docker Compose.

- `just setup`: Install dependencies, start Compose, and apply migrations. Use `just setup prerun` to leave Compose running.
- `just install`: Install dependencies for the app with Bun and for the server with uv.
- `just start`: Start Compose, then run the app and the server together.
- `just build`: Build the app and its container.
- `just check`: Lint, format, and type check the app with Bun, and the server with Ruff and ty.
- `just test`: Run the app tests with Bun and the server tests with `unittest`.
- `just migrate`: Create the local databases and apply Alembic migrations to both databases.
- `just deploy`: Build, migrate, and deploy the Worker with combined app and server secrets. Use `just environment=production deploy` to select the `.env.production` files.

## Stack

TanStack Start on Cloudflare Workers with a Durable Object that fronts a server container in [`src/app`](src/app); FastAPI with SQLAlchemy, Alembic, PostgreSQL, S3-compatible storage, and OpenRouter in [`src/server`](src/server).

## Rules

- Define the main database models in [`src/server/src/lib/models.py`](src/server/src/lib/models.py) and the parsed-table store models in [`src/server/src/lib/megabase_models.py`](src/server/src/lib/megabase_models.py). Generate Alembic migrations into `src/server/migrations/versions/`.
- Declare Worker bindings and secrets in [`src/app/cloudflare.config.ts`](src/app/cloudflare.config.ts), and list each secret in the matching `.env.template`.
- Use the files in [`samples`](samples) to exercise the parsers.

## Documentation

- [Product Specifications](PRODUCT.md).
- [Design System](DESIGN.md).
- [Documentation Guidelines](docs/README.md).
- [Cloudflare Development](docs/guides/cloudflare.md).
