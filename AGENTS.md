# Agent Instructions

Logdog parses uploaded log files of any format into queryable tables and lets users explore them with tables, an AI chat assistant, and generated reports. It runs as a Cloudflare Worker with a D1 database, a Durable Object for each log group's parsed tables, and an R2 bucket, and its Python server in `src/backend` runs in a Cloudflare Container.

## Commands

- `just check`: Lints, formats, and type checks TypeScript and Python. It can rewrite files.
- `just test`: Runs every test. It needs no services.
- `bun test tests/<topic>.test.ts`: Runs one TypeScript test file.
- `uv run --locked python -m unittest discover -s tests -p test_<topic>.py`: Runs one Python test file.
- `just secure`: Runs the [security checks](docs/guides/security-checks.md). It needs Docker and uv.

## Rules

- Pushing to `main` deploys production.
- Restart `just start` after changing Python code. The server runs only from its image, so hot reload keeps the old code.
- Follow the SQLite conventions in [Local Development](docs/guides/development.md#databases) when changing a database or writing SQL in Python.
- Rate limiter `namespaceId`s are shared by every Worker in the Cloudflare account. Logdog uses the 1200s.

## Documentation

- [Product Specifications](PRODUCT.md)
- [Design System](DESIGN.md)
- [Documentation Guidelines](docs/README.md)
- [Local Development](docs/guides/development.md)
- [Deployment](docs/guides/deployment.md)
- [Security Checks](docs/guides/security-checks.md)
