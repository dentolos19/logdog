# Agent Instructions

Logdog parses uploaded log files of any format into queryable tables and lets users explore them with tables, an AI chat assistant, and generated reports. It runs on Cloudflare Workers at [logdog.dennise.me](https://logdog.dennise.me), with the Python server from `src/backend` in Cloudflare Containers.

## Commands

- `just check`: Lints, formats, and type-checks TypeScript and Python. It can rewrite files.
- `just test`: Runs the TypeScript and Python test suites against in-memory SQLite. Neither needs `just start` or Docker.
- `bun test tests/<topic>.test.ts`: Runs one TypeScript test file.
- `uv run --locked python -m unittest discover -s tests -p test_<topic>.py`: Runs one Python test file.
- `just secure`: Scans for leaked secrets, vulnerable dependencies, unsafe workflows, and risky code.

## Rules

- Run every command from the repository root.
- Define the main tables in [`src/lib/database/schema.ts`](src/lib/database/schema.ts) and the parsed-table registry in [`src/lib/database/megabase.ts`](src/lib/database/megabase.ts), then generate migrations with `bun x drizzle-kit generate` or `bun x drizzle-kit generate --config drizzle.megabase.config.ts`. Parsed tables themselves are created at runtime.
- The Python server writes SQLite through the data bridge with raw SQL: lowercase text UUIDs, ISO 8601 timestamps with milliseconds, JSON as text, and related writes in one `batch()`. See [decision 0004](docs/decisions/0004-d1-r2-and-data-bridge.md).
- Declare every app secret in the Worker's `env` in [`alchemy.run.ts`](alchemy.run.ts) and in the `dev` and `prod` environments of the `logdog` Infisical project ([0003](docs/decisions/0003-alchemy-and-infisical.md)). Derive values that follow from the stage, such as the OpenRouter referer and title, in `alchemy.run.ts` instead ([0006](docs/decisions/0006-derive-openrouter-attribution.md)).
- After changing Python code, restart `just start`, because the server runs only from its image.
- Use the files in [`samples`](samples) to exercise the parsers.
- Keep temporary scripts, logs, and downloads under the gitignored `.tmp/` directory.

## Documentation

- [Product Specifications](PRODUCT.md)
- [Design System](DESIGN.md)
- [Documentation Guidelines](docs/README.md)
- [Local Development](docs/guides/development.md)
- [Deployment](docs/guides/deployment.md)
- [Security Checks](docs/guides/security-checks.md)
