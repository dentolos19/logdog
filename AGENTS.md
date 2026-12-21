# Agent Instructions

Logdog parses uploaded log files of any format into queryable tables and lets users explore them with tables, an AI chat assistant, and generated reports. It runs on Cloudflare Workers at [logdog.dennise.me](https://logdog.dennise.me), with the Python server in Cloudflare Containers.

## Commands

- `just setup`: Install dependencies.
- `just install`: Install Bun and uv dependencies from the lockfiles and generate the route tree.
- `just start`: Run the app, both D1 databases, R2, and the server container locally with `alchemy dev` on port 3000.
- `just check`: Lint, format, and type-check TypeScript and Python. It can rewrite files.
- `just test`: Run the TypeScript and Python test suites against in-memory SQLite.
- `just secure`: Scan for leaked secrets, vulnerable dependencies, unsafe workflows, and risky code. See [Security Checks](docs/guides/security-checks.md).
- `just plan`: Preview what `just deploy` would create, replace, or change.
- `just drift`: Check whether the deployed resources differ from the state, without repairing them. Weekly in CI.
- `just deploy`: Create or update every resource, apply migrations, and deploy with Alchemy, using secrets from Infisical. Set `environment=<name>` to deploy another stage.
- `just destroy`: Delete every resource of a stage. Refuses to run without an explicit `environment`.

## Stack

TanStack Start, React, TypeScript, Tailwind CSS, and shadcn/ui on Cloudflare Workers, deployed with Alchemy and Infisical; a FastAPI server in Cloudflare Containers (`src/server/`) that reaches the data through the Worker; two D1 databases with Drizzle migrations; a private R2 bucket; OpenRouter; and Bun, uv, and Just for tooling.

## Rules

- Run every command from the repository root.
- Define the main tables in [`src/lib/database/schema.ts`](src/lib/database/schema.ts) and the parsed-table registry in [`src/lib/database/megabase.ts`](src/lib/database/megabase.ts), then generate migrations with `bun x drizzle-kit generate` or `bun x drizzle-kit generate --config drizzle.megabase.config.ts`. Parsed tables themselves are created at runtime.
- The Python server writes SQLite through the data bridge with raw SQL: lowercase text UUIDs, ISO 8601 timestamps with milliseconds, JSON as text, and related writes in one `batch()`. See [decision 0004](docs/decisions/0004-d1-r2-and-data-bridge.md).
- Declare every app secret in the Worker's `env` in [`alchemy.run.ts`](alchemy.run.ts) and in the `dev` and `prod` environments of the `logdog` Infisical project ([0003](docs/decisions/0003-alchemy-and-infisical.md)). Derive values that follow from the stage, such as the OpenRouter referer and title, in `alchemy.run.ts` instead ([0006](docs/decisions/0006-derive-openrouter-attribution.md)).
- Use the files in [`samples`](samples) to exercise the parsers.
- Keep temporary scripts, logs, and downloads under the gitignored `.tmp/` directory.

## Documentation

- [Product Specifications](PRODUCT.md)
- [Design System](DESIGN.md)
- [Documentation Guidelines](docs/README.md)
- [Local Development](docs/guides/development.md)
- [Deployment](docs/guides/deployment.md)
- [Security Checks](docs/guides/security-checks.md)
