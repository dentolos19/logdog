<img alt="Logdog" src="banner.png">

---

Logdog turns raw log files of any format into structured, queryable tables without format-specific configuration. It is built for engineers, operators, and analysts who investigate incidents across heterogeneous equipment, sensor, process, and service logs.

Users upload logs into log groups, and Logdog detects their structure, normalizes them into tables, and helps users analyze them with an AI chat assistant and generated reports.

## Features

- **Log Groups**: Organize uploads into groups and keep the original files in object storage.
- **Parsing**: Detect structure with AI-assisted, raw, and binary pipelines that expand archives and workbooks.
- **Data Exploration**: Browse parsed tables with summaries and download them as CSV or XLSX.
- **Chat Assistant**: Ask questions that run read-only SQL and render charts, tables, and statistics.
- **Reports**: Generate insight reports with root cause hypotheses and export them as Word documents.
- **Dashboard**: Track totals, process status, parser confidence, and detected formats.

## Tech Stack

- [TanStack Start](https://tanstack.com/start/latest) with [React](https://react.dev) for the web app and its routes.
- [Cloudflare Workers](https://developers.cloudflare.com/workers) for hosting, with [Containers](https://developers.cloudflare.com/containers) running the server behind a Durable Object.
- [shadcn/ui](https://ui.shadcn.com) and [Tailwind CSS](https://tailwindcss.com) for the interface.
- [FastAPI](https://fastapi.tiangolo.com) for the server API and parsing pipelines.
- [SQLAlchemy](https://www.sqlalchemy.org) and [Alembic](https://alembic.sqlalchemy.org) with [PostgreSQL](https://www.postgresql.org) for accounts, log groups, and parsed tables.
- [OpenRouter](https://openrouter.ai) for AI-assisted parsing, chat, and reports.
- [Bun](https://bun.sh) and [uv](https://docs.astral.sh/uv) for dependencies, checks, and tests.

## Getting Started

### Prerequisites

- [Bun](https://bun.sh) 1.4 or newer
- [uv](https://docs.astral.sh/uv)
- [Just](https://just.systems)
- [Docker](https://docs.docker.com/get-started/get-docker) with Docker Compose

### Setup

1. Copy the app environment template and fill in `OPENROUTER_API_KEY`.

   ```sh
   cp src/app/.env.template src/app/.env
   ```

2. Copy the server environment template and fill in `OPENROUTER_API_KEY` and `SECRET_KEY`.

   ```sh
   cp src/server/.env.template src/server/.env
   ```

3. Install dependencies, then create the local databases and apply migrations.

   ```sh
   just setup
   ```

4. Start the app and the server, then open `http://localhost:3000`.

   ```sh
   just start
   ```

## Documentation

- [Agent Instructions](AGENTS.md)
- [Product Specifications](PRODUCT.md)
- [Design System](DESIGN.md)
- [Documentation Guidelines](docs/README.md)
- [Cloudflare Development](docs/guides/cloudflare.md)

## License

Licensed under the [MIT License](LICENSE).
