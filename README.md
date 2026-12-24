<img alt="Logdog" src="banner.png">

---

Logdog turns raw log files of any format into structured, queryable tables without format-specific configuration, then helps users analyze them with an AI chat assistant and generated reports. It is built for engineers, operators, and analysts who investigate incidents across equipment, sensor, process, and service logs.

## Features

- **Log Groups**: Organize uploads into groups and keep the original files in object storage.
- **Parsing**: Detect structure with AI-assisted, raw, and binary pipelines that expand archives and workbooks.
- **Data Exploration**: Browse parsed tables with summaries and download them as CSV or XLSX.
- **Chat Assistant**: Ask questions that run read-only SQL and render charts, tables, and statistics.
- **Reports**: Generate insight reports with root cause hypotheses and export them as Word documents.
- **Dashboard**: Track totals, process status, parser confidence, and detected formats.

## Tech Stack

- [TanStack Start](https://tanstack.com/start/latest) with [React](https://react.dev) for the web app and its routes.
- [shadcn/ui](https://ui.shadcn.com) and [Tailwind CSS](https://tailwindcss.com) for the interface.
- [FastAPI](https://fastapi.tiangolo.com) for the server API and parsing pipelines, running in [Cloudflare Containers](https://developers.cloudflare.com/containers) behind a Durable Object.
- [Cloudflare D1](https://developers.cloudflare.com/d1) for accounts and log groups, with [Drizzle](https://orm.drizzle.team) migrations, [Durable Objects](https://developers.cloudflare.com/durable-objects) for parsed tables, and [R2](https://developers.cloudflare.com/r2) for uploaded files.
- [Cloudflare Workers](https://developers.cloudflare.com/workers) for hosting, deployed with [Alchemy](https://alchemy.run) and secrets from [Infisical](https://infisical.com).
- [OpenRouter](https://openrouter.ai) for AI-assisted parsing, chat, and reports.
- [Bun](https://bun.sh) and [uv](https://docs.astral.sh/uv) for dependencies, checks, and tests.

## Getting Started

### Prerequisites

- [Bun](https://bun.sh) 1.5 or newer
- [uv](https://docs.astral.sh/uv) with Python 3.13
- [Docker](https://www.docker.com) for the server container and `just secure`
- [Just](https://just.systems)

### Setup

1. Install dependencies.

   ```sh
   just setup
   ```

2. Connect Alchemy to the `logdog` project in Infisical. Without Infisical access, copy `.env.template` to `.env` and fill in your own or the owner's secrets.

   ```sh
   bunx alchemy profile edit --add Infisical
   ```

3. Start the app and open `http://localhost:3000`.

   ```sh
   just start
   ```

## Documentation

- [Agent Instructions](AGENTS.md)
- [Product Specifications](PRODUCT.md)
- [Design System](DESIGN.md)
- [Documentation Guidelines](docs/README.md)
- [Local Development](docs/guides/development.md)
- [Deployment](docs/guides/deployment.md)
- [Security Checks](docs/guides/security-checks.md)

## License

Licensed under the [MIT License](LICENSE).
