<img alt="Logdog" src="docs/banner.png">

[![Website: logdog.dennise.me](https://img.shields.io/badge/Website-logdog.dennise.me-f5f500?style=flat-square)](https://logdog.dennise.me)

---

Logdog turns raw log files of any format into tables you can query, without parsing rules. Engineers and analysts can then chart them, ask an AI assistant about them, and generate reports.

> [!NOTE]
> This is a concept project and is not for use in real situations.

<img alt="Raw logs turned into a table in Logdog" src="docs/demo.png">

## Features

- **Log Groups**: Organize uploads and keep the original files.
- **Parsing**: Detect the structure of text, binary, archive, and workbook files.
- **Tables**: Browse the results and download them as CSV or XLSX.
- **Chat Assistant**: Ask questions and get charts, tables, and statistics.
- **Reports**: Generate root cause reports and export them to Word.

## Development

You need:

- [Bun](https://bun.sh) 1.5 or newer
- [uv](https://docs.astral.sh/uv) with Python 3.13
- [Docker](https://www.docker.com)
- [Just](https://just.systems)

```sh
just setup
just start
```

Then open http://localhost:3000.

Secrets come from Infisical or a `.env` file. Set them up first by following [Local Development](docs/guides/development.md).

## Documentation

- [Local Development](docs/guides/development.md)
- [Deployment](docs/guides/deployment.md)
- [Security Checks](docs/guides/security-checks.md)
- [Agent Instructions](AGENTS.md)

## License

Licensed under the [MIT License](LICENSE).
