# Product Specifications

## Purpose

Logdog turns raw log files into structured, queryable tables without format-specific configuration. Users upload logs in any format, and Logdog detects their structure, normalizes them into tables, and helps users analyze them with an AI assistant and generated reports.

## Users

- Engineers and operators who debug or investigate incidents from heterogeneous log files.
- Analysts who work with equipment, sensor, and process logs, such as the semiconductor manufacturing examples in [`samples`](samples).

## Core Features

- **Accounts**: Users register and sign in with an email address and password. Signing out revokes the session. When a session ends, the sign-in page says so and leads back to the page the user was on. See [0008](docs/decisions/0008-keep-session-tokens-in-http-only-cookies.md).
- **Log Groups**: Users organize uploads into log groups that they can create, rename, and delete. Every group belongs to one user, and only its owner can reach its data. A group without files offers a sample log to try.
- **Uploads**: Users upload one or more files to a group, each parsed in the background with its progress in the Processes tab. Original files are kept and can be downloaded or deleted.
- **Parsing**: Archives and workbooks are expanded, and each file goes to an AI-assisted parser for text of any structure, a raw fallback, or a binary parser that extracts metadata and printable text. Each process records the parser's confidence. A failed file can be parsed again: its earlier tables stay until the new run succeeds, and a file already queued or processing cannot be queued twice.
- **Data Exploration**: The Data tab lists a group's tables with AI-generated summaries. A table's page searches and filters its first rows by text, field, and UTC time range. Tables download as CSV or XLSX, and the rows that match the filters as CSV or JSON. Downloads always include every row, so a table with more rows than an Excel sheet holds only downloads as CSV.
- **Chat Assistant**: Each group has one persistent chat in which an AI assistant lists its tables, runs SQL queries, and shows charts, tables, and statistics.
- **Reports**: An AI insight report gives a summary, severity, top errors, a root cause hypothesis, a log sequence narrative, anomalies, and recommendations. It downloads as a Word document that also lists the tables and their rows. A workbook of the group, with a summary sheet and up to 10,000 rows of each table, needs no report.
- **Dashboard**: Totals for log groups, files, and rows, process status counts, average parser confidence, and the distribution of file formats, with links to the newest files and groups and the reason each failed file's latest run failed. Until the first upload, it shows the steps to get started instead.

## Limits

- An upload takes up to 20 files and 25 MB in total. An archive holds up to 100 files of 10 MB each and 50 MB in total, nested two levels deep, and a workbook sheet up to 10,000 rows and 200,000 cells. An upload is checked as a whole before any file is saved. An archive or workbook that is over a limit or malformed fails instead of losing data silently. The limits are constants in [`orchestrator.py`](src/backend/parsers/orchestrator.py).
- The AI extracts rows for one file or archive in up to 100 calls of up to 20 records each, within eight minutes. Records beyond that are parsed without the AI, and the process lists a warning.
- A table holds up to 100 columns, and further fields go to its `extra` column. Tables from binary files hold only the first 256 KB and 500,000 characters of text; the original file stays complete.
- Chat queries are read-only and reach only the current group's tables, including inside subqueries and common table expressions. They may use common aggregate, date, text, numeric, and window functions, but no custom functions, custom operators, or database metadata. Results stop at 500 rows, and Cloudflare stops a query after 30 seconds of processing.

## Scope

- Logs enter Logdog only through file uploads. There is no streaming ingestion or connection to live log sources.
