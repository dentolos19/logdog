# Product Specifications

## Purpose

Logdog turns raw log files into structured, queryable tables without format-specific configuration. Users upload logs in any format, and Logdog detects their structure, normalizes them into tables, and helps users analyze them with an AI assistant and generated reports.

## Users

- Engineers and operators who need to debug or investigate incidents from heterogeneous log files.
- Analysts who work with equipment, sensor, and process logs, such as the semiconductor manufacturing examples in [`samples`](samples).

## Core Features

### Accounts

- Users register and sign in with an email address and password. Sessions use access and refresh tokens in cookies that scripts cannot read, and refresh tokens are revoked on sign-out. When a session ends, the sign-in page says so and leads back to the page the user was on.
- Every log group belongs to one user, and all data access is scoped to the owner.

### Log Groups and Uploads

- Users organize uploads into log groups that they can create, rename, and delete.
- A log group without files offers a sample log to try.
- Users upload one or more files to a log group. Each upload is queued as a background process whose progress appears in the Processes tab.
- Original files are kept in object storage and can be downloaded or deleted.

### Parsing

- A preprocessor expands archives and workbooks and classifies each file before selecting a parser pipeline.
- Pipelines cover structured, semi-structured, and unstructured text through an AI-assisted universal parser, a raw ingest fallback, and a binary parser that extracts metadata and printable text.
- Parsed records are stored as tables in a separate parsed-table database, and the parser's confidence is recorded with each process.
- A file that failed can be parsed again. Its earlier tables stay until the new run succeeds, and a file that is already queued or processing cannot be queued twice.

### Upload Limits

Uploads are checked as a batch before any file is saved. Archives and workbook contents share limits for member size, member count, total expanded bytes, and nesting depth. If a limit is exceeded or an archive member is malformed, processing fails instead of silently omitting or truncating data. The `LOGDOG_MAX_ARCHIVE_MEMBER_SIZE`, `LOGDOG_MAX_ARCHIVE_MEMBERS`, `LOGDOG_MAX_ARCHIVE_TOTAL_SIZE`, and `LOGDOG_MAX_ARCHIVE_DEPTH` environment variables control these limits. `LOGDOG_MAX_XLSX_ROWS_PER_SHEET` and `LOGDOG_MAX_XLSX_CELLS_PER_SHEET` also limit workbook rows and cells.

`LOGDOG_MAX_AI_BATCHES` limits the AI calls that extract rows for one file or archive, 100 by default at up to 20 records each, and these calls stop after eight minutes. Records beyond either limit are parsed without the AI, and the process lists a warning. A table holds up to 100 columns, so further fields go to its `extra` column, and tables from binary files hold only the first 256 KB and 500,000 characters of text; the original file stays complete.

### Data Exploration

- The Data tab lists the parsed tables of a log group, with per-table data views and AI-generated table summaries.
- A table's page searches and filters its first rows by text, field, and UTC time range.
- Tables can be downloaded as CSV or XLSX, and the rows that match the filters as CSV or JSON. Downloads always include every row. A table with more rows than an Excel sheet holds can only be downloaded as CSV.

### Chat Assistant

- Each log group has a persistent chat in which an AI assistant lists available tables, runs SQL queries, and renders charts, tables, and statistics as widgets.

Chat SQL queries are read-only and may reference only tables belonging to the current log group, including inside subqueries and common table expressions. A restricted set of built-in aggregate, date, text, numeric, and window functions is supported. Custom functions, custom operators, and database metadata queries are rejected. Queries run on the separate parsed-table database, so they can never reach accounts or other metadata. Results are limited to 500 rows, and D1 stops any query after 30 seconds.

### Reports

- The Report tab generates an AI insight report with a summary, severity, top errors, a root cause hypothesis, a log sequence narrative, anomalies, and recommendations.
- Users can download a workbook of the log group, with a summary sheet and one sheet for each table, up to 10,000 rows each. Once the AI report exists, they can download it as a Word document that also lists the tables and their rows.

### Dashboard

- The dashboard shows totals for log groups, files, and rows, process status counts, average parser confidence, and the distribution of file formats.
- Until the first file is uploaded, it shows the steps to get started instead.
- It lists the newest files and log groups, each with a link, and the files whose latest run failed, with the reason.

## Out of Scope

- Streaming ingestion or connecting live log sources. Logs enter Logdog only through file uploads.
