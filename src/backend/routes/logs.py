from __future__ import annotations

import csv
import io
import json
import logging
import os
import re
import time
import uuid
from collections import Counter
from datetime import UTC, datetime
from typing import Any
from urllib.parse import quote

from docx import Document
from docx.shared import Pt
from fastapi import (
    APIRouter,
    BackgroundTasks,
    Depends,
    File,
    HTTPException,
    UploadFile,
    status,
)
from fastapi.responses import Response, StreamingResponse
from openpyxl import Workbook
from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE, WriteOnlyCell
from openpyxl.chart import BarChart, Reference
from openpyxl.styles import Font
from pydantic import BaseModel, Field

from lib.ai import get_generative_model
from lib.database import (
    Database,
    Row,
    SqlError,
    connect,
    get_database,
    megabase,
)
from lib.megabase import all_records, count_rows, sample_rows
from lib.megabase import describe_table as megabase_describe_table
from lib.sql import QueryValidationError, check_sqlite_query, prepare_query
from lib.storage import delete_file, download_file, upload_file
from parsers.extra_grouping import group_rows_by_extra
from parsers.orchestrator import (
    create_process,
    drop_tables,
    enqueue_process,
    file_table_names,
    forget_tables,
    mark_process_failed,
)
from routes.auth import get_current_user

router = APIRouter(prefix="/logs", tags=["logs"])
logger = logging.getLogger(__name__)


class MessageResponse(BaseModel):
    message: str


class CreateLogGroupRequest(BaseModel):
    name: str = Field(max_length=200)
    profile_name: str | None = "default"


class UpdateLogGroupRequest(BaseModel):
    name: str = Field(max_length=200)
    profile_name: str | None = None


class CreateProcessRequest(BaseModel):
    file_ids: list[str] | None = Field(default=None, max_length=1000)


class LogGroupResponse(BaseModel):
    id: str
    user_id: str
    name: str
    profile_name: str | None
    created_at: datetime
    file_count: int = 0
    table_count: int = 0


class LogFileResponse(BaseModel):
    id: str
    group_id: str
    asset_id: str
    name: str
    size: int
    content_type: str
    created_at: datetime


class LogProcessResponse(BaseModel):
    id: str
    group_id: str
    file_id: str | None
    status: str
    classification: dict[str, Any] | None
    result: dict[str, Any] | None
    error: str | None
    created_at: datetime
    updated_at: datetime


class FileProcessOutcomeResponse(BaseModel):
    file_id: str
    filename: str
    process_id: str | None
    status: str
    error: str | None = None


class UploadFilesResponse(BaseModel):
    process_ids: list[str]
    status: str
    files: list[LogFileResponse]
    outcomes: list[FileProcessOutcomeResponse]


class ProcessEnqueuedResponse(BaseModel):
    process_ids: list[str]
    status: str
    errors: list[str] = Field(default_factory=list)


class PersistedMessagesResponse(BaseModel):
    messages: list[dict[str, Any]]


class ReplaceMessagesRequest(BaseModel):
    messages: list[dict[str, Any]]


class ReplaceMessagesResponse(BaseModel):
    saved_messages: int


class ChatRequest(BaseModel):
    message: str = Field(max_length=20_000)
    history: list[dict[str, Any]] = Field(default_factory=list, max_length=500)


class LogInsightReport(BaseModel):
    summary: str
    severity: str
    top_errors: list[str] = Field(default_factory=list)
    root_cause_hypothesis: str
    log_sequence_narrative: str
    recommendations: list[str] = Field(default_factory=list)
    anomalies: list[str] = Field(default_factory=list)


class TableSummaryResponse(BaseModel):
    summary: str
    key_observations: list[str] = Field(default_factory=list)
    severity: str
    next_actions: list[str] = Field(default_factory=list)
    errors_or_anomalies: list[str] = Field(default_factory=list)


class QueryRequest(BaseModel):
    sql: str


class FilteredExportRequest(BaseModel):
    format: str = "csv"
    search: str | None = Field(default=None, max_length=1000)
    levels: list[str] = Field(default_factory=list, max_length=20)
    field_filters: dict[str, str] = Field(default_factory=dict, max_length=100)
    timestamp_from: str | None = None
    timestamp_to: str | None = None


class QueryResponse(BaseModel):
    status: str
    columns: list[str] = Field(default_factory=list)
    rows: list[list[Any]] = Field(default_factory=list)
    row_count: int = 0
    execution_time_ms: float = 0
    message: str = ""


# Word tables take quadratic time to build, so their size is bounded. Word itself allows 63 columns.
class ReportSectionTable(BaseModel):
    title: str
    columns: list[str] = Field(max_length=63)
    rows: list[list[Any]] = Field(max_length=500)


class ReportSectionRequest(BaseModel):
    heading: str
    content: str
    tables: list[ReportSectionTable] = Field(default_factory=list, max_length=10)


class ReportRequest(BaseModel):
    title: str = Field(max_length=200)
    sections: list[ReportSectionRequest] = Field(max_length=20)


_SQL_RESULT_LIMIT = 500

_MAX_UPLOAD_FILES = int(os.environ.get("LOGDOG_MAX_UPLOAD_FILES", "20"))
_MAX_UPLOAD_BYTES = int(
    os.environ.get("LOGDOG_MAX_UPLOAD_BYTES", str(25 * 1024 * 1024))
)
_MAX_WORKBOOK_EXPORT_ROWS_PER_TABLE = int(
    os.environ.get("LOGDOG_MAX_WORKBOOK_EXPORT_ROWS_PER_TABLE", "10000")
)
# An Excel sheet holds 1,048,576 rows, one of them the header.
_MAX_SHEET_ROWS = 1_048_575
_MAX_PROCESS_RESPONSE_RECORDS_PER_TABLE = int(
    os.environ.get("LOGDOG_MAX_PROCESS_RESPONSE_RECORDS_PER_TABLE", "1000")
)

# Chat message limits.
_MAX_PERSISTED_MESSAGES = 500
_MAX_MESSAGE_CONTENT_LENGTH = 100000
_MAX_MESSAGE_PAYLOAD_LENGTH = 700_000

# What the AI model may read of a log group in one request.
_MAX_CONTEXT_ROW_LENGTH = 2000
_MAX_CONTEXT_LENGTH = 60_000


QUERY_RESULT_LIMIT = _SQL_RESULT_LIMIT

QUEUE_FAILED = "The file could not be queued for parsing. Try again."
ALREADY_PARSING = "These files are already being parsed."


def _quote_identifier(identifier: str) -> str:
    if not identifier or "\x00" in identifier:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid table name."
        )
    return '"' + identifier.replace('"', '""') + '"'


def _require_owned_table(database: Database, group_id: str, table_name: str) -> Row:
    table_record = database.execute(
        'SELECT * FROM log_tables WHERE group_id=? AND "table"=?',
        (str(group_id), table_name),
    ).first()
    if table_record is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Table not found."
        )
    return table_record


def _content_disposition_attachment(filename: str) -> str:
    # Header values are Latin-1, so other characters only appear in the encoded name.
    fallback = re.sub(r'[^\x20-\x7e]+|[\\/"]+', "_", filename).strip() or "download"
    fallback = fallback[:120]
    encoded = quote(filename, safe="")
    return f"attachment; filename=\"{fallback}\"; filename*=UTF-8''{encoded}"


def _uuid_or_raw(value: str) -> str:
    """IDs are stored as lowercase UUID text; other values pass through and match nothing."""
    try:
        return str(uuid.UUID(str(value)))
    except ValueError:
        return str(value)


def _parse_json(value: str | None):
    if not value:
        return None

    try:
        parsed = json.loads(value)
    except (json.JSONDecodeError, TypeError):
        return {"raw": value}

    if isinstance(parsed, dict):
        return parsed

    return {"raw": parsed}


def _trim_process_result_for_response(
    result: dict[str, Any] | None,
) -> dict[str, Any] | None:
    if result is None:
        return None

    records = result.get("records")
    if not isinstance(records, dict):
        return result

    trimmed_result = dict(result)
    trimmed_records: dict[str, Any] = {}
    truncated: dict[str, dict[str, int]] = {}
    for table_name, rows in records.items():
        if (
            isinstance(rows, list)
            and len(rows) > _MAX_PROCESS_RESPONSE_RECORDS_PER_TABLE
        ):
            trimmed_records[str(table_name)] = rows[
                :_MAX_PROCESS_RESPONSE_RECORDS_PER_TABLE
            ]
            truncated[str(table_name)] = {
                "returned": _MAX_PROCESS_RESPONSE_RECORDS_PER_TABLE,
                "total": len(rows),
            }
        else:
            trimmed_records[str(table_name)] = rows

    if truncated:
        raw_diagnostics = trimmed_result.get("diagnostics")
        diagnostics = dict(raw_diagnostics) if isinstance(raw_diagnostics, dict) else {}
        diagnostics["truncated_response_records"] = truncated
        trimmed_result["diagnostics"] = diagnostics
    trimmed_result["records"] = trimmed_records
    return trimmed_result


def _parse_message_payload(payload: str | None, role: str, content: str):
    if payload is None or payload == "":
        return {"role": role, "content": content}

    try:
        parsed = json.loads(payload)
    except (json.JSONDecodeError, TypeError):
        return {"role": role, "content": content}

    if isinstance(parsed, dict):
        return parsed

    return {"role": role, "content": content}


def _group_response(group: Row, file_count: int = 0, table_count: int = 0):
    return LogGroupResponse(
        id=str(group.id),
        user_id=str(group.user_id),
        name=group.name,
        profile_name=group.profile_name,
        created_at=group.created_at,
        file_count=file_count,
        table_count=table_count,
    )


# Log files are read joined with their asset's name, size, and type.
FILE_COLUMNS = """log_files.id, log_files.group_id, log_files.asset_id, log_files.created_at,
    assets.name, assets.size, assets.type"""


def _log_file_response(log_file: Row):
    return LogFileResponse(
        id=str(log_file.id),
        group_id=str(log_file.group_id),
        asset_id=str(log_file.asset_id),
        name=log_file.name,
        size=log_file.size,
        content_type=log_file.type,
        created_at=log_file.created_at,
    )


def _log_process_response(process: Row):
    parsed_result = _parse_json(process.result)
    result = _trim_process_result_for_response(
        parsed_result if isinstance(parsed_result, dict) else None
    )
    return LogProcessResponse(
        id=str(process.id),
        group_id=str(process.group_id),
        file_id=str(process.file_id) if process.file_id is not None else None,
        status=process.status,
        classification=_parse_json(process.classification),
        result=result,
        error=process.error,
        created_at=process.created_at,
        updated_at=process.updated_at,
    )


def _batched_status(total: int, queued: int) -> str:
    if queued == 0:
        return "failed"
    if queued == total:
        return "queued"
    return "partial"


def _require_owned_group(database: Database, group_id: str, user_id: str) -> Row:
    group = database.execute(
        "SELECT * FROM log_groups WHERE id=? AND user_id=?",
        (_uuid_or_raw(group_id), str(user_id)),
    ).first()
    if group is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Log group not found."
        )
    return group


def _require_owned_file(database: Database, group_id: str, file_id: str) -> Row:
    log_file = database.execute(
        f"""SELECT {FILE_COLUMNS} FROM log_files LEFT JOIN assets ON assets.id = log_files.asset_id
        WHERE log_files.id=? AND log_files.group_id=?""",
        (_uuid_or_raw(file_id), _uuid_or_raw(group_id)),
    ).first()
    if log_file is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Log file not found."
        )

    if log_file.name is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Asset not found."
        )

    return log_file


def _delete_orphan_assets(asset_ids: list[str]):
    database = connect()
    for asset_id in asset_ids:
        try:
            # Deletes only an asset no other log file still references.
            delete_file(asset_id=asset_id, db=database)
        except Exception:
            logger.exception("Failed to delete orphan asset %s", asset_id)


@router.get("", response_model=list[LogGroupResponse])
def list_log_groups(
    current_user: Row = Depends(get_current_user),
    database: Database = Depends(get_database),
):
    entries = database.execute(
        """SELECT log_groups.*,
            (SELECT count(*) FROM log_files WHERE group_id = log_groups.id) AS file_count,
            (SELECT count(*) FROM log_tables WHERE group_id = log_groups.id) AS table_count
        FROM log_groups WHERE user_id=? ORDER BY created_at DESC""",
        (current_user.id,),
    )
    return [
        _group_response(
            group, file_count=group.file_count, table_count=group.table_count
        )
        for group in entries
    ]


@router.post("", response_model=LogGroupResponse, status_code=status.HTTP_201_CREATED)
def create_log_group(
    payload: CreateLogGroupRequest,
    current_user: Row = Depends(get_current_user),
    database: Database = Depends(get_database),
):
    name = payload.name.strip()
    if not name:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Group name must not be empty.",
        )

    profile_name = (payload.profile_name or "default").strip() or "default"

    group = database.execute(
        "INSERT INTO log_groups (id,user_id,name,profile_name) VALUES (?,?,?,?) RETURNING *",
        (str(uuid.uuid4()), current_user.id, name, profile_name),
    ).first()
    assert group is not None
    return _group_response(group)


@router.get("/{group_id}", response_model=LogGroupResponse)
def get_log_group(
    group_id: str,
    current_user: Row = Depends(get_current_user),
    database: Database = Depends(get_database),
):
    group = _require_owned_group(
        database=database, group_id=group_id, user_id=current_user.id
    )
    counts = database.execute(
        """SELECT (SELECT count(*) FROM log_files WHERE group_id=?) AS file_count,
            (SELECT count(*) FROM log_tables WHERE group_id=?) AS table_count""",
        (group.id, group.id),
    ).first()
    assert counts is not None
    return _group_response(
        group, file_count=counts.file_count, table_count=counts.table_count
    )


@router.patch("/{group_id}", response_model=LogGroupResponse)
def update_log_group(
    group_id: str,
    payload: UpdateLogGroupRequest,
    current_user: Row = Depends(get_current_user),
    database: Database = Depends(get_database),
):
    name = payload.name.strip()
    if not name:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Group name must not be empty.",
        )

    group = _require_owned_group(
        database=database, group_id=group_id, user_id=current_user.id
    )
    profile_name = (
        group.profile_name
        if payload.profile_name is None
        else payload.profile_name.strip() or "default"
    )
    updated = database.execute(
        "UPDATE log_groups SET name=?, profile_name=? WHERE id=? RETURNING *",
        (name, profile_name, group.id),
    ).first()
    if updated is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Log group not found."
        )
    return _group_response(updated)


@router.delete("/{group_id}", response_model=MessageResponse)
def delete_log_group(
    group_id: str,
    background_tasks: BackgroundTasks,
    current_user: Row = Depends(get_current_user),
    database: Database = Depends(get_database),
):
    group = _require_owned_group(
        database=database, group_id=group_id, user_id=current_user.id
    )

    # 1. Collect megabase table names and orphan asset IDs before cascade deletion
    table_names = [
        row.table
        for row in database.execute(
            'SELECT "table" FROM log_tables WHERE group_id=?', (group.id,)
        )
    ]
    orphan_asset_ids = {
        row.asset_id
        for row in database.execute(
            "SELECT asset_id FROM log_files WHERE group_id=?", (group.id,)
        )
    }

    # 2. Delete the group; foreign keys cascade to its files, tables, messages, processes, reports, and summaries
    database.execute("DELETE FROM log_groups WHERE id=?", (group.id,))

    # 3. Drop its megabase tables, only now that nothing lists them
    drop_tables(table_names)

    # 4. Delete orphan storage assets that no log file references
    if orphan_asset_ids:
        background_tasks.add_task(_delete_orphan_assets, list(orphan_asset_ids))

    return MessageResponse(message="Log group deleted.")


@router.get("/{group_id}/files", response_model=list[LogFileResponse])
def list_log_files(
    group_id: str,
    current_user: Row = Depends(get_current_user),
    database: Database = Depends(get_database),
):
    group = _require_owned_group(
        database=database, group_id=group_id, user_id=current_user.id
    )
    rows = database.execute(
        f"""SELECT {FILE_COLUMNS} FROM log_files JOIN assets ON assets.id = log_files.asset_id
        WHERE log_files.group_id=? ORDER BY log_files.created_at DESC, log_files.rowid DESC""",
        (group.id,),
    )
    return [_log_file_response(row) for row in rows]


@router.get("/{group_id}/files/{file_id}", response_model=LogFileResponse)
def get_log_file_metadata(
    group_id: str,
    file_id: str,
    current_user: Row = Depends(get_current_user),
    database: Database = Depends(get_database),
):
    group = _require_owned_group(
        database=database, group_id=group_id, user_id=current_user.id
    )
    log_file = _require_owned_file(
        database=database, group_id=str(group.id), file_id=file_id
    )
    return _log_file_response(log_file)


@router.get("/{group_id}/files/{file_id}/download")
def download_log_file(
    group_id: str,
    file_id: str,
    current_user: Row = Depends(get_current_user),
    database: Database = Depends(get_database),
):
    group = _require_owned_group(
        database=database, group_id=group_id, user_id=current_user.id
    )
    log_file = _require_owned_file(
        database=database, group_id=str(group.id), file_id=file_id
    )

    payload = download_file(asset_id=log_file.asset_id, db=database)
    if payload is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="File content not found."
        )

    headers = {"Content-Disposition": _content_disposition_attachment(log_file.name)}
    return Response(
        content=payload,
        media_type=log_file.type or "application/octet-stream",
        headers=headers,
    )


def _get_table_records(
    group_id: str, table_name: str, current_user: Row, database: Database
) -> list[dict]:
    group = _require_owned_group(
        database=database, group_id=group_id, user_id=current_user.id
    )
    _require_owned_table(database=database, group_id=group.id, table_name=table_name)

    return group_rows_by_extra(all_records(megabase(), table_name))


def _csv_value(value: Any) -> str:
    """The value as CSV text that a spreadsheet does not run as a formula."""
    text = str(_serialize_record_value(value))
    if isinstance(value, str) and text.startswith(("=", "+", "-", "@", "\t", "\r")):
        try:
            float(text)
        except ValueError:
            return f"'{text}"
    return text


def _write_csv(columns: list[str], records: list[dict[str, Any]]) -> str:
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow([_csv_value(column) for column in columns])
    for record in records:
        writer.writerow([_csv_value(record.get(column)) for column in columns])
    return output.getvalue()


def _printable(value: Any) -> Any:
    """Remove the control characters that Office files cannot hold."""
    return ILLEGAL_CHARACTERS_RE.sub("", value) if isinstance(value, str) else value


def _sheet_value(worksheet: Any, value: Any) -> Any:
    """The value for a write-only sheet, where text that looks like a formula stays text."""
    value = _printable(_serialize_record_value(value))
    if not isinstance(value, str) or not value.startswith("="):
        return value
    cell = WriteOnlyCell(worksheet, value=value)
    cell.data_type = "s"
    return cell


def _store_formulas_as_text(worksheet: Any) -> None:
    for row in worksheet.iter_rows():
        for cell in row:
            if cell.data_type == "f":
                cell.data_type = "s"


def _sheet_title(name: str, taken: list[str]) -> str:
    """A unique sheet name Excel accepts: at most 31 characters, without the ones it reserves."""
    base = re.sub(r"[\[\]:*?/\\]+", " ", _printable(name)).strip(" '") or "Table"
    used = {title.lower() for title in taken}
    title, number = base[:31].strip(" '"), 2
    while title.lower() in used:
        suffix = f" {number}"
        title, number = base[: 31 - len(suffix)].strip(" '") + suffix, number + 1
    return title


def _serialize_record_value(value: Any) -> Any:
    if value is None:
        return ""
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=True)
    return value


def _normalize_level(value: Any) -> str:
    if value is None:
        return ""
    normalized = str(value).strip().upper()
    if normalized == "WARNING":
        return "WARN"
    return normalized


def _extract_row_level(record: dict[str, Any]) -> str:
    for key in ("log_level", "level", "severity"):
        if key in record:
            return _normalize_level(record.get(key))
    return ""


def _extract_row_timestamp(record: dict[str, Any]) -> datetime | None:
    for key in ("timestamp", "ts", "time"):
        value = record.get(key)
        if value is None:
            continue
        text = str(value).strip()
        if not text:
            continue
        normalized = text.replace("Z", "+00:00")
        try:
            parsed = datetime.fromisoformat(normalized)
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=UTC)
            return parsed.astimezone(UTC)
        except ValueError:
            continue
    return None


def _coerce_datetime(raw_value: str | None) -> datetime | None:
    if raw_value is None:
        return None
    normalized = raw_value.strip().replace("Z", "+00:00")
    if normalized == "":
        return None
    try:
        parsed = datetime.fromisoformat(normalized)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=UTC)
        return parsed.astimezone(UTC)
    except ValueError:
        return None


def _is_generated_id(value: Any) -> bool:
    try:
        return uuid.UUID(str(value)).version == 7
    except ValueError:
        return False


def _record_matches_filters(
    record: dict[str, Any], payload: FilteredExportRequest
) -> bool:
    if payload.search:
        search_text = payload.search.strip().lower()
        if search_text:
            # The table page searches the values the same way; record IDs made here are not part of the log.
            values = (
                value
                for key, value in record.items()
                if value is not None and not (key == "id" and _is_generated_id(value))
            )
            if not any(search_text in str(value).lower() for value in values):
                return False

    if payload.levels:
        allowed_levels = {
            _normalize_level(level) for level in payload.levels if level.strip()
        }
        if allowed_levels:
            record_level = _extract_row_level(record)
            if record_level not in allowed_levels:
                return False

    if payload.field_filters:
        for key, expected in payload.field_filters.items():
            expected_text = expected.strip().lower()
            if expected_text == "":
                continue
            actual = record.get(key)
            actual_text = "" if actual is None else str(actual).lower()
            if expected_text not in actual_text:
                return False

    from_dt = _coerce_datetime(payload.timestamp_from)
    to_dt = _coerce_datetime(payload.timestamp_to)
    if from_dt is not None or to_dt is not None:
        row_timestamp = _extract_row_timestamp(record)
        if row_timestamp is None:
            return False
        if from_dt is not None and row_timestamp < from_dt:
            return False
        if to_dt is not None and row_timestamp > to_dt:
            return False

    return True


def _apply_export_filters(
    records: list[dict[str, Any]], payload: FilteredExportRequest
) -> list[dict[str, Any]]:
    return [record for record in records if _record_matches_filters(record, payload)]


@router.get("/{group_id}/tables/{table_name}/download/csv")
def download_table_csv(
    group_id: str,
    table_name: str,
    current_user: Row = Depends(get_current_user),
    database: Database = Depends(get_database),
):
    records = _get_table_records(group_id, table_name, current_user, database)

    columns = list(records[0]) if records else []
    content = _write_csv(columns, records)
    filename = f"{table_name}.csv"
    headers = {"Content-Disposition": _content_disposition_attachment(filename)}
    return Response(content=content, media_type="text/csv", headers=headers)


@router.get("/{group_id}/tables/{table_name}/download/xlsx")
def download_table_xlsx(
    group_id: str,
    table_name: str,
    current_user: Row = Depends(get_current_user),
    database: Database = Depends(get_database),
):
    records = _get_table_records(group_id, table_name, current_user, database)

    if len(records) > _MAX_SHEET_ROWS:
        raise HTTPException(
            status_code=status.HTTP_413_CONTENT_TOO_LARGE,
            detail="This table has more rows than an Excel sheet can hold. Download it as CSV instead.",
        )

    # A write-only workbook streams its rows to disk, so a large table does not fill the memory.
    workbook = Workbook(write_only=True)
    worksheet = workbook.create_sheet(title=table_name[:31])
    columns = list(records[0]) if records else []
    worksheet.append([_sheet_value(worksheet, column) for column in columns])
    for record in records:
        worksheet.append(
            [_sheet_value(worksheet, record.get(column)) for column in columns]
        )

    output = io.BytesIO()
    workbook.save(output)
    output.seek(0)

    filename = f"{table_name}.xlsx"
    headers = {"Content-Disposition": _content_disposition_attachment(filename)}
    return Response(
        content=output.getvalue(),
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers=headers,
    )


@router.post("/{group_id}/tables/{table_name}/download/filtered")
def download_table_filtered(
    group_id: str,
    table_name: str,
    payload: FilteredExportRequest,
    current_user: Row = Depends(get_current_user),
    database: Database = Depends(get_database),
):
    records = _get_table_records(group_id, table_name, current_user, database)
    filtered_records = _apply_export_filters(records, payload)

    export_format = payload.format.strip().lower()
    if export_format not in {"csv", "json"}:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="format must be csv or json",
        )

    if export_format == "json":
        serialized = [
            {k: _serialize_record_value(v) for k, v in record.items()}
            for record in filtered_records
        ]
        content = json.dumps(serialized, ensure_ascii=True)
        headers = {
            "Content-Disposition": _content_disposition_attachment(
                f"{table_name}.filtered.json"
            )
        }
        return Response(content=content, media_type="application/json", headers=headers)

    # The header stays even when no row matches.
    columns = list(records[0]) if records else []
    headers = {
        "Content-Disposition": _content_disposition_attachment(
            f"{table_name}.filtered.csv"
        )
    }
    content = _write_csv(columns, filtered_records)
    return Response(content=content, media_type="text/csv", headers=headers)


@router.delete("/{group_id}/files/{file_id}", response_model=MessageResponse)
def delete_log_file_route(
    group_id: str,
    file_id: str,
    current_user: Row = Depends(get_current_user),
    database: Database = Depends(get_database),
):
    group = _require_owned_group(
        database=database, group_id=group_id, user_id=current_user.id
    )
    log_file = _require_owned_file(
        database=database, group_id=str(group.id), file_id=file_id
    )

    # 1. Delete the file, its processes, and the records of its tables
    table_names = file_table_names(database, log_file.id)
    with database.batch() as batch:
        forget_tables(batch, group.id, table_names)
        batch.execute("DELETE FROM log_processes WHERE file_id=?", (log_file.id,))
        batch.execute("DELETE FROM log_files WHERE id=?", (log_file.id,))

    # 2. Drop its megabase tables, only now that nothing lists them
    drop_tables(table_names)

    # 3. Delete the underlying asset if no other files reference it
    delete_file(asset_id=log_file.asset_id, db=database)

    return MessageResponse(message="Log file deleted.")


@router.post(
    "/{group_id}/files/upload",
    response_model=UploadFilesResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
def upload_log_files(
    group_id: str,
    files: list[UploadFile] = File(...),
    current_user: Row = Depends(get_current_user),
    database: Database = Depends(get_database),
):
    group = _require_owned_group(
        database=database, group_id=group_id, user_id=current_user.id
    )
    if not files:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="At least one file is required.",
        )
    if len(files) > _MAX_UPLOAD_FILES:
        raise HTTPException(
            status_code=status.HTTP_413_CONTENT_TOO_LARGE,
            detail=f"Too many files. Upload at most {_MAX_UPLOAD_FILES} files at a time.",
        )

    uploaded_files: list[LogFileResponse] = []
    process_ids: list[str] = []
    outcomes: list[FileProcessOutcomeResponse] = []
    total_bytes = 0
    uploads: list[tuple[str, str, bytes]] = []

    for file in files:
        filename = (file.filename or "uploaded.log").strip() or "uploaded.log"
        content_type = file.content_type or "application/octet-stream"
        file_data = file.file.read(_MAX_UPLOAD_BYTES + 1)
        if len(file_data) > _MAX_UPLOAD_BYTES:
            raise HTTPException(
                status_code=status.HTTP_413_CONTENT_TOO_LARGE,
                detail=f"File '{filename}' is larger than {_MAX_UPLOAD_BYTES // (1024 * 1024)} MB.",
            )
        total_bytes += len(file_data)
        if total_bytes > _MAX_UPLOAD_BYTES:
            raise HTTPException(
                status_code=status.HTTP_413_CONTENT_TOO_LARGE,
                detail=f"The files are larger than {_MAX_UPLOAD_BYTES // (1024 * 1024)} MB in total.",
            )
        uploads.append((filename, content_type, file_data))

    for filename, content_type, file_data in uploads:
        asset = upload_file(
            file_data=file_data,
            filename=filename,
            content_type=content_type,
            db=database,
        )

        try:
            log_file = database.execute(
                """INSERT INTO log_files (id,user_id,asset_id,group_id) VALUES (?,?,?,?)
                RETURNING id, group_id, asset_id, created_at""",
                (str(uuid.uuid4()), current_user.id, asset.id, group.id),
            ).first()
            assert log_file is not None
        except Exception:
            delete_file(asset_id=asset.id, db=database)
            raise

        file_id = str(log_file.id)
        uploaded_files.append(
            _log_file_response(
                Row(
                    {
                        **log_file,
                        "name": asset.name,
                        "size": asset.size,
                        "type": asset.type,
                    }
                )
            )
        )

        process_id: str | None = None
        try:
            process_id = create_process(
                group_id=str(group.id),
                file_ids=[file_id],
                file_id=file_id,
            )
            enqueue_process(
                process_id=process_id,
                group_id=str(group.id),
                file_ids_json=json.dumps([file_id], ensure_ascii=True),
            )
            process_ids.append(process_id)
            outcomes.append(
                FileProcessOutcomeResponse(
                    file_id=file_id,
                    filename=asset.name,
                    process_id=process_id,
                    status="queued",
                )
            )
        except Exception:
            logger.exception("Failed to enqueue process for file %s", file_id)
            if process_id is not None:
                mark_process_failed(
                    process_id=process_id,
                    group_id=str(group.id),
                    message=QUEUE_FAILED,
                )
            outcomes.append(
                FileProcessOutcomeResponse(
                    file_id=file_id,
                    filename=asset.name,
                    process_id=process_id,
                    status="failed",
                    error=QUEUE_FAILED,
                )
            )

    return UploadFilesResponse(
        process_ids=process_ids,
        status=_batched_status(total=len(outcomes), queued=len(process_ids)),
        files=uploaded_files,
        outcomes=outcomes,
    )


@router.get("/{group_id}/processes", response_model=list[LogProcessResponse])
def list_entry_processes(
    group_id: str,
    current_user: Row = Depends(get_current_user),
    database: Database = Depends(get_database),
):
    group = _require_owned_group(
        database=database, group_id=group_id, user_id=current_user.id
    )
    processes = database.execute(
        "SELECT * FROM log_processes WHERE group_id=? ORDER BY created_at DESC, rowid DESC",
        (group.id,),
    )
    return [_log_process_response(process) for process in processes]


@router.get("/{group_id}/processes/{process_id}", response_model=LogProcessResponse)
def get_entry_process(
    group_id: str,
    process_id: str,
    current_user: Row = Depends(get_current_user),
    database: Database = Depends(get_database),
):
    group = _require_owned_group(
        database=database, group_id=group_id, user_id=current_user.id
    )
    process = database.execute(
        "SELECT * FROM log_processes WHERE id=? AND group_id=?",
        (_uuid_or_raw(process_id), group.id),
    ).first()
    if process is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Process not found."
        )
    return _log_process_response(process)


@router.post(
    "/{group_id}/processes",
    response_model=ProcessEnqueuedResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
def create_entry_process(
    group_id: str,
    payload: CreateProcessRequest | None = None,
    current_user: Row = Depends(get_current_user),
    database: Database = Depends(get_database),
):
    group = _require_owned_group(
        database=database, group_id=group_id, user_id=current_user.id
    )

    selected_file_ids: list[str] = []
    if payload and payload.file_ids:
        for file_id in dict.fromkeys(payload.file_ids):
            normalized_id = _uuid_or_raw(file_id)
            exists = database.execute(
                "SELECT 1 FROM log_files WHERE id=? AND group_id=?",
                (normalized_id, group.id),
            ).first()
            if exists is None:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail=f"Log file '{file_id}' not found.",
                )
            selected_file_ids.append(normalized_id)
    else:
        selected_file_ids = [
            str(file_row.id)
            for file_row in database.execute(
                "SELECT id FROM log_files WHERE group_id=? ORDER BY created_at, rowid",
                (group.id,),
            )
        ]

    if not selected_file_ids:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="No files available to process.",
        )

    # A file that is still being parsed is not queued again: each run calls the AI model and would replace the other.
    parsing = {
        row.file_id
        for row in database.execute(
            "SELECT file_id FROM log_processes WHERE group_id=? AND status IN ('queued','processing')",
            (group.id,),
        )
    }
    selected_file_ids = [
        file_id for file_id in selected_file_ids if file_id not in parsing
    ]
    if not selected_file_ids:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT, detail=ALREADY_PARSING
        )

    process_ids: list[str] = []
    errors: list[str] = []
    for file_id in selected_file_ids:
        process_id: str | None = None
        try:
            process_id = create_process(
                group_id=str(group.id), file_ids=[file_id], file_id=file_id
            )
            enqueue_process(
                process_id=process_id,
                group_id=str(group.id),
                file_ids_json=json.dumps([file_id], ensure_ascii=True),
            )
            process_ids.append(process_id)
        except Exception:
            logger.exception("Failed to enqueue process for file %s", file_id)
            if process_id is not None:
                mark_process_failed(
                    process_id=process_id,
                    group_id=str(group.id),
                    message=QUEUE_FAILED,
                )
            errors.append(f"{file_id}: {QUEUE_FAILED}")

    return ProcessEnqueuedResponse(
        process_ids=process_ids,
        status=_batched_status(total=len(selected_file_ids), queued=len(process_ids)),
        errors=errors,
    )


@router.get("/{group_id}/chat/messages", response_model=PersistedMessagesResponse)
def get_chat_messages(
    group_id: str,
    current_user: Row = Depends(get_current_user),
    database: Database = Depends(get_database),
):
    group = _require_owned_group(
        database=database, group_id=group_id, user_id=current_user.id
    )
    messages = database.execute(
        "SELECT * FROM log_messages WHERE group_id=? ORDER BY created_at, rowid",
        (group.id,),
    )

    return PersistedMessagesResponse(
        messages=[
            _parse_message_payload(message.payload, message.role, message.content)
            for message in messages
        ]
    )


@router.put("/{group_id}/chat/messages", response_model=ReplaceMessagesResponse)
def replace_chat_messages(
    group_id: str,
    payload: ReplaceMessagesRequest,
    current_user: Row = Depends(get_current_user),
    database: Database = Depends(get_database),
):
    group = _require_owned_group(
        database=database, group_id=group_id, user_id=current_user.id
    )

    rows: list[dict[str, Any]] = []
    messages_to_save = payload.messages[-_MAX_PERSISTED_MESSAGES:]
    if len(payload.messages) > _MAX_PERSISTED_MESSAGES:
        logger.warning(
            "Truncated chat messages for group %s: %d -> %d",
            group.id,
            len(payload.messages),
            _MAX_PERSISTED_MESSAGES,
        )

    for message in messages_to_save:
        role = str(message.get("role", "assistant"))
        if role == "":
            role = "assistant"

        content = message.get("content", "")
        if isinstance(content, str):
            normalized_content = content[:_MAX_MESSAGE_CONTENT_LENGTH]
        else:
            normalized_content = json.dumps(content, ensure_ascii=True)[
                :_MAX_MESSAGE_CONTENT_LENGTH
            ]

        stored = json.dumps(message, ensure_ascii=True)
        if len(stored) > _MAX_MESSAGE_PAYLOAD_LENGTH:
            # Large tool results do not fit in a row, so such a message keeps only its text.
            stored = json.dumps(
                {"id": message.get("id"), "role": role, "content": normalized_content}
            )
        rows.append(
            {
                "id": str(uuid.uuid4()),
                "role": role,
                "content": normalized_content,
                "payload": stored,
            }
        )

    # One batch replaces the whole conversation; rowid keeps the message order.
    with database.batch() as batch:
        batch.execute("DELETE FROM log_messages WHERE group_id=?", (group.id,))
        batch.insert_json(
            """INSERT INTO log_messages (id,group_id,role,content,payload)
            SELECT value->>'id', ?2, value->>'role', value->>'content', value->>'payload'
            FROM json_each(?1)""",
            rows,
            (group.id,),
        )

    return ReplaceMessagesResponse(saved_messages=len(rows))


def _group_tables(database: Database, group_id: str) -> list[Row]:
    return database.execute(
        "SELECT * FROM log_tables WHERE group_id=? ORDER BY created_at, rowid",
        (_uuid_or_raw(group_id),),
    ).all()


def _context_row(row: dict[str, Any]) -> str:
    return json.dumps(row, ensure_ascii=True, default=str)[:_MAX_CONTEXT_ROW_LENGTH]


def _generate[Generated: BaseModel](
    prompt: str, schema: type[Generated], system_prompt: str
) -> Generated:
    try:
        return get_generative_model().generate_structured(
            prompt, schema, system_prompt=system_prompt
        )
    except Exception as error:
        logger.exception("AI generation failed")
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail="The AI model did not return a result. Try again.",
        ) from error


def _fetch_group_table_context(group_id: str, database: Database) -> str:
    tables = _group_tables(database, group_id)
    if not tables:
        return "No parsed tables are available for this log group."

    lines: list[str] = ["Available tables and sample rows:", ""]
    megabase_database = megabase()
    for table in tables:
        lines.append(f"Table: {table.table}")
        lines.append(f"Schema: {table.schema}")
        try:
            rows = sample_rows(megabase_database, table.table, 5)
            columns = list(rows[0]) if rows else []
            lines.append(f"Columns: {', '.join(columns)}")
            lines.append(f"Sample rows ({len(rows)}):")
            lines.extend(_context_row(row) for row in rows)
            lines.append("")
        except Exception:
            logger.exception("logs operation failed")
            lines.append("Could not sample rows.")
            lines.append("")

    return "\n".join(lines)[:_MAX_CONTEXT_LENGTH]


def _build_chat_system_prompt(group_name: str) -> str:
    return (
        "You are Logdog's AI log analysis assistant. "
        f'You are helping the user analyze the log group "{group_name}".\n\n'
        "Refer to this log group by its display name. Do not mention internal IDs or UUIDs.\n"
        "Answer the user's questions based on the log data context provided in the first message below. "
        "Be concise, accurate, and actionable. If the data is insufficient, say so."
    )


@router.post("/{group_id}/chat")
def stream_chat(
    group_id: str,
    payload: ChatRequest,
    current_user: Row = Depends(get_current_user),
    database: Database = Depends(get_database),
):
    group = _require_owned_group(
        database=database, group_id=group_id, user_id=current_user.id
    )
    table_context = _fetch_group_table_context(str(group.id), database)
    group_name = (group.name or "").strip().replace("\n", " ")[
        :120
    ] or f"log group {group_id}"

    system_prompt = _build_chat_system_prompt(group_name)

    model = get_generative_model()
    messages: list[tuple[str, str]] = [("system", system_prompt)]

    # Inject table context as a clearly delimited user message rather than
    # embedding untrusted log content in the system prompt (prompt-injection mitigation).
    messages.append(
        ("user", f"[Log data context for this session]\n\n{table_context}\n\n---\n")
    )

    for turn in payload.history[-20:]:
        role = str(turn.get("role", "user"))
        content = str(turn.get("content", ""))[:20_000]
        if role in ("user", "assistant"):
            messages.append((role, content))
    messages.append(("user", payload.message))

    def event_generator():
        try:
            for chunk in model.client.stream(messages):
                if chunk.content:
                    data = json.dumps({"token": chunk.content})
                    yield f"data: {data}\n\n"
        except Exception:
            logger.exception("Chat stream failed")
            error = {"error": "The AI model could not finish this response. Try again."}
            yield f"data: {json.dumps(error)}\n\n"
        yield "data: [DONE]\n\n"

    return StreamingResponse(event_generator(), media_type="text/event-stream")


def _fetch_group_rows_for_report(group_id: str, database: Database) -> str:
    tables = _group_tables(database, group_id)
    if not tables:
        return "No parsed tables are available for this log group."

    lines: list[str] = ["Log data context:", ""]
    megabase_database = megabase()
    for table in tables:
        lines.append(f"Table: {table.table}")
        try:
            rows = sample_rows(megabase_database, table.table, 10)
            columns = list(rows[0]) if rows else []
            lines.append(f"Columns: {', '.join(columns)}")
            lines.append(f"Sample rows ({len(rows)}):")
            lines.extend(_context_row(row) for row in rows)
            lines.append("")
        except Exception:
            logger.exception("logs operation failed")
            lines.append("Could not read table.")
            lines.append("")

    return "\n".join(lines)[:_MAX_CONTEXT_LENGTH]


class GroupStatsResponse(BaseModel):
    process_count: int
    process_status_counts: dict[str, int]
    file_count: int
    file_format_counts: dict[str, int]
    table_count: int
    table_row_counts: dict[str, int]
    total_rows: int
    parser_confidence: float | None = None


@router.get("/{group_id}/stats", response_model=GroupStatsResponse)
def get_group_stats(
    group_id: str,
    current_user: Row = Depends(get_current_user),
    database: Database = Depends(get_database),
):
    group = _require_owned_group(
        database=database, group_id=group_id, user_id=current_user.id
    )

    # Process counts
    group_processes = database.execute(
        """SELECT status, json_extract(result, '$.confidence') AS confidence
        FROM log_processes WHERE group_id=?""",
        (group.id,),
    ).all()
    process_count = len(group_processes)
    process_status_counts = dict(Counter(proc.status for proc in group_processes))
    confidences = [
        max(0.0, min(float(proc.confidence), 1.0))
        for proc in group_processes
        if proc.status == "completed" and proc.confidence is not None
    ]
    parser_confidence = (
        round(sum(confidences) / len(confidences), 2) if confidences else None
    )

    # File counts by format
    files = database.execute(
        """SELECT assets.name FROM log_files LEFT JOIN assets ON assets.id = log_files.asset_id
        WHERE log_files.group_id=?""",
        (group.id,),
    ).all()
    file_count = len(files)
    file_format_counts: dict[str, int] = {}
    for log_file in files:
        if log_file.name is not None:
            ext = os.path.splitext(log_file.name)[1].lower() or "unknown"
            file_format_counts[ext] = file_format_counts.get(ext, 0) + 1

    # Table row counts
    tables = _group_tables(database, group.id)
    table_count = len(tables)
    table_row_counts: dict[str, int] = {}
    total_rows = 0
    megabase_database = megabase()
    for table in tables:
        try:
            row_count = count_rows(megabase_database, table.table)
            table_row_counts[table.table] = row_count
            total_rows += row_count
        except Exception:
            logger.exception("logs operation failed")
            table_row_counts[table.table] = 0

    return GroupStatsResponse(
        process_count=process_count,
        process_status_counts=process_status_counts,
        file_count=file_count,
        file_format_counts=file_format_counts,
        table_count=table_count,
        table_row_counts=table_row_counts,
        total_rows=total_rows,
        parser_confidence=parser_confidence,
    )


@router.post("/{group_id}/insights", response_model=LogInsightReport)
def generate_insights(
    group_id: str,
    current_user: Row = Depends(get_current_user),
    database: Database = Depends(get_database),
):
    group = _require_owned_group(
        database=database, group_id=group_id, user_id=current_user.id
    )
    context = _fetch_group_rows_for_report(str(group.id), database)

    system_prompt = (
        "You are an expert log analyst. Analyze the provided log data and generate a structured insight report. "
        "Return valid JSON matching the required schema. Be concise and factual."
    )

    prompt = (
        f"{context}\n\n"
        "Generate a JSON report with these fields:\n"
        '- "summary": a 1-2 sentence overview\n'
        '- "severity": one of low, medium, high, critical\n'
        '- "top_errors": list of top error strings found\n'
        '- "root_cause_hypothesis": a brief hypothesis\n'
        '- "log_sequence_narrative": a short narrative of what happened\n'
        '- "recommendations": list of actionable recommendations\n'
        '- "anomalies": list of anomalies detected\n'
    )

    report = _generate(prompt, LogInsightReport, system_prompt)

    database.execute(
        "INSERT INTO log_reports (id,group_id,content) VALUES (?,?,?)",
        (str(uuid.uuid4()), group.id, report.model_dump()),
    )

    return report


@router.get("/{group_id}/insights", response_model=LogInsightReport | None)
def get_insights(
    group_id: str,
    current_user: Row = Depends(get_current_user),
    database: Database = Depends(get_database),
):
    group = _require_owned_group(
        database=database, group_id=group_id, user_id=current_user.id
    )
    log_report = database.execute(
        "SELECT content FROM log_reports WHERE group_id=? ORDER BY created_at DESC, rowid DESC LIMIT 1",
        (group.id,),
    ).first()

    if log_report is None:
        return None

    return LogInsightReport(**json.loads(log_report.content))


def _fetch_table_rows_for_summary(table_name: str) -> str:
    """Fetch schema + sample rows from a specific megabase table for summarization."""
    database = megabase()
    # Fetch schema
    try:
        schema = megabase_describe_table(database, table_name)
    except ValueError:
        return f"Table '{table_name}' not found in the megabase."

    columns = schema.get("columns", [])
    column_names = [col.get("name", "?") for col in columns]
    column_info = "\n".join(
        f"  - {col.get('name', '?')} ({col.get('type', '?')})"
        + (" [PK]" if col.get("primary_key") else "")
        + (" [NOT NULL]" if col.get("nullable") is False else "")
        for col in columns
    )

    lines: list[str] = [
        f"Table: {table_name}",
        f"Columns ({len(column_names)}):",
        column_info,
        "",
    ]

    # Sample rows
    try:
        rows = sample_rows(database, table_name, 20)
        lines.append(f"Sample rows ({len(rows)}):")
        lines.extend(_context_row(row) for row in rows)
    except Exception:
        logger.exception("logs operation failed")
        lines.append("Could not read rows.")

    return "\n".join(lines)[:_MAX_CONTEXT_LENGTH]


@router.get(
    "/{group_id}/tables/{table_name}/summarize",
    response_model=TableSummaryResponse | None,
)
def get_table_summary(
    group_id: str,
    table_name: str,
    current_user: Row = Depends(get_current_user),
    database: Database = Depends(get_database),
):
    group = _require_owned_group(
        database=database, group_id=group_id, user_id=current_user.id
    )
    cached = database.execute(
        """SELECT content FROM log_table_summaries WHERE group_id=? AND table_name=?
        ORDER BY created_at DESC, rowid DESC LIMIT 1""",
        (group.id, table_name),
    ).first()
    if cached is None:
        return None
    return TableSummaryResponse(**json.loads(cached.content))


@router.post(
    "/{group_id}/tables/{table_name}/summarize", response_model=TableSummaryResponse
)
def summarize_table(
    group_id: str,
    table_name: str,
    current_user: Row = Depends(get_current_user),
    database: Database = Depends(get_database),
):
    group = _require_owned_group(
        database=database, group_id=group_id, user_id=current_user.id
    )
    _require_owned_table(database=database, group_id=group.id, table_name=table_name)

    context = _fetch_table_rows_for_summary(table_name)

    system_prompt = (
        "You are an expert log analyst. Analyze the provided log table data and generate a concise, "
        "actionable summary. Return valid JSON matching the required schema. Be concise and factual."
    )

    prompt = (
        f"{context}\n\n"
        "Generate a JSON summary of this log table with these fields:\n"
        '- "summary": a 1-2 sentence overview of what this log is about\n'
        '- "key_observations": a list of key patterns, notable events, or interesting data points (3-6 items)\n'
        '- "severity": one of "low", "medium", "high", "critical" describing the overall severity\n'
        '- "next_actions": a list of actionable next steps or recommended actions (2-4 items)\n'
        '- "errors_or_anomalies": a list of errors, anomalies, or unusual patterns detected (0-3 items)\n'
        "Be concise. Focus on what the data actually shows."
    )

    report = _generate(prompt, TableSummaryResponse, system_prompt)

    # Replace the cached summary for this table in one batch
    with database.batch() as batch:
        batch.execute(
            "DELETE FROM log_table_summaries WHERE group_id=? AND table_name=?",
            (group.id, table_name),
        )
        batch.execute(
            "INSERT INTO log_table_summaries (id,group_id,table_name,content) VALUES (?,?,?,?)",
            (str(uuid.uuid4()), group.id, table_name, report.model_dump()),
        )

    return report


def _get_group_table_columns(database: Database, group_id: str) -> dict[str, list[str]]:
    """The column names of each megabase table registered for a log group."""
    return {
        row.table: ["id"]
        + [
            column["name"]
            for column in json.loads(row.schema)
            if column["name"] != "id"
        ]
        for row in _group_tables(database, group_id)
    }


@router.post("/{group_id}/query", response_model=QueryResponse)
def execute_group_query(
    group_id: str,
    payload: QueryRequest,
    current_user: Row = Depends(get_current_user),
    database: Database = Depends(get_database),
):
    group = _require_owned_group(
        database=database, group_id=group_id, user_id=current_user.id
    )
    sql_text = payload.sql.strip()

    if not sql_text:
        return QueryResponse(status="error", message="SQL query must not be empty.")

    tables = _get_group_table_columns(database, str(group.id))
    if not tables:
        return QueryResponse(
            status="error", message="No tables are available for this log group."
        )

    start_time = time.monotonic()
    try:
        # Parsed tables live in their own D1 database, so a query can never reach accounts or other groups'
        # metadata. The validator and SQLite's own compiler both limit it to reading this group's tables.
        sql_text = prepare_query(
            sql_text, set(tables), "main", "sqlite", QUERY_RESULT_LIMIT
        )
        check_sqlite_query(sql_text, tables)
        raw_rows = megabase().execute(sql_text).all()
        elapsed_ms = (time.monotonic() - start_time) * 1000

        columns = [str(col) for col in raw_rows[0]] if raw_rows else []
        serializable_rows: list[list[Any]] = []
        for row in raw_rows:
            serializable_row: list[Any] = []
            for value in row.values():
                if isinstance(value, (dict, list)):
                    serializable_row.append(json.dumps(value, ensure_ascii=True))
                elif hasattr(value, "isoformat"):
                    serializable_row.append(value.isoformat())
                else:
                    serializable_row.append(value)
            serializable_rows.append(serializable_row)

        return QueryResponse(
            status="ok",
            columns=columns,
            rows=serializable_rows,
            row_count=len(raw_rows),
            execution_time_ms=round(elapsed_ms, 2),
            message=f"Returned {len(serializable_rows)} of {len(raw_rows)} rows.",
        )
    except QueryValidationError as error:
        return QueryResponse(status="error", message=str(error))
    except Exception as error:
        elapsed_ms = (time.monotonic() - start_time) * 1000
        logger.exception("SQL query failed for entry %s", group_id)
        # The database's own message helps to correct the query. Anything else is internal.
        reason = error if isinstance(error, SqlError) else "Try again."
        return QueryResponse(
            status="error",
            execution_time_ms=round(elapsed_ms, 2),
            message=f"Query failed: {reason}",
        )


@router.post("/{group_id}/report")
def generate_group_report(
    group_id: str,
    payload: ReportRequest,
    current_user: Row = Depends(get_current_user),
    database: Database = Depends(get_database),
):
    group = _require_owned_group(
        database=database, group_id=group_id, user_id=current_user.id
    )

    document = Document()

    title_style = document.styles["Title"]
    title_style.font.size = Pt(24)
    document.add_paragraph(_printable(payload.title), style="Title")

    document.add_paragraph(_printable(f"Log group: {group.name}"))
    document.add_paragraph(
        f"Generated: {datetime.now(UTC).strftime('%Y-%m-%d %H:%M UTC')}"
    )
    document.add_page_break()

    for section in payload.sections:
        document.add_heading(_printable(section.heading), level=1)

        for paragraph_text in _printable(section.content).split("\n"):
            stripped = paragraph_text.strip()
            if stripped:
                document.add_paragraph(stripped)

        for table_data in section.tables:
            if table_data.title:
                document.add_heading(_printable(table_data.title), level=2)

            if not table_data.columns or not table_data.rows:
                continue

            doc_table = document.add_table(rows=1, cols=len(table_data.columns))
            doc_table.style = "Light Grid Accent 1"

            header_cells = doc_table.rows[0].cells
            for index, column_name in enumerate(table_data.columns):
                header_cells[index].text = _printable(column_name)

            for row_values in table_data.rows:
                row_cells = doc_table.add_row().cells
                for index, value in enumerate(row_values):
                    if index < len(row_cells):
                        row_cells[index].text = _printable(
                            str(value) if value is not None else ""
                        )

            document.add_paragraph()

    output = io.BytesIO()
    document.save(output)
    output.seek(0)

    safe_title = re.sub(r"[^\w\-]", "_", payload.title)[:50] or "report"
    filename = f"{safe_title}.docx"
    headers = {"Content-Disposition": _content_disposition_attachment(filename)}
    return Response(
        content=output.getvalue(),
        media_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        headers=headers,
    )


@router.post("/{group_id}/workbook-report")
def generate_workbook_report(
    group_id: str,
    current_user: Row = Depends(get_current_user),
    database: Database = Depends(get_database),
):
    group = _require_owned_group(
        database=database, group_id=group_id, user_id=current_user.id
    )
    tables = _group_tables(database, group.id)
    processes = database.execute(
        "SELECT status FROM log_processes WHERE group_id=? ORDER BY created_at DESC, rowid DESC",
        (group.id,),
    ).all()

    workbook = Workbook()

    # Summary sheet
    summary_sheet = workbook.active
    summary_sheet.title = "Summary"
    summary_sheet["A1"] = "Logdog Workbook Report"
    summary_sheet["A1"].font = Font(size=16, bold=True)
    summary_sheet["A3"] = "Log Group"
    summary_sheet["B3"] = _printable(group.name)
    summary_sheet["A4"] = "Generated At"
    summary_sheet["B4"] = datetime.now(UTC).strftime("%Y-%m-%d %H:%M UTC")
    summary_sheet["A5"] = "Tables"
    summary_sheet["B5"] = len(tables)
    summary_sheet["A6"] = "Processes"
    summary_sheet["B6"] = len(processes)

    process_status_counts: dict[str, int] = {}
    for process in processes:
        process_status_counts[process.status] = (
            process_status_counts.get(process.status, 0) + 1
        )

    summary_sheet["A8"] = "Process Status"
    summary_sheet["B8"] = "Count"
    row_index = 9
    for proc_status, count in process_status_counts.items():
        summary_sheet.cell(row=row_index, column=1, value=proc_status)
        summary_sheet.cell(row=row_index, column=2, value=count)
        row_index += 1

    if process_status_counts:
        chart = BarChart()
        chart.type = "col"
        chart.title = "Process Status"
        chart.y_axis.title = "Count"  # ty: ignore[invalid-assignment]
        chart.x_axis.title = "Status"  # ty: ignore[invalid-assignment]
        data = Reference(summary_sheet, min_col=2, min_row=8, max_row=row_index - 1)
        categories = Reference(
            summary_sheet, min_col=1, min_row=9, max_row=row_index - 1
        )
        chart.add_data(data, titles_from_data=True)
        chart.set_categories(categories)
        summary_sheet.add_chart(chart, "E3")

    # Data sheets
    megabase_database = megabase()
    row_index += 1
    for column, label in enumerate(("Sheet", "Rows", "Rows Included"), start=1):
        summary_sheet.cell(row=row_index, column=column, value=label)
    for table in tables:
        worksheet = workbook.create_sheet(
            title=_sheet_title(table.name or table.table, workbook.sheetnames)
        )
        row_index += 1
        summary_sheet.cell(row=row_index, column=1, value=worksheet.title)

        try:
            total = count_rows(megabase_database, table.table)
            included = min(total, _MAX_WORKBOOK_EXPORT_ROWS_PER_TABLE)
            summary_sheet.cell(row=row_index, column=2, value=total)
            summary_sheet.cell(row=row_index, column=3, value=included)
            rows = sample_rows(
                megabase_database, table.table, _MAX_WORKBOOK_EXPORT_ROWS_PER_TABLE
            )
            columns = list(rows[0]) if rows else []

            worksheet.append(columns)
            for row in rows:
                row_values = []
                for value in row.values():
                    if value is None:
                        row_values.append("")
                    elif isinstance(value, (dict, list)):
                        row_values.append(json.dumps(value, ensure_ascii=True))
                    elif isinstance(value, datetime):
                        # Excel does not support timezone-aware datetimes
                        row_values.append(value.replace(tzinfo=None))
                    elif isinstance(value, str) and value.startswith("0000-00-00"):
                        row_values.append("")
                    else:
                        row_values.append(_printable(value))
                worksheet.append(row_values)
            _store_formulas_as_text(worksheet)
        except Exception:
            logger.exception("logs operation failed")
            worksheet.append(["This table could not be loaded."])
    _store_formulas_as_text(summary_sheet)

    output = io.BytesIO()
    workbook.save(output)
    output.seek(0)

    safe_name = re.sub(r"[^\w\-]", "_", group.name)[:50] or "report"
    filename = f"{safe_name}_workbook.xlsx"
    headers = {"Content-Disposition": _content_disposition_attachment(filename)}
    return Response(
        content=output.getvalue(),
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers=headers,
    )
