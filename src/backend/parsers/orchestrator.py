from __future__ import annotations

import bz2
import codecs
import csv
import gzip
import io
import json
import logging
import lzma
import struct
import tarfile
import uuid
import zipfile
import zlib
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, time
from typing import Any

from openpyxl import load_workbook

from lib.database import NOW, Batch, Database, DataError, connect, megabase
from lib.megabase import create_table as megabase_create_table
from lib.megabase import drop_table as megabase_drop_table
from lib.megabase import insert_records as megabase_insert_records
from lib.storage import download_file
from parsers.binary import is_probably_binary, sha256_bytes
from parsers.contracts import (
    BINARY_PARSER_KEY,
    ClassificationResult,
    ColumnDefinition,
    ParserPipelineResult,
    TableDefinition,
)
from parsers.engine import (
    BinaryFileParser,
    RawIngestFallbackParser,
    UniversalAIParser,
)
from parsers.normalization import parse_timestamp
from parsers.preprocessor import FileInput, LogPreprocessorService

logger = logging.getLogger(__name__)


PARSE_JOB_EXECUTOR = ThreadPoolExecutor(
    max_workers=4, thread_name_prefix="logdog-parse-job"
)

MAX_STORED_PROCESS_RECORDS_PER_TABLE = 1000
# D1 stores rows of up to 2 MB, and the result shares its row with the classification.
MAX_PROCESS_RESULT_LENGTH = 1_500_000
MAX_ARCHIVE_DEPTH = 2
MAX_ARCHIVE_MEMBERS = 100
MAX_ARCHIVE_MEMBER_SIZE = 10 * 1024 * 1024
MAX_ARCHIVE_TOTAL_SIZE = 50 * 1024 * 1024
MAX_XLSX_ROWS_PER_SHEET = 10_000
MAX_XLSX_CELLS_PER_SHEET = 200_000


def create_process(group_id: str, file_id: str) -> str:
    process_id = str(uuid.uuid4())
    connect().execute(
        "INSERT INTO log_processes (id,group_id,file_id,status) VALUES (?,?,?,'queued')",
        (process_id, group_id, file_id),
    )
    return process_id


def enqueue_process(process_id: str) -> None:
    PARSE_JOB_EXECUTOR.submit(run_parse_job, process_id)


def mark_process_failed(process_id: str, message: str) -> None:
    _fail(connect(), process_id, message)


def run_parse_job(process_id: str) -> None:
    db = connect()
    try:
        # Claim the queued process, so it runs once even if it is enqueued twice.
        claimed = db.execute(
            f"""UPDATE log_processes SET status='processing', error=NULL, updated_at={NOW}
            WHERE id=? AND status='queued' RETURNING group_id, file_id""",
            (process_id,),
        ).first()
        if claimed is None:
            logger.error("run_parse_job: no queued process %s", process_id)
            return

        file_inputs = _read_file_inputs(db, claimed.file_id)
        if not file_inputs:
            _fail(db, process_id, "No file inputs available to parse.")
            return

        classification = LogPreprocessorService().classify(file_inputs)
        db.execute(
            f"UPDATE log_processes SET classification=?, updated_at={NOW} WHERE id=?",
            (classification.model_dump_json(), process_id),
        )

        pipeline_result = _parse_and_merge(
            file_inputs=file_inputs, classification=classification
        )
        if not pipeline_result.table_definitions:
            _fail(
                db,
                process_id,
                "; ".join(pipeline_result.warnings) or "No tables were produced.",
            )
            return

        _persist_artifacts(
            db=db,
            group_id=claimed.group_id,
            result=pipeline_result,
            process_id=process_id,
            process_result=_serialize_process_result(pipeline_result),
            file_id=claimed.file_id,
        )
        logger.info("run_parse_job: process=%s completed", process_id)
    except ValueError as error:
        # The parsers explain what is wrong with a file, such as an archive that is too large.
        logger.exception("run_parse_job: rejected file for process %s", process_id)
        _fail(db, process_id, str(error))
    except Exception:
        logger.exception("run_parse_job: unhandled error for process %s", process_id)
        _fail(db, process_id, "Parsing failed because of a server error. Try again.")


def fail_interrupted_processes(before: datetime) -> int:
    """Fail the processes a stopped server left behind, so they no longer look active. Returns their number."""
    return (
        connect()
        .execute(
            f"""UPDATE log_processes SET status='failed', updated_at={NOW},
            error='The server restarted while this file was being parsed. Try again.'
            WHERE status IN ('queued','processing') AND created_at < ?""",
            (before,),
        )
        .rowcount
    )


def file_table_names(db: Database, file_id: str) -> set[str]:
    """The tables every finished process of a file recorded, including any that are already gone."""
    rows = db.execute(
        """SELECT DISTINCT definition.value->>'table_name' AS name
        FROM log_processes, json_each(log_processes.result, '$.table_definitions') AS definition
        WHERE log_processes.file_id=?""",
        (file_id,),
    )
    return {row.name for row in rows if row.name}


def forget_tables(batch: Batch, group_id: str, table_names: set[str]) -> None:
    """Delete the records of a group's tables and their summaries; the tables themselves are dropped afterwards."""
    names = sorted(table_names)
    batch.execute(
        """DELETE FROM log_tables WHERE group_id=?
        AND "table" IN (SELECT value FROM json_each(?))""",
        (group_id, names),
    )
    batch.execute(
        """DELETE FROM log_table_summaries WHERE group_id=?
        AND table_name IN (SELECT value FROM json_each(?))""",
        (group_id, names),
    )


def drop_tables(group_id: str, table_names: Iterable[str]) -> None:
    tables = megabase(group_id)
    for table_name in table_names:
        try:
            megabase_drop_table(tables, table_name)
        except Exception:
            logger.exception("Could not drop table %s", table_name)


# ── File input resolution ────────────────────────────────────────────────


def _read_file_inputs(db: Database, file_id: str) -> list[FileInput]:
    """The contents of an uploaded file, one for each member of an archive."""
    file = db.execute(
        """SELECT log_files.asset_id, assets.name FROM log_files
        JOIN assets ON assets.id = log_files.asset_id WHERE log_files.id=?""",
        (file_id,),
    ).first()
    raw_bytes = None if file is None else download_file(file.asset_id, db=db)
    if file is None or raw_bytes is None:
        logger.warning("The contents of file %s are missing.", file_id)
        return []

    file_inputs = _decode_payload(file.name, raw_bytes)
    for file_input in file_inputs:
        file_input.file_id = file_id
    return file_inputs


# ── Archive / file decode helpers ────────────────────────────────────────


def _decode_bytes(raw_bytes: bytes) -> str:
    # Windows tools often start a file with a byte order mark, which is not part of its first value.
    if raw_bytes.startswith((codecs.BOM_UTF16_LE, codecs.BOM_UTF16_BE)):
        return raw_bytes.decode("utf-16", errors="replace")
    if _is_hex_dump(raw_bytes):
        return _decode_hex_dump(raw_bytes)
    try:
        return raw_bytes.decode("utf-8-sig")
    except UnicodeDecodeError:
        return raw_bytes.decode("latin-1")


def _decode_payload_to_file_input(filename: str, raw_bytes: bytes) -> FileInput:
    """Decode text into a ``FileInput``, and keep the bytes of a binary file."""
    if is_probably_binary(raw_bytes, filename):
        return FileInput(filename=filename, raw_bytes=raw_bytes, is_binary=True)
    return FileInput(filename=filename, content=_decode_bytes(raw_bytes))


def _is_hex_byte(text: str) -> bool:
    return len(text) == 2 and all(c in "0123456789abcdefABCDEF" for c in text)


def _is_hex_dump(raw_bytes: bytes) -> bool:
    hex_lines = 0
    for line in raw_bytes.decode("ascii", errors="ignore").splitlines()[:10]:
        parts = line.split()
        if len(parts) >= 2 and all(map(_is_hex_byte, parts[:8])):
            hex_lines += 1
    return hex_lines >= 3


def _decode_hex_dump(raw_bytes: bytes) -> str:
    text = raw_bytes.decode("ascii", errors="ignore")
    result = []
    for line in text.splitlines():
        hex_part = "".join(filter(_is_hex_byte, line.split()))
        decoded = bytes.fromhex(hex_part).decode("utf-8", errors="ignore")
        if decoded.strip():
            result.append(decoded)
    return "\n".join(result) if result else text


class _ArchiveBudget:
    def __init__(self) -> None:
        self.members = 0
        self.total_bytes = 0

    def add(self, size: int) -> None:
        if size > MAX_ARCHIVE_MEMBER_SIZE:
            raise ValueError(f"Archive member exceeds {MAX_ARCHIVE_MEMBER_SIZE} bytes.")
        if self.members >= MAX_ARCHIVE_MEMBERS:
            raise ValueError(f"Archive exceeds {MAX_ARCHIVE_MEMBERS} members.")
        if self.total_bytes + size > MAX_ARCHIVE_TOTAL_SIZE:
            raise ValueError(
                f"Archive expansion exceeds {MAX_ARCHIVE_TOTAL_SIZE} bytes."
            )
        self.members += 1
        self.total_bytes += size


def _decode_payload(
    filename: str,
    raw_bytes: bytes,
    *,
    depth: int = 0,
    budget: _ArchiveBudget | None = None,
) -> list[FileInput]:
    """Decode *raw_bytes* into one or more ``FileInput`` objects.

    Spreadsheet workbooks are converted into per-sheet CSV-like text inputs.
    Archives (ZIP, GZIP, tar) are expanded into per-member ``FileInput``
    objects. Plain files produce a single ``FileInput``. Each member is
    independently classified as text or binary.
    """
    if depth > MAX_ARCHIVE_DEPTH:
        if raw_bytes.startswith((b"PK\x03\x04", b"\x1f\x8b\x08")) or (
            len(raw_bytes) > 262 and raw_bytes[257:262] == b"ustar"
        ):
            raise ValueError(f"Archive nesting exceeds {MAX_ARCHIVE_DEPTH} levels.")
        return [_decode_payload_to_file_input(filename, raw_bytes)]

    budget = budget or _ArchiveBudget()
    previous_budget = (budget.members, budget.total_bytes)
    workbook_inputs = _decode_xlsx_payload(filename, raw_bytes, budget)
    if workbook_inputs:
        return workbook_inputs
    budget.members, budget.total_bytes = previous_budget

    try:
        archive_members = _extract_archive_members(filename, raw_bytes, budget)
    except (
        EOFError,
        OSError,
        zipfile.BadZipFile,
        tarfile.TarError,
        zlib.error,
    ) as error:
        raise ValueError(
            f"The archive '{filename}' is damaged or incomplete."
        ) from error
    if archive_members:
        expanded: list[FileInput] = []
        for member_name, member_bytes in archive_members:
            synthetic_name = f"{filename}:{member_name}"
            expanded.extend(
                _decode_payload(
                    synthetic_name, member_bytes, depth=depth + 1, budget=budget
                )
            )
        return expanded
    return [_decode_payload_to_file_input(filename, raw_bytes)]


def _decode_xlsx_payload(
    filename: str, raw_bytes: bytes, budget: _ArchiveBudget
) -> list[FileInput]:
    """Convert an Excel workbook into one text ``FileInput`` per sheet.

    XLSX files are ZIP containers internally, so this must run before generic
    archive expansion.  Each non-empty worksheet is serialized to CSV text and
    then parsed by the normal CSV-aware parser path.
    """

    if not _looks_like_xlsx(filename, raw_bytes):
        return []

    try:
        with zipfile.ZipFile(io.BytesIO(raw_bytes)) as zf:
            for info in zf.infolist():
                if not info.is_dir():
                    budget.add(info.file_size)
                    _read_zip_member(zf, info, raw_bytes)
    except zipfile.BadZipFile:
        return []

    try:
        workbook = load_workbook(io.BytesIO(raw_bytes), read_only=True, data_only=True)
    except Exception as error:  # noqa: BLE001
        logger.warning("Could not decode workbook %s: %s", filename, error)
        return []

    try:
        inputs: list[FileInput] = []
        for worksheet in workbook.worksheets:
            rows = []
            cell_count = 0
            for index, row in enumerate(worksheet.iter_rows(values_only=True), start=1):
                if index > MAX_XLSX_ROWS_PER_SHEET:
                    raise ValueError(
                        f"Workbook sheet '{worksheet.title}' exceeds {MAX_XLSX_ROWS_PER_SHEET} rows."
                    )
                cell_count += len(row)
                if cell_count > MAX_XLSX_CELLS_PER_SHEET:
                    raise ValueError(
                        f"Workbook sheet '{worksheet.title}' exceeds {MAX_XLSX_CELLS_PER_SHEET} cells."
                    )
                rows.append(row)
            trimmed_rows = _trim_empty_xlsx_rows(rows)
            if not trimmed_rows:
                continue

            inputs.append(
                FileInput(
                    filename=f"{filename}:{worksheet.title}.csv",
                    content=_xlsx_rows_to_csv(trimmed_rows),
                )
            )
        return inputs
    finally:
        workbook.close()


def _looks_like_xlsx(filename: str, raw_bytes: bytes) -> bool:
    lowered = filename.lower()
    if lowered.endswith((".xlsx", ".xlsm", ".xltx", ".xltm")):
        return True
    if not raw_bytes.startswith(b"PK\x03\x04"):
        return False
    try:
        with zipfile.ZipFile(io.BytesIO(raw_bytes)) as zf:
            names = set(zf.namelist())
    except zipfile.BadZipFile:
        return False
    return "[Content_Types].xml" in names and any(
        name.startswith("xl/") for name in names
    )


def _trim_empty_xlsx_rows(rows: list[tuple[Any, ...]]) -> list[list[Any]]:
    non_empty_rows = [
        list(row) for row in rows if any(_xlsx_cell_has_value(value) for value in row)
    ]
    if not non_empty_rows:
        return []

    max_non_empty_col = 0
    for row in non_empty_rows:
        for index, value in enumerate(row):
            if _xlsx_cell_has_value(value):
                max_non_empty_col = max(max_non_empty_col, index + 1)

    return [row[:max_non_empty_col] for row in non_empty_rows]


def _xlsx_cell_has_value(value: Any) -> bool:
    if value is None:
        return False
    return not (isinstance(value, str) and not value.strip())


def _xlsx_rows_to_csv(rows: list[list[Any]]) -> str:
    output = io.StringIO()
    writer = csv.writer(output)
    for row in rows:
        writer.writerow([_serialize_xlsx_cell(value) for value in row])
    return output.getvalue()


def _serialize_xlsx_cell(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if isinstance(value, (date, time)):
        return value.isoformat()
    return value


def _read_zip_member(
    zf: zipfile.ZipFile, info: zipfile.ZipInfo, raw_bytes: bytes
) -> bytes:
    if info.flag_bits & 0x1:
        raise ValueError(
            f"Archive member '{info.filename}' is encrypted. Upload it without a password."
        )
    # ZipFile.open validates names and overlapping entries. Read
    # the compressed stream separately so forged uncompressed sizes cannot
    # make ZipExtFile silently truncate a member before checking its CRC.
    with zf.open(info):
        pass
    offset = info.header_offset
    if offset < 0 or offset + 30 > len(raw_bytes):
        raise ValueError(f"Invalid archive member '{info.filename}'.")
    header = struct.unpack_from("<IHHHHHIIIHH", raw_bytes, offset)
    if (
        header[0] != 0x04034B50
        or header[2] != info.flag_bits
        or header[3] != info.compress_type
    ):
        raise ValueError(f"Invalid archive member '{info.filename}'.")
    start = offset + 30 + header[9] + header[10]
    end = start + info.compress_size
    if end > len(raw_bytes):
        raise ValueError(f"Incomplete archive member '{info.filename}'.")
    compressed = raw_bytes[start:end]

    try:
        if info.compress_type == zipfile.ZIP_STORED:
            data = compressed
        else:
            if info.compress_type == zipfile.ZIP_DEFLATED:
                decoder = zlib.decompressobj(-15)
            elif info.compress_type == zipfile.ZIP_BZIP2:
                decoder = bz2.BZ2Decompressor()
            elif info.compress_type == zipfile.ZIP_LZMA:
                if (
                    len(compressed) < 9
                    or int.from_bytes(compressed[2:4], "little") != 5
                ):
                    raise ValueError("Invalid LZMA properties.")
                properties = compressed[4]
                lc = properties % 9
                lp = (properties // 9) % 5
                pb = properties // 45
                dictionary_size = int.from_bytes(compressed[5:9], "little")
                if pb > 4 or dictionary_size > MAX_ARCHIVE_TOTAL_SIZE:
                    raise ValueError("Unsupported LZMA properties.")
                decoder = lzma.LZMADecompressor(
                    format=lzma.FORMAT_RAW,
                    filters=[
                        {
                            "id": lzma.FILTER_LZMA1,
                            "dict_size": max(dictionary_size, 4096),
                            "lc": lc,
                            "lp": lp,
                            "pb": pb,
                        }
                    ],
                )
                compressed = compressed[9:]
            else:
                raise ValueError("Unsupported ZIP compression method.")

            data = decoder.decompress(compressed, info.file_size + 1)
            if not decoder.eof or decoder.unused_data:
                raise ValueError("Incomplete or oversized compressed stream.")
    except (EOFError, OSError, zlib.error) as error:
        raise ValueError(
            f"Could not decode archive member '{info.filename}'."
        ) from error

    if len(data) != info.file_size or zlib.crc32(data) != info.CRC:
        raise ValueError(
            f"Invalid size or checksum for archive member '{info.filename}'."
        )
    return data


def _extract_archive_members(
    filename: str, raw_bytes: bytes, budget: _ArchiveBudget | None = None
) -> list[tuple[str, bytes]]:
    budget = budget or _ArchiveBudget()

    if raw_bytes.startswith(b"PK\x03\x04"):
        with zipfile.ZipFile(io.BytesIO(raw_bytes)) as zf:
            members: list[tuple[str, bytes]] = []
            for info in zf.infolist():
                if info.is_dir():
                    continue
                budget.add(info.file_size)
                member_bytes = _read_zip_member(zf, info, raw_bytes)
                members.append((info.filename, member_bytes))
            return members

    if raw_bytes.startswith(b"\x1f\x8b\x08"):
        limit = min(
            MAX_ARCHIVE_MEMBER_SIZE, MAX_ARCHIVE_TOTAL_SIZE - budget.total_bytes
        )
        with gzip.GzipFile(fileobj=io.BytesIO(raw_bytes)) as gz:
            decompressed = gz.read(limit + 1)
        budget.add(len(decompressed))
        base_name = (
            filename[:-3]
            if filename.lower().endswith(".gz")
            else f"{filename}.decompressed"
        )
        return [(base_name, decompressed)]

    if len(raw_bytes) > 262 and raw_bytes[257:262] == b"ustar":
        members = []
        with tarfile.open(fileobj=io.BytesIO(raw_bytes), mode="r:*") as tf:
            for member in tf:
                if not member.isfile():
                    continue
                budget.add(member.size)
                extracted = tf.extractfile(member)
                if extracted is None:
                    raise ValueError(f"Could not read archive member '{member.name}'.")
                member_bytes = extracted.read(member.size + 1)
                if len(member_bytes) != member.size:
                    raise ValueError(f"Incomplete archive member '{member.name}'.")
                members.append((member.name, member_bytes))
        return members

    return []


# ── Parse and merge with universal AI parser + raw fallback ──────────────


def _make_json_safe_pipeline_result(result: ParserPipelineResult) -> dict[str, Any]:
    """Convert a ``ParserPipelineResult`` to a JSON-safe dict.

    Replaces any raw ``bytes`` in records with metadata summaries
    (byte length, SHA-256, truncation flag) to avoid serialization
    failures when storing ``process.result``.
    """
    data = result.model_dump()
    _limit_records(data, MAX_STORED_PROCESS_RECORDS_PER_TABLE)
    for records in data["records"].values():
        for record in records:
            for key, value in list(record.items()):
                if isinstance(value, bytes):
                    record[key] = {
                        "_binary": True,
                        "byte_length": len(value),
                        "sha256": sha256_bytes(value),
                        "truncated": False,
                    }
    return data


def _limit_records(data: dict[str, Any], limit: int) -> None:
    """Keep the first `limit` records of each table and note how many there were."""
    truncated = data["diagnostics"].setdefault("truncated_records", {})
    for table_name, records in data["records"].items():
        if len(records) > limit:
            total = truncated.get(table_name, {}).get("total", len(records))
            truncated[table_name] = {"stored": limit, "total": total}
            del records[limit:]


def _serialize_process_result(result: ParserPipelineResult) -> str:
    """The result as JSON, with fewer sample records when they are too large to store."""
    data = _make_json_safe_pipeline_result(result)
    limit = MAX_STORED_PROCESS_RECORDS_PER_TABLE
    while True:
        text = json.dumps(data, ensure_ascii=True, default=str)
        if len(text) <= MAX_PROCESS_RESULT_LENGTH or limit == 0:
            return text
        limit //= 2
        _limit_records(data, limit)


def _distinct_columns(
    definition: TableDefinition, rows: list[dict[str, Any]]
) -> tuple[TableDefinition, list[dict[str, Any]]]:
    """Rename columns that differ only in case, such as `timestamp` and `Timestamp`.

    SQLite matches column names case-insensitively, so they would collide in one table. The megabase adds an `id`
    key column, so other spellings of `id` are renamed too, as is a log's own `id` when its values repeat.
    """
    seen = {"id"}
    renames: dict[str, str] = {}
    columns = []
    ids = [str(row["id"]).strip() for row in rows if row.get("id") is not None]
    if len(set(ids)) < len(ids):
        renames["id"] = "id_2"
        seen.add("id_2")
        columns.append(
            ColumnDefinition(name="id_2", description="Identifier from the log.")
        )
    for column in definition.columns:
        if column.name == "id":
            columns.append(column)
            continue
        name, suffix = column.name, 2
        while name.lower() in seen:
            name, suffix = f"{column.name}_{suffix}", suffix + 1
        seen.add(name.lower())
        if name != column.name:
            renames[column.name] = name
            column = column.model_copy(update={"name": name})
        columns.append(column)
    if not renames:
        return definition, rows
    definition = definition.model_copy(update={"columns": columns})
    rows = [
        {renames.get(key, key): value for key, value in row.items()} for row in rows
    ]
    return definition, rows


def _parse_and_merge(
    file_inputs: list[FileInput],
    classification: ClassificationResult,
) -> ParserPipelineResult:
    """Parse all files using the appropriate parser for each file type.

    - Binary files (``is_binary=True``) are routed to ``binary_file`` parser.
    - Text files are parsed with ``universal_ai``, falling back to ``raw_ingest``.

    Confidence aggregation uses conservative row-weighted scoring:
      - Each parser's confidence is weighted by its row contribution.
      - Fallback usage incurs a penalty.
      - If raw_ingest contributes >=50% of rows the result is capped at 0.55.
      - If raw_ingest contributes >=80% of rows the result is capped at 0.45.
    """
    merged_table_definitions: list[TableDefinition] = []
    merged_records: dict[str, list[dict[str, Any]]] = {}
    merged_warnings: list[str] = []
    used_parser_keys: list[str] = []
    # Track per-parser confidence and row counts for weighted aggregation
    parser_confidences: list[float] = []
    parser_row_counts: list[int] = []
    merged_diagnostics: dict[str, Any] = {
        "fallbacks": [],
        "parser_runs": [],
    }

    def merge_parser_result(
        result: ParserPipelineResult,
        *,
        source_filename: str,
        fallback: bool = False,
    ) -> int:
        """Merge a single parser run into the aggregate result.

        ZIP and tar archives expand to multiple ``FileInput`` objects.  Parser
        runs are merged by table name so each member can produce its own table
        without overwriting tables from previous members.
        """

        for definition in result.table_definitions:
            definition, rows = _distinct_columns(
                definition, result.records.get(definition.table_name, [])
            )
            merged_table_definitions.append(definition)
            if definition.table_name in result.records:
                result.records[definition.table_name] = rows
        for table_name, rows in result.records.items():
            merged_records.setdefault(table_name, []).extend(rows)
        merged_warnings.extend(result.warnings)
        used_parser_keys.append(result.parser_key)

        row_count = sum(len(rows) for rows in result.records.values())
        parser_confidences.append(result.confidence)
        parser_row_counts.append(row_count)

        merged_diagnostics["parser_runs"].append(
            {
                "parser_key": result.parser_key,
                "source": source_filename,
                "tables": list(result.records.keys()),
                "row_count": row_count,
                "fallback": fallback,
                "diagnostics": result.diagnostics,
            }
        )
        return row_count

    # ── Split binary vs. text files ──────────────────────────────────
    binary_inputs = [file for file in file_inputs if file.is_binary]
    text_inputs = [file for file in file_inputs if not file.is_binary]

    fallback_used = False  # tracks whether raw_ingest fallback was used
    raw_ingest_row_count = 0

    # ── Parse binary files with BinaryFileParser ─────────────────────
    if binary_inputs:
        try:
            merge_parser_result(
                BinaryFileParser().parse(binary_inputs),
                source_filename=", ".join(
                    file_input.filename for file_input in binary_inputs
                ),
            )
        except Exception as error:
            logger.exception("Binary file parser failed")
            merged_warnings.append("Binary file parser failed.")
            merged_diagnostics["fallbacks"].append(
                {
                    "from_parser": BINARY_PARSER_KEY,
                    "to_parser": "(none)",
                    "reason": type(error).__name__,
                }
            )

    # ── Parse text files with universal AI parser ────────────────────
    # Process each decoded member independently.  Passing every ZIP member to
    # one AI parser run lets the schema/extraction sample be dominated by the
    # first member and can collapse all rows into a single table named after
    # 0.csv.  Per-file runs preserve every archive member and allow mixed
    # schemas to naturally produce multiple tables.
    for text_input in text_inputs:
        filename = text_input.filename
        failure = {
            "from_parser": "universal_ai",
            "reason": "AI parser produced no rows",
        }
        try:
            ai_result = UniversalAIParser().parse(text_input, classification)
            if any(ai_result.records.values()):
                merge_parser_result(ai_result, source_filename=filename)
                continue
            merged_warnings.extend(ai_result.warnings)
        except Exception as error:
            logger.exception("Universal AI parser failed for %s", filename)
            merged_warnings.append(f"Universal AI parser failed for {filename}.")
            failure = {"from_parser": "(none)", "reason": type(error).__name__}

        fallback_used = True
        merged_diagnostics["fallbacks"].append(
            {"source": filename, "to_parser": "raw_ingest", **failure}
        )
        try:
            raw_ingest_row_count += merge_parser_result(
                RawIngestFallbackParser().parse(text_input),
                source_filename=filename,
                fallback=True,
            )
        except Exception:
            logger.exception("Raw ingest fallback also failed for %s", filename)
            merged_warnings.append(f"Raw ingest fallback also failed for {filename}.")

    # ── Conservative confidence aggregation ──────────────────────────
    total_rows = sum(parser_row_counts)

    if total_rows == 0:
        final_confidence = 0.0
    else:
        # Row-weighted average of parser confidences
        weighted_confidence = (
            sum(
                conf * count
                for conf, count in zip(parser_confidences, parser_row_counts)
            )
            / total_rows
        )

        # Determine raw_ingest row ratio (if fallback was used)
        raw_ingest_row_ratio = 0.0
        fallback_penalty = 0.0
        applied_cap = None

        if fallback_used:
            raw_ingest_row_ratio = raw_ingest_row_count / total_rows
            # Fallback penalty scales with how much of the data came from raw_ingest.
            fallback_penalty = 0.15 + 0.25 * raw_ingest_row_ratio

        final_confidence = weighted_confidence - fallback_penalty

        # Apply caps for fallback-heavy results
        if raw_ingest_row_ratio >= 0.80:
            final_confidence = min(final_confidence, 0.45)
            applied_cap = 0.45
        elif raw_ingest_row_ratio >= 0.50:
            final_confidence = min(final_confidence, 0.55)
            applied_cap = 0.55

        final_confidence = max(0.0, min(1.0, final_confidence))

        merged_diagnostics["confidence_aggregation"] = {
            "formula_version": "orchestrator-v1",
            "weighted_confidence": round(weighted_confidence, 4),
            "fallback_used": fallback_used,
            "raw_ingest_row_ratio": round(raw_ingest_row_ratio, 4),
            "fallback_penalty": round(fallback_penalty, 4),
            "applied_cap": applied_cap,
            "final_confidence": round(final_confidence, 4),
        }

    final_parser_key = (
        used_parser_keys[0] if len(set(used_parser_keys)) == 1 else "mixed"
    )

    merged_diagnostics["parser_used"] = final_parser_key
    merged_diagnostics["row_counts"] = {
        table_name: len(rows) for table_name, rows in merged_records.items()
    }

    return ParserPipelineResult(
        table_definitions=merged_table_definitions,
        records=merged_records,
        parser_key=final_parser_key,
        warnings=merged_warnings,
        confidence=round(final_confidence, 2),
        diagnostics=merged_diagnostics,
    )


# ── Megabase persistence ─────────────────────────────────────────────────

# The parsers' column types, as the megabase names them.
MEGABASE_TYPES = {
    "TEXT": "text",
    "INTEGER": "integer",
    "BIGINT": "bigint",
    "FLOAT": "float",
    "BOOLEAN": "boolean",
    "TIMESTAMP": "datetime",
    "BYTEA": "bytea",
}


def _persist_artifacts(
    db: Database,
    group_id: str,
    result: ParserPipelineResult,
    process_id: str,
    process_result: str,
    file_id: str,
) -> None:
    """Write each table to the megabase, then record the tables and the finished process in one batch.

    The batch is guarded on the process still running, so a file deleted mid-parse leaves no orphaned tables. The
    tables of the file's earlier processes are replaced only here, so a failed parse keeps the data it had.
    """
    tables = megabase(group_id)
    created: list[str] = []
    try:
        for table_definition in result.table_definitions:
            rows = result.records.get(table_definition.table_name, [])
            if not rows:
                logger.debug(
                    "Skipping empty table=%s (0 rows)", table_definition.table_name
                )
                continue
            _create_table(tables, table_definition)
            created.append(table_definition.table_name)
            _insert_rows(tables, table_definition, rows)
            logger.debug(
                "Persisted table=%s rows=%d", table_definition.table_name, len(rows)
            )

        replaced = file_table_names(db, file_id)
        with db.batch() as batch:
            batch.guard(
                "EXISTS (SELECT 1 FROM log_processes WHERE id=? AND status='processing')",
                (process_id,),
            )
            for table_definition in result.table_definitions:
                if table_definition.table_name in created:
                    _record_table(batch, group_id, table_definition)
            batch.execute(
                f"""UPDATE log_processes SET result=?, status='completed', error=NULL, updated_at={NOW}
                WHERE id=?""",
                (process_result, process_id),
            )
            if replaced:
                forget_tables(batch, group_id, replaced)
    except Exception:
        drop_tables(group_id, created)
        raise
    drop_tables(group_id, replaced)


def _create_table(database: Database, table_definition: TableDefinition) -> None:
    schema = {
        "columns": [
            {
                "name": column.name,
                "type": MEGABASE_TYPES[column.sql_type],
                "nullable": column.nullable,
                "primary_key": column.primary_key,
                "description": column.description,
            }
            for column in table_definition.columns
        ]
    }

    megabase_create_table(database, table_definition.table_name, schema)


def _insert_rows(
    database: Database,
    table_definition: TableDefinition,
    rows: list[dict[str, Any]],
) -> None:
    types = {column.name: column.sql_type for column in table_definition.columns}
    payloads = [
        {
            key: parse_timestamp(value) if types[key] == "TIMESTAMP" else value
            for key, value in row.items()
            if key in types
        }
        for row in rows
    ]
    megabase_insert_records(database, table_definition.table_name, payloads)


def _record_table(
    batch: Batch, group_id: str, table_definition: TableDefinition
) -> None:
    schema_json = json.dumps(
        [
            {
                "name": column.name,
                "type": column.sql_type,
                "nullable": column.nullable,
                "primary_key": column.primary_key,
                "description": column.description,
            }
            for column in table_definition.columns
        ],
        ensure_ascii=True,
    )
    batch.execute(
        'INSERT INTO log_tables (id,group_id,name,"table",schema) VALUES (?,?,?,?,?)',
        (
            table_definition.table_name,
            group_id,
            table_definition.display_name,
            table_definition.table_name,
            schema_json,
        ),
    )


def _fail(db: Database, process_id: str, message: str) -> None:
    try:
        db.execute(
            f"UPDATE log_processes SET status='failed', error=?, updated_at={NOW} WHERE id=?",
            (message, process_id),
        )
    except DataError:
        logger.exception("Could not persist failure for process %s", process_id)
