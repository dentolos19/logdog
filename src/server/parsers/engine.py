from __future__ import annotations

import csv
import io
import json
import logging
import os
import re
import time

# ElementTree never resolves external entities, and Python 3.13 bundles an expat that limits entity expansion.
# nosemgrep: python.lang.security.use-defused-xml.use-defused-xml
import xml.etree.ElementTree as ET
from collections.abc import Iterable, Iterator
from typing import Any, ClassVar

from lib.database import MAX_ROW_BYTES
from parsers.binary import (
    detect_magic,
    extract_printable_strings,
    preview_hex,
    sha256_bytes,
)
from parsers.contracts import (
    BASELINE_COLUMN_NAMES,
    BASELINE_COLUMNS,
    BINARY_OVERFLOW_COLUMN,
    BINARY_PARSER_KEY,
    AiExtractionDiagnostics,
    AiSchemaPlan,
    ClassificationResult,
    ColumnDefinition,
    ParserPipelineResult,
    ParserSupportRequest,
    ParserSupportResult,
    StructuralClass,
    TableDefinition,
    build_ddl,
    make_display_name,
    make_megabase_table_name,
)
from parsers.extra_grouping import group_rows_by_extra
from parsers.llm import MAX_RECORDS_LENGTH
from parsers.normalization import (
    coerce_scalar,
    infer_log_level,
    infer_sql_type,
    normalize_iso_timestamp,
    sanitize_identifier,
    unique_identifier,
)
from parsers.preprocessor import FileInput
from parsers.registry import ParserPipeline

logger = logging.getLogger(__name__)

# Prompt version for AI parser diagnostics
AI_PARSER_PROMPT_VERSION = "2.0.0"

# The AI calls one parse job may make to extract rows. Records beyond them are read without the AI.
MAX_AI_BATCHES = int(os.environ.get("LOGDOG_MAX_AI_BATCHES", "100"))
AI_BATCH_RECORDS = 20
# The container sleeps after ten minutes without requests, which would interrupt a longer job.
MAX_AI_SECONDS = 480
# A model that keeps failing is not asked again, so an outage does not hold a worker for hours.
MAX_AI_FAILURES = 3

# Nested JSON objects deeper than this stay inside their parent's column.
MAX_JSON_DEPTH = 8

# ── Generic record normalization (CSV-aware) ───────────────────────────

CSV_DELIMITERS = ",\t|;"
# Python stops at 128 KB per field by default, and one stack trace can be longer. A table row holds up to 1.9 MB.
csv.field_size_limit(MAX_ROW_BYTES)

# Regex for detecting lines that look like the start of a log record
# Matches: ISO timestamps, US date format, syslog-like dates
_LOG_RECORD_START_RE = re.compile(
    r"("
    r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?"  # ISO: 2025-01-01T00:00:00(.ffffff)? or 2025-01-01 00:00:00
    r"|"
    r"\d{2}/\d{2}/\d{4}\s+\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?"  # US: 01/01/2025 00:00:00(.ffffff)?
    r"|"
    r"[A-Z][a-z]{2}\s+\d{1,2}\s+\d{2}:\d{2}:\d{2}"  # Syslog: Jan  1 00:00:00
    r")"
)


def _looks_like_json_lines(lines: list[str]) -> bool:
    """Check if the content looks like newline-delimited JSON (JSONL).

    Returns True if >50% of non-empty lines are valid JSON objects/arrays.
    """
    if not lines:
        return False
    sample = [ln for ln in lines if ln.strip()][:100]
    if not sample:
        return False
    json_count = 0
    for ln in sample:
        stripped = ln.strip()
        if stripped.startswith(("{", "[")):
            try:
                json.loads(stripped)
                json_count += 1
            except (ValueError, RecursionError):
                pass
    return json_count / len(sample) > 0.5


def _split_blank_line_groups(content: str) -> list[dict[str, Any]]:
    """Split content into groups of non-blank lines separated by blank lines.

    Returns a list of dicts, each with:
      - lines: list[str] — the non-blank lines in the group
      - start_line: int — 1-based line number of the first line
      - end_line: int — 1-based line number of the last line
      - raw: str — joined text of the group
    """
    all_lines = content.splitlines()
    groups: list[dict[str, Any]] = []
    current: list[str] = []
    current_start = 1

    for idx, line in enumerate(all_lines):
        line_num = idx + 1
        if not line.strip():
            if current:
                groups.append(
                    {
                        "lines": current,
                        "start_line": current_start,
                        "end_line": line_num - 1,
                        "raw": "\n".join(current),
                    }
                )
                current = []
            current_start = line_num + 1
        else:
            if not current:
                current_start = line_num
            current.append(line)

    if current:
        groups.append(
            {
                "lines": current,
                "start_line": current_start,
                "end_line": len(all_lines),
                "raw": "\n".join(current),
            }
        )

    return groups


def _looks_like_multiline_records(
    groups: list[dict[str, Any]],
    content: str = "",
) -> bool:
    """Check if blank-line-separated groups should be treated as multiline records.

    Returns True when:
      - There is at least one group with 2+ lines
      - There are actual blank lines in the content (not a single block)
      - The first lines of multi-line groups look like event starts or
        continuation lines mostly do NOT look like new event starts
    """
    if not groups:
        return False

    # Require at least one blank-line separator in the content.
    # Without blank lines, a single multi-line group is just unseparated lines.
    if not content or "\n\n" not in content:
        return False

    # If all groups are single-line, no grouping needed
    multi_line_groups = [g for g in groups if len(g["lines"]) > 1]
    if not multi_line_groups:
        return False

    # Check if the first lines of multi-line groups look like event starts
    first_lines = [g["lines"][0] for g in multi_line_groups]
    event_start_hits = sum(1 for ln in first_lines if _LOG_RECORD_START_RE.match(ln))

    # Require >50% of multi-line group first lines to match event start pattern
    if event_start_hits / len(first_lines) > 0.5:
        return True

    # Alternative: check if continuation lines mostly do NOT look like event starts
    all_continuation_lines = []
    for g in multi_line_groups:
        all_continuation_lines.extend(g["lines"][1:])
    if all_continuation_lines:
        continuation_starts = sum(
            1 for ln in all_continuation_lines if _LOG_RECORD_START_RE.match(ln)
        )
        # If <20% of continuation lines look like new events, grouping is likely correct
        if continuation_starts / len(all_continuation_lines) < 0.2:
            return True

    return False


def _extract_leading_timestamp(text: str) -> str:
    """Extract and normalize a leading timestamp from the first line of *text*.

    Tries to normalize to ISO-8601 first. If that fails (e.g. the captured
    text is partial), returns the raw captured text as a best-effort fallback.
    Returns empty string if no timestamp is found.
    """
    first_newline = text.find("\n")
    first_line = text[:first_newline] if first_newline > 0 else text
    match = _LOG_RECORD_START_RE.match(first_line.strip())
    if match:
        raw_ts = match.group(0)
        normalized = normalize_iso_timestamp(raw_ts)
        if normalized:
            return normalized
        # Best-effort fallback: return raw captured text
        return raw_ts
    return ""


def sniff_is_csv(content: str) -> tuple[type[csv.Dialect], bool] | None:
    """Try to detect if *content* is delimiter-separated with quoting.

    Returns *(dialect, has_header)* or *None* if not sniffable.
    """
    try:
        dialect = csv.Sniffer().sniff(content[:8192], delimiters=CSV_DELIMITERS)
        has_header = csv.Sniffer().has_header(content[:4096])
        return dialect, has_header
    except csv.Error:
        return None


def _normalize_json_records(content: str, filename: str) -> list[dict[str, Any]] | None:
    """Parse *content* as a JSON document and emit logical records.

    Returns a list of record dicts, or *None* if *content* is not valid JSON.

    For a top-level JSON object, emits one record with flattened fields.
    For a top-level JSON array of objects, emits one record per element.
    Nested objects and arrays are stored as JSON strings (via
    ``_flatten_json_object``).
    """
    stripped = content.strip()
    if not (stripped.startswith(("{", "["))):
        return None

    try:
        data = json.loads(stripped, strict=False)
    except (ValueError, RecursionError):
        return None

    if isinstance(data, dict):
        # Single document: flatten and emit one record
        flat = _flatten_json_object(data, prefix="")
        record: dict[str, Any] = {
            "source": filename,
            "record_index": 0,
            "raw": stripped[:2000],
            "message": stripped[:500],
        }
        record.update(flat)
        return [record]

    if isinstance(data, list):
        records: list[dict[str, Any]] = []
        for idx, item in enumerate(data):
            if isinstance(item, dict):
                flat = _flatten_json_object(item, prefix="")
                item_json = json.dumps(item, ensure_ascii=True)
                record = {
                    "source": filename,
                    "record_index": idx,
                    "raw": item_json[:2000],
                    "message": item_json[:500],
                }
                record.update(flat)
            else:
                item_json = json.dumps(item, ensure_ascii=True)
                record = {
                    "source": filename,
                    "record_index": idx,
                    "raw": item_json[:2000],
                    "message": item_json[:500],
                }
            records.append(record)
        return records

    return None


def normalize_records(
    content: str,
    filename: str = "",
) -> list[dict[str, Any]]:
    """Convert raw file content into logical records.

    For delimiter-separated content (CSV) it uses ``csv.DictReader`` so
    quoted multiline cells are preserved correctly.  For well-formed XML
    documents it uses DOM-based extraction to emit one record per logical
    row element.  For well-formed JSON documents (object or array) it emits
    one record per logical item.  For everything else it falls back to
    physical-line splitting.

    Returns a list of records.  Each record has at minimum:
        ``source``, ``raw``, ``message``.
    """
    if not content.strip():
        return []

    # Try JSON document normalization first (before CSV sniffing) to
    # catch pretty-printed JSON objects/arrays that would otherwise be
    # fragmented by the CSV sniffer matching on commas inside the JSON.
    json_records = _normalize_json_records(content, filename)
    if json_records is not None:
        return json_records

    # Skip CSV sniffing if content looks like JSON Lines (>50% lines are JSON)
    # to avoid CSV sniffer incorrectly matching JSON lines containing commas.
    all_lines_check = [ln for ln in content.splitlines() if ln.strip()]
    sniffed = None
    if all_lines_check and not _looks_like_json_lines(all_lines_check):
        sniffed = sniff_is_csv(content)

    if sniffed:
        dialect, _has_header = sniffed
        reader = csv.DictReader(io.StringIO(content), dialect=dialect)
        records: list[dict[str, Any]] = []
        for idx, row in enumerate(reader):
            if not any(cell and cell.strip() for cell in row.values()):
                continue
            record = {
                "source": filename,
                "record_index": idx,
            }
            for position, (k, v) in enumerate(row.items()):
                key = k.strip() if k else f"field_{position}"
                record[key] = v
            record["raw"] = _reconstruct_csv_row(dialect, row)
            msg = (
                record.get("message")
                or record.get("Message")
                or record.get("msg")
                or ""
            )
            record["message"] = str(msg).strip() if msg else ""
            records.append(record)
        return records

    # Try XML
    xml_records = _normalize_xml_records(content, filename)
    if xml_records is not None:
        return xml_records

    # ── Fallback: try blank-line-separated multiline grouping first ──
    groups = _split_blank_line_groups(content)

    # Check if the file looks like multiline records separated by blank lines.
    # We only group if there are multi-line groups whose first lines look like
    # event starts (timestamps, etc.) AND the content is not JSONL.
    all_lines = [ln for ln in content.splitlines() if ln.strip()]
    use_multiline = not _looks_like_json_lines(
        all_lines
    ) and _looks_like_multiline_records(groups, content=content)

    if use_multiline:
        records = []
        for idx, group in enumerate(groups):
            raw = group["raw"]
            timestamp = _extract_leading_timestamp(raw)
            records.append(
                {
                    "source": filename,
                    "record_index": idx,
                    "raw": raw,
                    "message": raw[:500],
                    "timestamp": timestamp,
                    "source_line": group["start_line"],
                    "end_line": group["end_line"],
                }
            )
        return records

    # ── Fallback: per-physical-line (default for single-line logs) ──
    records = []
    for idx, line in enumerate(content.splitlines()):
        stripped = line.strip()
        if stripped:
            records.append(
                {
                    "source": filename,
                    "record_index": idx,
                    "raw": line,
                    "message": stripped,
                }
            )
    return records


def _reconstruct_csv_row(dialect: type[csv.Dialect], row: dict[str, str]) -> str:
    """Reconstruct a raw CSV line from a dict row."""
    fieldnames = list(row.keys())
    try:
        import io as _io

        buf = _io.StringIO()
        writer = csv.writer(buf, dialect=dialect)
        writer.writerow([row.get(f, "") for f in fieldnames])
        return buf.getvalue().rstrip("\r\n")
    except Exception:
        logger.exception("engine operation failed")
        return str(row)


# ── XML record normalization ────────────────────────────────────────────

_XML_ROW_GRAIN_MIN_COUNT = 2
"""Minimum number of repeated siblings to be considered a row grain."""


def _normalize_xml_records(content: str, filename: str) -> list[dict[str, Any]] | None:
    """Parse *content* as XML and emit logical records.

    Returns a list of record dicts, or *None* if *content* is not valid XML.
    Each record corresponds to one instance of the detected row-grain element.
    Singleton context fields (e.g. from a ``<Header>`` section) are promoted
    onto every row.
    """
    stripped = content.strip()
    if not (stripped.startswith("<") and ">" in stripped[:200]):
        return None

    try:
        root = ET.fromstring(stripped)
    except ET.ParseError:
        return None

    # ── 1. Find the row-grain element
    grain_tag, grain_parent = _find_xml_row_grain(root)
    if grain_tag is None or grain_parent is None:
        # No repeated element found — emit a single flattened record
        return _flatten_xml_document(root, filename)

    # ── 2. Collect context fields: singleton text values from ancestors
    context: dict[str, Any] = {}
    _collect_xml_context_from_root(root, grain_tag, grain_parent, context)

    # ── 3. Build one record per grain instance
    records: list[dict[str, Any]] = []
    for idx, grain_el in enumerate(grain_parent.findall(grain_tag)):
        record: dict[str, Any] = {
            "source": filename,
            "record_index": idx,
            **context,  # Inherited singleton context
        }
        _flatten_xml_element_into(grain_el, record)

        # Build raw and message
        raw_text = ET.tostring(grain_el, encoding="unicode")
        record["raw"] = raw_text
        record["message"] = _xml_element_summary(grain_el)[:500]
        records.append(record)

    return records


def _find_xml_row_grain(
    element: ET.Element,
) -> tuple[str | None, ET.Element | None]:
    """Walk the tree to find repeated sibling elements (the row grain).

    Returns *(tag_name, parent_element_or_None)*.
    """
    # Count tag occurrences among this element's direct children
    child_tags: dict[str, list[ET.Element]] = {}
    for child in element:
        if child.tag not in ("#text", "#comment"):
            child_tags.setdefault(child.tag, []).append(child)

    for tag, children in child_tags.items():
        if len(children) >= _XML_ROW_GRAIN_MIN_COUNT:
            return tag, element

    # Recurse into containers that look like they wrap a repeated element
    for child in element:
        if child.tag not in ("#text", "#comment"):
            result = _find_xml_row_grain(child)
            if result[0] is not None:
                return result

    return None, None


def _collect_xml_context_from_root(
    root: ET.Element,
    grain_tag: str,
    grain_parent: ET.Element,
    context: dict[str, Any],
    seen_tags: set[str] | None = None,
) -> None:
    """Walk the tree from *root* down, collecting singleton scalar values
    that are NOT part of the row-grain subtree.

    This collects ancestor sibling context (e.g. ToolID/MachineID from Header)
    without needing parent references.
    """
    if seen_tags is None:
        seen_tags = set()

    def _walk(
        element: ET.Element,
        inside_grain_container: bool,
    ) -> None:
        for child in element:
            if child.tag in ("#text", "#comment"):
                continue

            # If we're at the grain_parent level, skip the grain container
            if element is grain_parent and child.tag == grain_tag:
                continue

            # If we're inside the grain container but not at the grain level,
            # skip children of the grain parent that are not the grain itself
            # (they are handled separately)
            if inside_grain_container and element.tag == grain_tag:
                # Don't descend into grain instances
                continue

            has_text = child.text is not None and child.text.strip()
            has_element_children = any(
                c.tag not in ("#text", "#comment") for c in child
            )

            if has_element_children:
                # Container — recurse
                _walk(child, inside_grain_container)
            elif has_text and child.tag not in seen_tags:
                key = _xml_tag_to_snake(child.tag)
                context[key] = child.text.strip()
                seen_tags.add(child.tag)

            # Collect child attributes
            for attr_name, attr_value in child.attrib.items():
                key = _xml_tag_to_snake(attr_name)
                if key not in context:
                    context[key] = attr_value

        # Collect own attributes (except for the grain parent)
        if element is not grain_parent:
            for attr_name, attr_value in element.attrib.items():
                key = _xml_tag_to_snake(attr_name)
                if key not in context:
                    context[key] = attr_value

    _walk(root, inside_grain_container=False)


def _flatten_xml_element_into(
    element: ET.Element,
    record: dict[str, Any],
) -> None:
    """Extract attributes and scalar children from *element* into *record*."""
    # Attributes
    for attr_name, attr_value in element.attrib.items():
        record[_xml_tag_to_snake(attr_name)] = attr_value

    # Scalar child elements
    for child in element:
        if child.tag in ("#text", "#comment"):
            continue
        has_text = child.text is not None and child.text.strip()
        has_element_children = any(c.tag not in ("#text", "#comment") for c in child)
        if has_text and not has_element_children:
            # Leaf element with text
            key = _xml_tag_to_snake(child.tag)
            record[key] = child.text.strip()
            # Also capture attributes as key_unit
            for attr_name, attr_value in child.attrib.items():
                unit_key = f"{key}_{_xml_tag_to_snake(attr_name)}"
                record[unit_key] = attr_value
        elif has_element_children:
            # Recurse
            _flatten_xml_element_into(child, record)


def _flatten_xml_document(
    root: ET.Element,
    filename: str,
) -> list[dict[str, Any]]:
    """Emit a single flattened record for a document with no row grain."""
    record: dict[str, Any] = {
        "source": filename,
        "record_index": 0,
    }
    _flatten_xml_element_into(root, record)
    raw_text = ET.tostring(root, encoding="unicode")
    record["raw"] = raw_text
    record["message"] = _xml_element_summary(root)[:500]
    return [record]


def _xml_element_summary(element: ET.Element) -> str:
    """Short human-readable summary of an XML element."""
    parts = []
    for attr_name, attr_value in element.attrib.items():
        parts.append(f"{attr_name}={attr_value}")
    for child in element:
        if child.tag not in ("#text", "#comment") and child.text and child.text.strip():
            parts.append(f"{_xml_tag_to_snake(child.tag)}={child.text.strip()}")
    if parts:
        return f"{element.tag}: " + ", ".join(parts)
    return element.tag


def _xml_tag_to_snake(tag: str) -> str:
    """Convert an XML tag name to snake_case.

    Handles acronyms: ``ToolID → tool_id``, ``RfPower → rf_power``,
    ``TemperatureUnit → temperature_unit``.
    """
    result = ""
    prev_was_lower = False
    for i, char in enumerate(tag):
        if char.isupper():
            if prev_was_lower:
                result += "_"
            elif (
                i > 0
                and i < len(tag) - 1
                and tag[i - 1].isupper()
                and tag[i + 1].islower()
            ):
                # Transition within an acronym (e.g., RFPower → rf_power).
                # Previous was uppercase, next is lowercase → insert underscore.
                # But skip if we already inserted one (handled by prev_was_lower).
                result += "_"
            result += char.lower()
            prev_was_lower = False
        else:
            result += char.lower()
            prev_was_lower = char != "_"
    return result


def _parse_embedded_payload(record: dict[str, Any]) -> dict[str, Any] | None:
    """Parse the *message* cell of a record if it contains embedded JSON.

    Returns a dict of fields extracted from the JSON payload, or *None*.
    The original message is preserved in ``raw_message``.
    """
    msg = record.get("message", "")
    if not msg or not isinstance(msg, str):
        return None

    stripped = msg.strip()

    # CSV may have already unescaped JSON, or the JSON is stored with CSV
    # double-double-quoting.  Try raw parse first.
    payload = _try_json_parse(stripped)
    if payload is not None:
        return payload

    # If the JSON was CSV-escaped (double-quotes doubled), here it has been
    # read by csv.DictReader which already unescaped "" -> ".  So the JSON
    # in the cell should already be valid JSON.  If it still fails, the cell
    # is not JSON at all.
    return None


def _try_json_parse(text: str) -> dict[str, Any] | None:
    """Try to parse *text* as a JSON object, with some leniency."""
    # Strip outer quotes if they survived CSV unescaping
    t = text.strip()
    if (t.startswith('"') and t.endswith('"')) or (
        t.startswith("'") and t.endswith("'")
    ):
        t = t[1:-1]
    if not (t.startswith(("{", "["))):
        return None
    try:
        data = json.loads(t, strict=False)
    except (ValueError, RecursionError):
        # Try finding JSON inside the text
        try:
            start = t.index("{")
            end = t.rindex("}") + 1
            data = json.loads(t[start:end], strict=False)
        except (ValueError, RecursionError):
            return None
    if isinstance(data, dict):
        return _flatten_json_object(data, prefix="")
    return None


# ── Shared helpers ──────────────────────────────────────────────────────


def _collect_columns(row: dict[str, Any], columns: dict[str, set[Any]]) -> None:
    """Collect column values for type inference."""
    for key, value in row.items():
        if key not in columns:
            columns[key] = set()
        if value is not None:
            # Convert unhashable types to hashable representation
            if isinstance(value, (dict, list)):
                columns[key].add(json.dumps(value, ensure_ascii=True, default=str))
            else:
                columns[key].add(value)


def _column_names(keys: Iterable[str]) -> dict[str, str]:
    """Map each row key to its column name, such as `Tool ID` to `Tool_ID`."""
    seen = set(BASELINE_COLUMN_NAMES)
    return {
        key: key
        if key in BASELINE_COLUMN_NAMES
        else unique_identifier(sanitize_identifier(key), seen)
        for key in keys
    }


def _build_columns(columns: dict[str, set[Any]]) -> list[ColumnDefinition]:
    """Build column definitions from collected data."""
    return [column.model_copy() for column in BASELINE_COLUMNS] + [
        ColumnDefinition(name=name, sql_type=infer_sql_type(list(columns[key])))
        for key, name in _column_names(columns).items()
        if key not in BASELINE_COLUMN_NAMES
    ]


# ── Embedded content enrichment (cross-format) ──────────────────────────


def _flatten_json_object(
    obj: dict[str, Any], prefix: str = "", depth: int = 1
) -> dict[str, Any]:
    """Flatten a JSON object, storing complex types as JSON strings.

    Every level repeats the text of the levels below it, so deeper objects stay inside their parent's string.
    """
    result: dict[str, Any] = {}
    for key, value in obj.items():
        safe_key = sanitize_identifier(f"{prefix}_{key}" if prefix else key)
        if isinstance(value, (str, int, float, bool)) or value is None:
            result[safe_key] = value
        elif isinstance(value, dict):
            result[safe_key] = json.dumps(value, ensure_ascii=True)
            if depth < MAX_JSON_DEPTH:
                result.update(
                    _flatten_json_object(value, prefix=safe_key, depth=depth + 1)
                )
        elif isinstance(value, list):
            result[safe_key] = json.dumps(value, ensure_ascii=True)
        else:
            result[safe_key] = str(value)
    return result


def _flatten_json_scalars(obj: dict, prefix: str = "") -> dict[str, Any]:
    """Flatten JSON keeping only scalar values."""
    result = {}
    for key, value in obj.items():
        safe_key = sanitize_identifier(f"{prefix}{key}" if prefix else key)
        if isinstance(value, (str, int, float, bool)) or value is None:
            result[safe_key] = value
        elif isinstance(value, dict):
            nested = _flatten_json_scalars(value, prefix=f"{safe_key}_")
            result.update(nested)
        elif isinstance(value, list):
            if value and isinstance(value[0], dict):
                result[safe_key] = json.dumps(value, ensure_ascii=True)
            else:
                result[safe_key] = ", ".join(str(v) for v in value)
    return result


def _extract_child_tables(
    data: dict,
    filename: str,
    child_tables: dict[str, dict[str, Any]],
    parent_id: str = "",
    path: str = "",
) -> None:
    """Extract arrays of objects as child tables."""
    for key, value in data.items():
        if isinstance(value, list) and value and isinstance(value[0], dict):
            table_key = f"{path}_{key}" if path else key
            if table_key not in child_tables:
                child_tables[table_key] = {"rows": [], "columns": {}}

            for idx, item in enumerate(value):
                if isinstance(item, dict):
                    row = _flatten_json_scalars(item, prefix="")
                    row["source"] = filename
                    row["parent_id"] = parent_id
                    row["item_index"] = idx
                    row["raw"] = json.dumps(item)[:2000]
                    row["message"] = json.dumps(item)[:500]
                    row["timestamp"] = row.get("timestamp", "")
                    level = infer_log_level(row.get("message", ""))
                    if level is not None:
                        row["log_level"] = level
                    child_tables[table_key]["rows"].append(row)
                    _collect_columns(row, child_tables[table_key]["columns"])

            for item in value:
                if isinstance(item, dict):
                    _extract_child_tables(
                        item, filename, child_tables, parent_id, table_key
                    )
        elif isinstance(value, dict):
            _extract_child_tables(
                value,
                filename,
                child_tables,
                parent_id,
                f"{path}_{key}" if path else key,
            )


def _parse_embedded_json(cell: str) -> dict[str, Any] | None:
    """Parse a cell containing embedded JSON. Returns extracted fields or None."""
    cell = cell.strip()
    if not cell:
        return None
    if (cell.startswith('"') and cell.endswith('"')) or (
        cell.startswith("'") and cell.endswith("'")
    ):
        cell = cell[1:-1]
    cell = cell.replace('""', '"')
    cell = cell.strip()
    if not (cell.startswith(("{", "["))):
        return None
    try:
        data = json.loads(cell, strict=False)
    except (ValueError, RecursionError):
        try:
            start = cell.index("{")
            end = cell.rindex("}") + 1
            data = json.loads(cell[start:end], strict=False)
        except (ValueError, RecursionError):
            return None
    if isinstance(data, dict):
        return _flatten_json_object(data, prefix="")
    if isinstance(data, list) and len(data) > 0 and isinstance(data[0], dict):
        return {"json_array": json.dumps(data, ensure_ascii=True)}
    return None


def _parse_embedded_xml(cell: str) -> dict[str, Any] | None:
    """Parse a cell containing embedded XML. Returns extracted fields or None."""
    cell = cell.strip()
    if not cell:
        return None
    if not (cell.startswith("<") and ">" in cell[:200]):
        return None
    try:
        root = ET.fromstring(cell)
    except ET.ParseError:
        return None
    row: dict[str, Any] = {}
    for attr_name, attr_value in root.attrib.items():
        safe_name = sanitize_identifier(attr_name)
        row[safe_name] = attr_value
    if root.text and root.text.strip():
        row[sanitize_identifier(root.tag)] = root.text.strip()
    for child in root:
        if child.tag not in ("#text", "#comment"):
            _extract_xml_element_data(child, row)
    return row if row else None


def _extract_xml_element_data(elem: ET.Element, row: dict[str, Any]) -> None:
    """Extract data from an XML element into a row dict."""
    for attr_name, attr_value in elem.attrib.items():
        safe_name = sanitize_identifier(attr_name)
        row[safe_name] = attr_value
    if elem.text and elem.text.strip():
        row[sanitize_identifier(elem.tag)] = elem.text.strip()
    for child in elem:
        if child.tag not in ("#text", "#comment"):
            _extract_xml_element_data(child, row)


# Lambda lifecycle parses
_LAMBDA_START_RE = re.compile(r"START\s+RequestId:\s*(\S+)\s+Version:\s*(\S+)")
_LAMBDA_END_RE = re.compile(r"END\s+RequestId:\s*(\S+)")
_LAMBDA_REPORT_RE = re.compile(
    r"REPORT\s+RequestId:\s*(\S+)\s+"
    r"Duration:\s*([\d.]+)\s*ms\s+"
    r"Billed\s+Duration:\s*([\d.]+)\s*ms\s+"
    r"Memory\s+Size:\s*(\d+)\s+MB\s+"
    r"Max\s+Memory\s+Used:\s*(\d+)\s+MB"
)
_LAMBDA_XRAY_RE = re.compile(
    r"XRAY\s+TraceId:\s*(\S+)\s+SegmentId:\s*(\S+)\s+Sampled:\s*(\S+)"
)


def _parse_lambda_lifecycle(cell: str) -> dict[str, Any] | None:
    """Parse AWS Lambda lifecycle messages. Returns extracted fields or None."""
    cell = cell.strip()
    if not cell:
        return None
    m = _LAMBDA_START_RE.match(cell)
    if m:
        return {
            "event_type": "START",
            "request_id": m.group(1),
            "version": m.group(2),
            "message": cell[:500],
        }
    m = _LAMBDA_END_RE.match(cell)
    if m:
        return {"event_type": "END", "request_id": m.group(1), "message": cell[:500]}
    m = _LAMBDA_REPORT_RE.match(cell)
    if m:
        fields: dict[str, Any] = {
            "event_type": "REPORT",
            "request_id": m.group(1),
            "duration_ms": coerce_scalar(m.group(2)),
            "billed_duration_ms": coerce_scalar(m.group(3)),
            "memory_size_mb": coerce_scalar(m.group(4)),
            "max_memory_used_mb": coerce_scalar(m.group(5)),
            "message": cell[:500],
        }
        xray = _LAMBDA_XRAY_RE.search(cell)
        if xray:
            fields["xray_trace_id"] = xray.group(1)
            fields["segment_id"] = xray.group(2)
            fields["sampled"] = xray.group(3).lower() == "true"
        return fields
    m = _LAMBDA_XRAY_RE.match(cell)
    if m:
        return {
            "xray_trace_id": m.group(1),
            "segment_id": m.group(2),
            "sampled": m.group(3).lower() == "true",
            "message": cell[:500],
        }
    return None


# The key length is bounded so a long run of word characters is not rescanned from each of its characters.
LOGFMT_RE = re.compile(r'(\w[\w.\-]{0,63})=(?:"([^"]*)"|(\S+))')


def _parse_logfmt_cell(cell: str) -> dict[str, Any] | None:
    """Parse a cell containing logfmt key=value pairs."""
    cell = cell.strip()
    if not cell:
        return None
    # Skip cells that look like XML or HTML
    if cell.startswith("<") and ">" in cell[:100]:
        return None

    # Require that the text is substantially composed of k=v tokens.
    # Reject mixed text where k=v pairs are a minority.
    tokens = cell.replace("=", " ").split()
    if not tokens:
        return None
    pairs = LOGFMT_RE.findall(cell)
    pair_count = sum(1 for _, quoted, unquoted in pairs if quoted or unquoted)
    if pair_count / len(tokens) < 0.4:
        return None

    if len(pairs) < 2:
        return None
    fields: dict[str, Any] = {}
    for key, val_quoted, val_unquoted in pairs:
        safe_key = sanitize_identifier(key)
        value = val_quoted if val_quoted else val_unquoted
        if value:
            fields[safe_key] = coerce_scalar(value)
    return fields if fields else None


def _enrich_row_fields(
    row: dict[str, Any],
    candidate_fields: list[str] | None = None,
    extra_texts: list[str] | None = None,
) -> dict[str, int]:
    """Inspect candidate fields in a row for embedded structure and enrich.

    Checks each candidate string field for:
        JSON object, XML fragment, Lambda lifecycle, logfmt key=value pairs.

    Skips enrichment if the row already has XML-derived fields (indicates
    the record was pre-parsed by a structured normalizer).

    Returns enrichment stats dict with keys: enriched_count, lifecycle_count.
    """
    # Skip enrichment for rows that already have structured XML/container fields
    if any(
        field in row
        for field in ("temperature", "pressure", "rf_power", "tool_id", "chamber")
    ):
        return {"enriched_count": 0, "lifecycle_count": 0}
    if candidate_fields is None:
        candidate_fields = ["message", "raw"]

    stats: dict[str, int] = {"enriched_count": 0, "lifecycle_count": 0}

    candidates: list[str] = []
    for field in candidate_fields:
        cell = row.get(field)
        if cell and isinstance(cell, str):
            candidates.append(cell)
    if extra_texts:
        candidates.extend(extra_texts)

    for stripped in candidates:
        stripped = stripped.strip()
        if not stripped:
            continue

        enriched = _parse_embedded_json(stripped)
        if enriched:
            _merge_enriched_fields(row, enriched, source_prefix="json")
            stats["enriched_count"] += 1
            continue

        enriched = _parse_embedded_xml(stripped)
        if enriched:
            _merge_enriched_fields(row, enriched, source_prefix="xml")
            stats["enriched_count"] += 1
            continue

        lifecycle = _parse_lambda_lifecycle(stripped)
        if lifecycle:
            row.update(lifecycle)
            stats["lifecycle_count"] += 1
            continue

        logfmt = _parse_logfmt_cell(stripped)
        if logfmt:
            _merge_enriched_fields(row, logfmt, source_prefix="logfmt")
            stats["enriched_count"] += 1

    return stats


def _merge_enriched_fields(
    row: dict[str, Any],
    enriched: dict[str, Any],
    source_prefix: str = "",
) -> None:
    """Merge enriched fields into the row, respecting collision policy.

    Canonical promoted fields (timestamp, message, level, severity) overwrite.
    Other collisions are prefixed with *source_prefix*_ (e.g. json_key).
    """
    had_message = "message" in row and row["message"] is not None
    original_message = row.get("message", "")

    for key, value in enriched.items():
        # The message and the raw line often hold the same fields, which need only one column.
        if key in row and str(row[key]) == str(value):
            continue
        if key in ("timestamp", "message", "level", "severity"):
            row[key] = value
        elif key in row:
            if source_prefix:
                row[f"{source_prefix}_{key}"] = value
            else:
                row[f"enriched_{key}"] = value
        else:
            row[key] = value

    if had_message and row["message"] != original_message:
        row["message_raw"] = original_message


# ── Sparsity control ────────────────────────────────────────────────

SPARSITY_THRESHOLD = 0.6  # columns with >60% null are demoted to attributes
# D1 allows 100 columns; the last one is left for a renamed `id` column.
MAX_TABLE_COLUMNS = 99

COMMON_COLUMNS = frozenset(
    {
        "timestamp",
        "source",
        "event_type",
        "message",
        "log_level",
        "request_id",
        "service",
        "function_name",
        "function_request_id",
        "xray_trace_id",
        "version",
        "severity",
        "cold_start",
        "function_memory_size",
        "function_arn",
        "event_code",
        "machine",
        "warning",
        "action",
        "reticle_id",
    }
)


def _add_to_collect(value: Any, col_map: dict[str, set[Any]], key: str) -> None:
    """Add *value* to *col_map[key]* set, converting unhashable types."""
    if value is not None:
        if isinstance(value, (dict, list)):
            col_map.setdefault(key, set()).add(
                json.dumps(value, ensure_ascii=True, default=str)
            )
        else:
            col_map.setdefault(key, set()).add(value)


def _promote_common_fields_from_extra(row: dict[str, Any]) -> None:
    """Promote fields from ``extra`` that belong as first-class columns.

    Scans the ``extra`` JSON blob for keys that are in *COMMON_COLUMNS*.
    If the row does not already have a meaningful top-level value for that
    key, the value is moved from ``extra`` to the row top level.  Promoted
    keys are removed from ``extra`` to avoid duplication.

    This ensures that deterministic sparsity control, not just the LLM's
    judgment, decides which fields get their own columns.
    """
    extra_raw = row.get("extra")
    if extra_raw is None:
        return

    # Parse the extra value — it may be a JSON string or already a dict
    if isinstance(extra_raw, str):
        try:
            extra_dict = json.loads(extra_raw)
        except (ValueError, TypeError, RecursionError):
            return
    elif isinstance(extra_raw, dict):
        extra_dict = extra_raw
    else:
        return

    if not isinstance(extra_dict, dict) or not extra_dict:
        return

    promoted = False
    for key in list(extra_dict.keys()):
        # Only promote if the row doesn't already carry a meaningful value.
        if key in COMMON_COLUMNS and (
            key not in row or row[key] is None or row[key] == "" or row[key] == "null"
        ):
            row[key] = extra_dict.pop(key)
            promoted = True

    if promoted:
        if extra_dict:
            row["extra"] = json.dumps(
                extra_dict, ensure_ascii=True, default=str, sort_keys=True
            )
        else:
            row["extra"] = "{}"


def _apply_sparsity_control(rows: list[dict[str, Any]]) -> list[ColumnDefinition]:
    """Demote very sparse columns into the ``extra`` JSON column.

    Examines all rows and computes null density per column.  Columns with
    density > *SPARSITY_THRESHOLD* (and not in *COMMON_COLUMNS* or baseline)
    are moved into the ``extra`` dict of each row, as are columns beyond
    *MAX_TABLE_COLUMNS*.

    Returns the final list of *ColumnDefinition* (includes ``extra``).
    """
    if not rows:
        return _build_columns({})

    # ── Promote common fields from extra before density computation ────
    for row in rows:
        _promote_common_fields_from_extra(row)

    # Count the filled values of each column in one pass, since a file can produce a new key in every row
    filled: dict[str, int] = {}
    for row in rows:
        for key, value in row.items():
            filled[key] = filled.get(key, 0) + (value is not None and value != "")

    # Common columns are always kept, and the fullest columns take the places that remain
    common = [key for key in filled if key in COMMON_COLUMNS]
    candidates = [
        key
        for key, count in filled.items()
        if key not in BASELINE_COLUMN_NAMES | COMMON_COLUMNS
        and 1 - count / len(rows) <= SPARSITY_THRESHOLD
    ]
    candidates.sort(key=lambda key: -filled[key])
    available = MAX_TABLE_COLUMNS - len(BASELINE_COLUMN_NAMES) - len(common)
    kept_names = {*BASELINE_COLUMN_NAMES, *common, *candidates[:available]}

    # Collect kept and demoted columns
    kept_cols: dict[str, set[Any]] = {}
    for row in rows:
        demoted: dict[str, Any] = {}
        for key, value in list(row.items()):
            if key in kept_names:
                _add_to_collect(value, kept_cols, key)
            else:
                demoted[key] = value
                del row[key]
        if demoted:
            existing = row.get("extra")
            if isinstance(existing, str):
                try:
                    existing = json.loads(existing)
                except ValueError:
                    pass
            if existing and not isinstance(existing, dict):
                existing = {"extra": existing}
            row["extra"] = json.dumps(
                {**(existing or {}), **demoted},
                ensure_ascii=True,
                default=str,
                sort_keys=True,
            )

    # Build column definitions, and give every row the columns' names
    columns = _build_columns(kept_cols)
    names = _column_names([*BASELINE_COLUMN_NAMES, *kept_cols])
    for row in rows:
        values = {names[key]: value for key, value in row.items() if key in names}
        row.clear()
        row.update(values)

    # Ensure extra column exists (baseline already provides it, but be safe)
    col_names = {c.name for c in columns}
    if "extra" not in col_names:
        columns.append(
            ColumnDefinition(
                name="extra",
                sql_type="TEXT",
                description="JSON blob for sparse or event-specific fields.",
                nullable=True,
            )
        )

    return columns


# ── Confidence scoring helpers ─────────────────────────────────────────


CONFIDENCE_FORMULA_VERSION = "parser-v1"
"""Version identifier for the parser confidence formula."""


def _clamp_confidence(value: float) -> float:
    """Clamp confidence to [0, 1]."""
    return max(0.0, min(1.0, value))


def _value_matches_sql_type(value: Any, sql_type: str) -> bool:
    """Check if a value is compatible with its declared SQL type."""
    if value is None:
        return True
    upper = sql_type.upper()
    if upper == "TEXT":
        return isinstance(value, str)
    if upper in ("INTEGER", "BIGINT"):
        return isinstance(value, int) and not isinstance(value, bool)
    if upper == "FLOAT":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    if upper == "BOOLEAN":
        return isinstance(value, bool)
    if upper in ("DATETIME", "TIMESTAMP"):
        return isinstance(value, str) and len(value) > 0
    return True


def _compute_row_completeness(
    rows: list[dict[str, Any]], columns: list[ColumnDefinition]
) -> float:
    """Fraction of non-baseline, non-null cells across all rows.

    Measures how completely the extracted rows populate the schema columns.
    """
    if not rows or not columns:
        return 0.0
    baseline_names = BASELINE_COLUMN_NAMES
    schema_cols = [
        c for c in columns if c.name not in baseline_names and c.name != "extra"
    ]
    if not schema_cols:
        return 1.0  # no extra columns to judge
    total_cells = len(rows) * len(schema_cols)
    filled = 0
    for row in rows:
        for col in schema_cols:
            val = row.get(col.name)
            if val is not None and val != "":
                filled += 1
    return filled / total_cells if total_cells > 0 else 0.0


def _compute_type_conformity(
    rows: list[dict[str, Any]], columns: list[ColumnDefinition]
) -> float:
    """Fraction of non-null cells whose values match their declared SQL type.

    Measures type-correctness of extracted data.
    """
    if not rows or not columns:
        return 0.0
    baseline_names = BASELINE_COLUMN_NAMES
    schema_cols = [
        c for c in columns if c.name not in baseline_names and c.name != "extra"
    ]
    if not schema_cols:
        return 1.0
    total = 0
    conforming = 0
    for row in rows:
        for col in schema_cols:
            val = row.get(col.name)
            if val is not None:
                total += 1
                if _value_matches_sql_type(val, col.sql_type):
                    conforming += 1
    return conforming / total if total > 0 else 0.0


def _compute_timestamp_success(rows: list[dict[str, Any]]) -> float:
    """Fraction of rows where the timestamp field is non-empty and parseable.

    Timestamp is a critical field for log data; this measures extraction
    quality for this key signal.
    """
    if not rows:
        return 0.0
    from parsers.normalization import parse_timestamp

    success = 0
    for row in rows:
        ts = row.get("timestamp")
        if ts and isinstance(ts, str) and parse_timestamp(ts) is not None:
            success += 1
    return success / len(rows)


def _compute_parser_confidence(
    *,
    total_rows: int,
    successful_batch_count: int,
    failed_batch_count: int,
    rows_from_ai: int,
    rows_from_fallback: int,
    rows: list[dict[str, Any]],
    columns: list[ColumnDefinition],
    llm_average_confidence: float = 0.0,
) -> tuple[float, dict[str, float]]:
    """Compute extraction confidence from observable quality signals.

    The formula combines multiple deterministic signals:
      - batch_success_rate: fraction of extraction batches that succeeded
      - fallback_rate: fraction of rows that came from fallback/repair
      - row_completeness: how fully the schema columns are populated
      - type_conformity: type correctness of extracted values
      - timestamp_parse_success: fraction of rows with parseable timestamps
      - llm_batch_confidence: average LLM-reported batch confidence (if available)

    Returns (confidence, components_dict).
    """
    if total_rows == 0:
        return 0.0, {}

    total_batches = successful_batch_count + failed_batch_count
    batch_success_rate = (
        successful_batch_count / total_batches if total_batches > 0 else 0.0
    )

    total_extracted = rows_from_ai + rows_from_fallback
    fallback_rate = rows_from_fallback / total_extracted if total_extracted > 0 else 0.0

    row_completeness = _compute_row_completeness(rows, columns)
    type_conformity = _compute_type_conformity(rows, columns)
    timestamp_success = _compute_timestamp_success(rows)

    components = {
        "batch_success_rate": round(batch_success_rate, 4),
        "fallback_rate": round(fallback_rate, 4),
        "row_completeness": round(row_completeness, 4),
        "type_conformity": round(type_conformity, 4),
        "timestamp_parse_success": round(timestamp_success, 4),
        "llm_batch_confidence_avg": round(llm_average_confidence, 4),
    }

    # Weighted composite: penalize fallback, reward structural quality
    confidence = (
        0.25 * batch_success_rate
        + 0.20 * (1.0 - fallback_rate)
        + 0.20 * row_completeness
        + 0.15 * type_conformity
        + 0.10 * timestamp_success
        + 0.10 * llm_average_confidence
    )

    return _clamp_confidence(confidence), components


def _compute_raw_fallback_confidence(rows: list[dict[str, Any]]) -> float:
    """Compute confidence for raw-ingest fallback rows.

    Since no AI was used, confidence is based on:
      - row completeness (how many fields beyond baseline were extracted)
      - timestamp success rate
      - enrichment rate (JSON/logfmt/kv found)
      - type conformity for enriched fields
    """
    if not rows:
        return 0.0

    # Count enriched fields per row
    enriched_counts = []
    for row in rows:
        enriched = (
            set(row.keys())
            - BASELINE_COLUMN_NAMES
            - {"source", "message", "source_line"}
        )
        enriched_counts.append(len(enriched))
    avg_enriched = (
        sum(enriched_counts) / len(enriched_counts) if enriched_counts else 0.0
    )

    # Timestamp success
    from parsers.normalization import parse_timestamp

    ts_success = sum(
        1 for r in rows if r.get("timestamp") and parse_timestamp(r.get("timestamp"))
    )
    ts_rate = ts_success / len(rows)

    # Enrichment rate: fraction of rows with at least one enriched field
    enrichment_rate = (
        sum(1 for c in enriched_counts if c > 0) / len(rows) if rows else 0.0
    )

    # Normalized enrichment score (cap at 5 enriched fields = max score)
    enrichment_score = min(avg_enriched / 5.0, 1.0)

    confidence = (
        0.35 * enrichment_rate
        + 0.30 * enrichment_score
        + 0.25 * ts_rate
        + 0.10 * (1.0 if avg_enriched > 0 else 0.0)
    )

    return _clamp_confidence(confidence)


def _ai_batches(
    records: list[dict[str, Any]],
) -> Iterator[list[dict[str, Any]]]:
    """Group records into batches that fit the extraction prompt, which cuts off longer ones."""
    batch: list[dict[str, Any]] = []
    size = 0
    for record in records:
        length = len(json.dumps(record, indent=2, default=str, ensure_ascii=False))
        if batch and (
            len(batch) == AI_BATCH_RECORDS or size + length > MAX_RECORDS_LENGTH
        ):
            yield batch
            batch, size = [], 0
        batch.append(record)
        # `indent` adds two spaces to every line once the record is inside a list.
        size += length + 2 * (len(record) + 2) + 2
    if batch:
        yield batch


# ── AI / Universal Parser ──────────────────────────────────────────────


class UniversalAIParser(ParserPipeline):
    """AI-driven universal parser for any log format.

    Uses a two-stage pipeline:
        1. **Record normalization:**  content is pre-parsed into logical records
           (CSV-aware for delimited files).
        2. **AI enrichment:**  embedded JSON payloads are extracted from cells,
           then an LLM suggests a compact schema and extracts rows.
    Falls through to *RawIngestFallbackParser* on failure.
    """

    parser_key = "universal_ai"

    def parse(
        self,
        file_inputs: list[FileInput],
        classification: ClassificationResult,
    ) -> ParserPipelineResult:
        table_name = make_megabase_table_name()
        all_rows: list[dict[str, Any]] = []
        warnings: list[str] = []
        diag = AiExtractionDiagnostics(
            model="",
            prompt_version=AI_PARSER_PROMPT_VERSION,
            schema_cache_hit=False,
        )

        if not file_inputs:
            return self._empty_result(table_name, "No file inputs provided.")

        filename = file_inputs[0].filename

        # ── 1. Normalize records (CSV-aware) ────────────────────────
        all_records: list[dict[str, Any]] = []
        global_record_index = 0
        for fi in file_inputs:
            records = normalize_records(fi.content, filename=fi.filename)
            for rec in records:
                # ``normalize_records`` indexes records relative to each file.
                # When multiple archive members are parsed together those
                # per-file indexes collide (0.csv:0, 1.csv:0, ...), which can
                # cause AI-extracted rows to be matched back to the first file
                # with the same index.  Use a parser-wide index so source
                # attribution stays correct across ZIP/tar members.
                rec["source"] = fi.filename
                rec["record_index"] = global_record_index
                global_record_index += 1
            all_records.extend(records)

        if not all_records:
            warnings.append("No records could be extracted from the file.")
            diag.fallback_reason = "no_records"
            return self._empty_result(table_name, "No records extracted.")

        # ── 2. Parse embedded JSON payloads ─────────────────────────
        json_enriched_count = 0
        for record in all_records:
            payload = _parse_embedded_payload(record)
            if payload:
                for k, v in payload.items():
                    if k not in ("raw", "source", "record_index") and k not in record:
                        record[k] = v
                json_enriched_count += 1

        # ── 3. Schema discovery (try AI, fall back to dynamic) ──────
        schema_plan: AiSchemaPlan | None = None
        try:
            from parsers.llm import LlmEngine

            llm = LlmEngine()
            # Build sample records from the first N records (with limited size)
            sample_records = []
            for rec in all_records[:6]:
                sr = {}
                for k, v in rec.items():
                    if isinstance(v, str) and len(v) > 500:
                        sr[k] = v[:500]
                    else:
                        sr[k] = v
                sample_records.append(sr)

            schema_plan = llm.discover_schema_from_records(
                sample_records, filename=filename
            )
        except Exception as e:
            logger.exception("engine operation failed")
            logger.debug("AI schema discovery failed: %s", e)

        if schema_plan and schema_plan.confidence >= 0.3:
            diag.schema_confidence = schema_plan.confidence
            diag.model = getattr(llm, "_prompt_version", "") if schema_plan else ""
            columns_plan = schema_plan.columns
        else:
            warnings.append(
                "AI schema discovery returned low confidence or was unavailable; using dynamic schema from data."
                if schema_plan
                else "AI schema discovery unavailable; using dynamic schema from data."
            )
            diag.fallback_reason = "schema_unavailable"
            columns_plan = []

        # ── 4. AI extraction from records ───────────────────────────
        batch_count = 0
        successful_batch_count = 0
        failed_batch_count = 0
        repair_count = 0
        rows_from_ai = 0
        rows_from_fallback = 0
        llm_confidences: list[float] = []

        if columns_plan:
            # Every file of an archive gets an equal share of the job's AI calls.
            file_count = max(1, len(classification.file_classifications))
            batch_limit = max(1, MAX_AI_BATCHES // file_count)
            deadline = time.monotonic() + MAX_AI_SECONDS / file_count
            failures = 0
            for batch_records in _ai_batches(all_records):
                batch_count += 1
                if failures == MAX_AI_FAILURES or time.monotonic() > deadline:
                    batch_limit = min(batch_limit, batch_count - 1)
                try:
                    batch = (
                        llm.extract_rows_from_records(
                            batch_records, columns_plan, filename=filename
                        )
                        if batch_count <= batch_limit
                        else None
                    )
                except Exception as e:
                    logger.exception("engine operation failed")
                    logger.debug(
                        "AI extraction failed for batch %d: %s", batch_count, e
                    )
                    batch = None

                # The AI must answer with one row per record, or some records would be lost.
                if batch and len(batch.rows) == len(batch_records):
                    failures = 0
                    successful_batch_count += 1
                    llm_confidences.append(batch.confidence)
                    for source_record, row_data in zip(batch_records, batch.rows):
                        if isinstance(row_data, dict):
                            row_data.setdefault("source", source_record["source"])
                            if not row_data.get("raw"):
                                row_data["raw"] = source_record.get("raw", "")[:2000]
                            row_data.setdefault("message", "")
                            # Embed enriched fields from the input record
                            rec_idx = row_data.get("record_index")
                            if rec_idx is not None:
                                for rec in batch_records:
                                    if rec.get("record_index") == rec_idx:
                                        for k, v in rec.items():
                                            if k not in row_data and k not in (
                                                "raw",
                                                "source",
                                                "record_index",
                                            ):
                                                row_data[k] = v
                                        break
                            _enrich_row_fields(row_data)
                            row_data.pop("record_index", None)
                            all_rows.append(row_data)
                            rows_from_ai += 1
                else:
                    failures += 1
                    failed_batch_count += 1
                    # Fall back: use the normalized records directly
                    repair_count += 1
                    for rec in batch_records:
                        level = infer_log_level(rec.get("message", ""))
                        row_data = {
                            "source": rec.get("source", filename),
                            "raw": rec.get("raw", "")[:2000],
                            "message": rec.get("message", "")[:500],
                            "timestamp": rec.get("timestamp", ""),
                        }
                        if level is not None:
                            row_data["log_level"] = level
                        # Copy enriched payload fields
                        for k, v in rec.items():
                            if k not in row_data and k not in (
                                "raw",
                                "source",
                                "record_index",
                                "message",
                            ):
                                row_data[k] = v
                        _enrich_row_fields(row_data)
                        all_rows.append(row_data)
                        rows_from_fallback += 1
            if batch_count > batch_limit:
                warnings.append(
                    f"The AI read the first {batch_limit} of {batch_count} batches in {filename}. "
                    "The rest were read without it."
                )
        else:
            # No AI schema — use normalized records directly
            failed_batch_count = 1
            repair_count = 1
            for rec in all_records:
                level = infer_log_level(rec.get("message", ""))
                row_data = {
                    "source": rec.get("source", filename),
                    "raw": rec.get("raw", "")[:2000],
                    "message": rec.get("message", "")[:500],
                    "timestamp": rec.get("timestamp", ""),
                }
                if level is not None:
                    row_data["log_level"] = level
                for k, v in rec.items():
                    if k not in row_data and k not in (
                        "raw",
                        "source",
                        "record_index",
                        "message",
                    ):
                        row_data[k] = v
                _enrich_row_fields(row_data)
                all_rows.append(row_data)
                rows_from_fallback += 1

        # ── 5. Apply sparsity control ───────────────────────────────
        columns = _apply_sparsity_control(all_rows)

        # ── 6. Group rows by extra similarity ───────────────────────
        all_rows = group_rows_by_extra(all_rows)

        llm_average_confidence = (
            round(sum(llm_confidences) / len(llm_confidences), 4)
            if llm_confidences
            else 0.0
        )

        diag.batch_count = batch_count
        diag.total_rows = len(all_rows)
        diag.repair_batch_count = repair_count
        diag.average_confidence = llm_average_confidence
        diag.json_enriched_count = json_enriched_count

        if not all_rows:
            return ParserPipelineResult(
                table_definitions=[],
                records={},
                parser_key=self.parser_key,
                warnings=warnings,
                confidence=0.0,
                diagnostics=diag.model_dump(),
            )

        # Composite confidence from quality signals (no floor)
        final_confidence, conf_components = _compute_parser_confidence(
            total_rows=len(all_rows),
            successful_batch_count=successful_batch_count,
            failed_batch_count=failed_batch_count,
            rows_from_ai=rows_from_ai,
            rows_from_fallback=rows_from_fallback,
            rows=all_rows,
            columns=columns,
            llm_average_confidence=llm_average_confidence,
        )
        diag.confidence_components = conf_components
        diag.confidence_formula_version = CONFIDENCE_FORMULA_VERSION

        table_def = TableDefinition(
            table_name=table_name,
            display_name=make_display_name("ai_universal", None, filename),
            columns=columns,
            ddl=build_ddl(table_name, columns),
        )

        return ParserPipelineResult(
            table_definitions=[table_def],
            records={table_name: all_rows},
            parser_key=self.parser_key,
            warnings=warnings,
            confidence=round(final_confidence, 2),
            diagnostics=diag.model_dump(),
        )

    def supports(self, request: ParserSupportRequest) -> ParserSupportResult:
        return ParserSupportResult(
            parser_key=self.parser_key,
            supported=True,
            score=0.7,
            detected_format="ai_universal",
        )

    def _empty_result(self, table_name: str, reason: str) -> ParserPipelineResult:
        return ParserPipelineResult(
            table_definitions=[],
            records={},
            parser_key=self.parser_key,
            warnings=[reason],
            confidence=0.0,
            diagnostics={"reason": reason, "skip_table": True},
        )


# ── Raw Ingest Fallback Parser ─────────────────────────────────────────


class RawIngestFallbackParser(ParserPipeline):
    """Safety fallback: stores each line as a single row.

    This parser always succeeds and preserves all raw text, ensuring
    uploads never fail completely even when AI parsing is unavailable.
    """

    parser_key = "raw_ingest"

    def parse(
        self,
        file_inputs: list[FileInput],
        classification: ClassificationResult,
    ) -> ParserPipelineResult:
        table_name = make_megabase_table_name()
        all_rows: list[dict[str, Any]] = []

        for file_input in file_inputs:
            for line_number, raw in enumerate(file_input.content.splitlines(), 1):
                if not raw.strip():
                    continue
                level = infer_log_level(raw)
                row: dict[str, Any] = {
                    "source": file_input.filename,
                    "raw": raw[:2000],
                    "message": raw[:500],
                    "timestamp": "",
                    "source_line": line_number,
                }
                if level is not None:
                    row["log_level"] = level

                # Try basic generic extraction
                _enrich_row_fields(row)

                # Try logfmt/kv extraction from raw
                for km, vm, _ in LOGFMT_RE.findall(raw):
                    safe_key = sanitize_identifier(km)
                    row[safe_key] = coerce_scalar(vm)

                # Try ISO timestamp
                ts_match = re.search(
                    r"(\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?)",
                    raw,
                )
                if ts_match:
                    row["timestamp"] = normalize_iso_timestamp(
                        ts_match.group(1)
                    ) or ts_match.group(1)

                all_rows.append(row)

        if not all_rows:
            return ParserPipelineResult(
                table_definitions=[],
                records={},
                parser_key=self.parser_key,
                confidence=0.0,
                warnings=["No rows could be extracted from the raw ingest fallback."],
                diagnostics={"skip_table": True},
            )

        # Compute confidence from raw-row quality signals (enrichment, timestamps)
        final_confidence = _compute_raw_fallback_confidence(all_rows)
        # Track enrichment stats in diagnostics
        enriched_count = sum(
            1
            for r in all_rows
            if len(
                set(r.keys())
                - BASELINE_COLUMN_NAMES
                - {"source", "message", "source_line"}
            )
            > 0
        )
        columns = _apply_sparsity_control(all_rows)

        table_def = TableDefinition(
            table_name=table_name,
            display_name=make_display_name(
                "raw_ingest", None, file_inputs[0].filename if file_inputs else "data"
            ),
            columns=columns,
            ddl=build_ddl(table_name, columns),
        )

        return ParserPipelineResult(
            table_definitions=[table_def],
            records={table_name: all_rows},
            parser_key=self.parser_key,
            confidence=round(final_confidence, 2),
            warnings=["Used raw ingest fallback parser — no AI schema was applied."],
            diagnostics={
                "row_counts": {table_name: len(all_rows)},
                "enriched_row_count": enriched_count,
                "timestamp_success_rate": round(
                    _compute_timestamp_success(all_rows), 4
                ),
                "confidence_formula_version": CONFIDENCE_FORMULA_VERSION,
            },
        )

    def supports(self, request: ParserSupportRequest) -> ParserSupportResult:
        return ParserSupportResult(
            parser_key=self.parser_key,
            supported=True,
            score=0.2,
            detected_format="raw",
        )


# ── Binary File Parser ──────────────────────────────────────────────────


class BinaryFileParser(ParserPipeline):
    """Parser for raw binary files that cannot be decoded as text.

    Emits one row per binary file with metadata columns and the raw unparsed
    bytes stored in a ``raw_binary_overflow`` BYTEA column.

    If string extraction is possible, the extracted printable text is
    stored in ``extracted_text`` and ``message``. The ``raw`` baseline column
    contains a hex preview for display purposes.
    """

    parser_key = BINARY_PARSER_KEY

    # D1 stores rows of up to 2 MB, and the bytes are stored as hex. The complete file stays in object storage.
    MAX_BINARY_OVERFLOW_BYTES = 256 * 1024
    MAX_EXTRACTED_TEXT_LENGTH = 500_000

    # Binary metadata columns (fixed schema)
    BINARY_COLUMNS: ClassVar[list[ColumnDefinition]] = [
        BINARY_OVERFLOW_COLUMN,
        ColumnDefinition(
            name="source",
            sql_type="TEXT",
            nullable=False,
            description="Source filename of the binary file.",
        ),
        ColumnDefinition(
            name="byte_length",
            sql_type="BIGINT",
            nullable=True,
            description="Total byte length of the binary file.",
        ),
        ColumnDefinition(
            name="sha256",
            sql_type="TEXT",
            nullable=True,
            description="SHA-256 hex digest of the raw bytes.",
        ),
        ColumnDefinition(
            name="magic_hex",
            sql_type="TEXT",
            nullable=True,
            description="Magic bytes in space-separated hex format.",
        ),
        ColumnDefinition(
            name="magic_label",
            sql_type="TEXT",
            nullable=True,
            description="Human-readable label for detected magic bytes.",
        ),
        ColumnDefinition(
            name="preview_hex",
            sql_type="TEXT",
            nullable=True,
            description="Hex preview of the first 256 bytes.",
        ),
        ColumnDefinition(
            name="extracted_text",
            sql_type="TEXT",
            nullable=True,
            description="Printable strings extracted from the binary stream.",
        ),
        ColumnDefinition(
            name="extracted_string_count",
            sql_type="INTEGER",
            nullable=True,
            description="Number of printable strings extracted.",
        ),
        ColumnDefinition(
            name="raw_binary_truncated",
            sql_type="BOOLEAN",
            nullable=True,
            description="True if raw_binary_overflow was truncated.",
        ),
        ColumnDefinition(
            name="binary_parse_error",
            sql_type="TEXT",
            nullable=True,
            description="Error message if binary parsing failed.",
        ),
    ]

    def __init__(self) -> None:
        self._binary_column_names = frozenset(c.name for c in self.BINARY_COLUMNS)

    def parse(
        self,
        file_inputs: list[FileInput],
        classification: ClassificationResult,
    ) -> ParserPipelineResult:
        table_name = make_megabase_table_name()
        all_rows: list[dict[str, Any]] = []
        warnings: list[str] = []

        for file_input in file_inputs:
            raw_bytes = file_input.raw_bytes
            if not raw_bytes:
                warnings.append(f"No raw bytes for '{file_input.filename}'.")
                continue

            magic_hex, magic_label = detect_magic(raw_bytes)
            strings = extract_printable_strings(raw_bytes)
            truncated = len(raw_bytes) > self.MAX_BINARY_OVERFLOW_BYTES
            overflow_bytes = raw_bytes[: self.MAX_BINARY_OVERFLOW_BYTES]
            extracted_text = "\n".join(strings)
            if truncated or len(extracted_text) > self.MAX_EXTRACTED_TEXT_LENGTH:
                warnings.append(
                    f"'{file_input.filename}' is too large to store in full. "
                    "The table holds its first bytes and text."
                )

            row: dict[str, Any] = {
                "source": file_input.filename,
                "raw": preview_hex(raw_bytes, max_bytes=128),
                "message": (strings[0][:500] if strings else ""),
                "byte_length": len(raw_bytes),
                "sha256": sha256_bytes(raw_bytes),
                "magic_hex": magic_hex,
                "magic_label": magic_label,
                "preview_hex": preview_hex(raw_bytes),
                "extracted_text": extracted_text[: self.MAX_EXTRACTED_TEXT_LENGTH]
                or None,
                "extracted_string_count": len(strings),
                "raw_binary_overflow": overflow_bytes,
                "raw_binary_truncated": truncated,
                "binary_parse_error": None,
            }

            all_rows.append(row)

        if not all_rows:
            return ParserPipelineResult(
                table_definitions=[],
                records={},
                parser_key=self.parser_key,
                confidence=0.0,
                warnings=warnings,
                diagnostics={"skip_table": True},
            )

        # Build columns: baseline + binary-specific
        columns = list(BASELINE_COLUMNS)
        seen_names: set[str] = set(BASELINE_COLUMN_NAMES)
        for col_def in self.BINARY_COLUMNS:
            if col_def.name not in seen_names:
                columns.append(col_def)
                seen_names.add(col_def.name)

        # Collect dynamic columns from data
        dynamic_cols: dict[str, set[Any]] = {}
        for row in all_rows:
            for key, value in row.items():
                if key not in seen_names and value is not None:
                    dynamic_cols.setdefault(key, set()).add(value)

        for col_name, values in dynamic_cols.items():
            from parsers.normalization import infer_sql_type

            sql_type = infer_sql_type(list(values))
            columns.append(
                ColumnDefinition(
                    name=col_name,
                    sql_type=sql_type,
                    nullable=True,
                )
            )
            seen_names.add(col_name)

        table_def = TableDefinition(
            table_name=table_name,
            display_name=make_display_name(
                self.parser_key,
                None,
                file_inputs[0].filename if file_inputs else "binary",
            ),
            columns=columns,
            ddl=build_ddl(table_name, columns),
        )

        return ParserPipelineResult(
            table_definitions=[table_def],
            records={table_name: all_rows},
            parser_key=self.parser_key,
            confidence=1.0,
            warnings=warnings,
            diagnostics={
                "row_counts": {table_name: len(all_rows)},
                "binary_file_count": len(all_rows),
            },
        )

    def supports(self, request: ParserSupportRequest) -> ParserSupportResult:
        return ParserSupportResult(
            parser_key=self.parser_key,
            supported=request.is_binary,
            score=1.0 if request.is_binary else 0.0,
            detected_format="binary" if request.is_binary else None,
            structural_class=StructuralClass.BINARY if request.is_binary else None,
            reasons=["Binary file detected"] if request.is_binary else [],
        )
