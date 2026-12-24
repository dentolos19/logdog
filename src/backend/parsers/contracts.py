from __future__ import annotations

from enum import Enum
from pathlib import Path
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, Field

INGESTION_SCHEMA_VERSION = "2.0.0"


class StructuralClass(str, Enum):
    STRUCTURED = "structured"
    SEMI_STRUCTURED = "semi_structured"
    UNSTRUCTURED = "unstructured"
    BINARY = "binary"


class ColumnDefinition(BaseModel):
    name: str
    sql_type: str = "TEXT"
    description: str = ""
    nullable: bool = True
    primary_key: bool = False


class TableDefinition(BaseModel):
    table_name: str
    display_name: str = ""
    columns: list[ColumnDefinition]


class ParserPipelineResult(BaseModel):
    table_definitions: list[TableDefinition]
    records: dict[str, list[dict[str, Any]]]
    parser_key: str
    warnings: list[str] = Field(default_factory=list)
    confidence: float = Field(ge=0.0, le=1.0, default=1.0)
    diagnostics: dict[str, Any] = Field(default_factory=dict)


class FileClassification(BaseModel):
    file_id: str | None = None
    filename: str
    detected_format: str
    structural_class: StructuralClass
    format_confidence: float = Field(ge=0.0, le=1.0)
    line_count: int
    warnings: list[str] = Field(default_factory=list)


class ClassificationResult(BaseModel):
    schema_version: str = INGESTION_SCHEMA_VERSION
    dominant_format: str
    structural_class: StructuralClass
    selected_parser_key: str
    file_classifications: list[FileClassification]
    warnings: list[str] = Field(default_factory=list)
    confidence: float = Field(ge=0.0, le=1.0, default=1.0)
    diagnostics: dict[str, Any] = Field(default_factory=dict)


BINARY_PARSER_KEY = "binary_file"


BASELINE_COLUMNS: list[ColumnDefinition] = [
    ColumnDefinition(
        name="id",
        sql_type="TEXT",
        nullable=False,
        primary_key=True,
        description="Log-provided ID or generated UUIDv7 string.",
    ),
    ColumnDefinition(
        name="timestamp",
        sql_type="TIMESTAMP",
        description="Normalized timezone-aware timestamp.",
    ),
    ColumnDefinition(
        name="raw",
        sql_type="TEXT",
        nullable=False,
        description="Complete original log text.",
    ),
    ColumnDefinition(
        name="extra",
        sql_type="TEXT",
        description="JSON blob for sparse or event-specific fields.",
    ),
]

BASELINE_COLUMN_NAMES: frozenset[str] = frozenset(
    column.name for column in BASELINE_COLUMNS
)

# Binary overflow column — used by BinaryFileParser to store raw unparsed bytes
BINARY_OVERFLOW_COLUMN: ColumnDefinition = ColumnDefinition(
    name="raw_binary_overflow",
    sql_type="BYTEA",
    nullable=True,
    description="Raw unparsed binary bytes that could not be decoded as text.",
)

# ── AI Parser Contracts ────────────────────────────────────────────────────


class AiColumnPlan(BaseModel):
    """AI-suggested column for a parsed log table."""

    name: str = Field(description="Canonical column name")
    type: str = Field(
        default="TEXT",
        description="SQL type: TEXT, INTEGER, BIGINT, FLOAT, BOOLEAN, DATETIME",
    )
    description: str = Field(
        default="", description="Semantic description of the field"
    )
    nullable: bool = True
    source_pattern: str = Field(
        default="",
        description="What the AI looked for (e.g. 'machine ID', 'event code')",
    )


class AiSchemaPlan(BaseModel):
    """Full AI-suggested schema plan for a parsed log file."""

    table_name: str = Field(
        default="", description="Suggested table name (short, kebab-case)"
    )
    display_name: str = Field(default="", description="Human-friendly table name")
    columns: list[AiColumnPlan] = Field(description="Suggested columns")
    confidence: float = Field(
        ge=0.0, le=1.0, description="Overall confidence in this schema"
    )
    notes: str = Field(
        default="", description="Any caveats or notes about the extraction"
    )


class AiExtractionBatch(BaseModel):
    """Structured result from AI extraction of one chunk."""

    rows: list[dict[str, Any]] = Field(description="Extracted row objects")
    confidence: float = Field(
        default=0.0, ge=0.0, le=1.0, description="Per-batch confidence"
    )
    warnings: list[str] = Field(
        default_factory=list, description="Warnings for this batch"
    )


class AiExtractionDiagnostics(BaseModel):
    """Diagnostics for AI-powered parser runs."""

    prompt_version: str = ""
    schema_confidence: float = 0.0
    batch_count: int = 0
    total_rows: int = 0
    repair_batch_count: int = 0
    average_confidence: float = 0.0
    fallback_reason: str = ""
    json_enriched_count: int = 0
    confidence_components: dict[str, float] = Field(default_factory=dict)
    confidence_formula_version: str = ""


def make_display_name(filename: str, parser: str = "") -> str:
    """A readable table name from the file's name, and the parser's when it was not the AI parser."""
    base_name = Path(filename).stem.split(":")[-1]
    return " ".join(filter(None, (base_name, parser))).replace("_", " ").title()


def make_megabase_table_name() -> str:
    return str(uuid4())
