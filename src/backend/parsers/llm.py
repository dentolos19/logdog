from __future__ import annotations

import json
import logging
from typing import Any

from parsers.contracts import AiColumnPlan, AiExtractionBatch, AiSchemaPlan

logger = logging.getLogger(__name__)

# The characters of input records an extraction prompt holds.
MAX_RECORDS_LENGTH = 10_000


class LlmEngine:
    """AI engine for format-agnostic log schema discovery and extraction."""

    def __init__(self) -> None:
        self._model = None

    # ── Lazy-load the LLM model ───────────────────────────────────────

    def _get_model(self):
        if self._model is None:
            from lib.ai import get_generative_model

            self._model = get_generative_model()
        return self._model

    # ── Schema discovery from structured records ─────────────────────

    def discover_schema_from_records(
        self,
        records: list[dict[str, Any]],
        filename: str = "",
    ) -> AiSchemaPlan | None:
        """Ask the LLM to propose a compact schema from structured records.

        The records are already parsed, so the LLM can focus on semantic
        column inference rather than on the format.

        Returns an *AiSchemaPlan* or *None*.
        """
        model = self._get_model()
        if model is None:
            return None

        # Serialize a few records for the prompt
        sample_records = records[:8]
        sample_json = json.dumps(
            sample_records, indent=2, default=str, ensure_ascii=False
        )[:7000]

        prompt = (
            "You are a log schema analyzer. Below are structured records from a log file. "
            "Analyze the fields and propose a TABLE SCHEMA that is COMPACT and useful for querying.\n\n"
            "Rules:\n"
            "- Use descriptive snake_case column names\n"
            "- Use appropriate SQL types: TEXT, INTEGER, FLOAT, BOOLEAN, DATETIME\n"
            "- Include an 'extra' column (type TEXT) for any fields that appear in "
            "fewer than half of the records or are event-specific details\n"
            "- Do NOT create columns for fields that are mostly null or very sparse\n"
            "- Prioritize columns that are shared across many records (e.g. timestamp, "
            "service, function_name, log_level, request_id, event_type)\n"
            "- Also treat runtime/request metadata like cold_start, function_memory_size, "
            "function_arn, function_request_id, and xray_trace_id as first-class columns "
            "rather than putting them in extra\n"
            "- Put event-specific details (e.g. bucket, key, rows, cols, table, "
            "exception, stack_trace, duration_ms, memory_size, sheets, notes) "
            "into the 'extra' JSON column\n"
            "- Set confidence to reflect how reliably you think this schema fits\n"
            "- If you cannot detect any structure, return confidence < 0.3\n\n"
            f"Filename: {filename}\n"
            f"Sample records ({len(sample_records)} shown):\n"
            f"{sample_json}"
        )

        try:
            plan = model.generate_structured(prompt, AiSchemaPlan)
            return plan
        except Exception as e:
            logger.exception("llm operation failed")
            logger.warning("AI schema from records failed: %s", e)
            return None

    # ── Row extraction from structured records ───────────────────────

    def extract_rows_from_records(
        self,
        records: list[dict[str, Any]],
        columns: list[AiColumnPlan],
        filename: str = "",
    ) -> AiExtractionBatch | None:
        """Extract rows from structured records, one output row per input record.

        Returns an *AiExtractionBatch* or *None* on failure.
        """
        model = self._get_model()
        if model is None:
            return None

        col_desc = "\n".join(
            f"  - {c.name} ({c.type}): {c.description or '(no description)'}"
            for c in columns
        )

        records_json = json.dumps(records, indent=2, default=str, ensure_ascii=False)[
            :MAX_RECORDS_LENGTH
        ]

        prompt = (
            "Extract one structured row per input record below. "
            "Return a JSON object with keys: 'rows' (list of objects), 'confidence' (0-1).\n\n"
            "Output schema (extract these fields if present; use null for missing values):\n"
            f"{col_desc}\n\n"
            "Rules:\n"
            "- You MUST produce exactly the same number of output rows as input records\n"
            "- Use null for missing values (do not omit keys)\n"
            "- Coerce values to match the expected SQL type\n"
            "- For the 'extra' column: put fields that do not have their own "
            "dedicated column into a JSON object. This includes fields like bucket, key, "
            "rows, cols, table, sheets, notes, header_row, skip_footer, exception, "
            "stack_trace, duration_ms, billed_duration_ms, memory_size_mb, "
            "max_memory_used_mb, segment_id, sampled, dataset_id, exception_name, "
            "json fields, etc.\n"
            "- Exception: always give dedicated columns to common field names like "
            "cold_start, function_memory_size, function_arn, function_request_id, "
            "xray_trace_id, version, event_type, request_id, service, function_name, "
            "level, location, and severity — do NOT put these into 'extra'\n"
            "- Preserve source values from the input records exactly\n"
            "- Set confidence appropriately per batch\n\n"
            f"Source file: {filename}\n"
            f"Input records ({len(records)} total):\n{records_json}"
        )

        try:
            result = model.generate_structured(prompt, AiExtractionBatch)
            return result
        except Exception as e:
            logger.exception("llm operation failed")
            logger.warning("AI record extraction failed: %s", e)
            return None
