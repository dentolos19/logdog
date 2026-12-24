from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from parsers.contracts import (
        ClassificationResult,
        ParserPipelineResult,
    )
    from parsers.preprocessor import FileInput

logger = logging.getLogger(__name__)


class ParserPipeline(ABC):
    """Abstract base for a parser pipeline."""

    parser_key: str = ""

    @abstractmethod
    def parse(
        self,
        file_inputs: list[FileInput],
        classification: ClassificationResult,
    ) -> ParserPipelineResult: ...

    def ingest(
        self,
        file_inputs: list[FileInput],
        classification: ClassificationResult,
    ) -> ParserPipelineResult:
        return self.parse(file_inputs, classification)


class _ParserRegistry:
    """Singleton registry of parser pipelines.

    Currently registers exactly two pipelines:
        *universal_ai* — AI-driven universal parser.
        *raw_ingest*  — safety fallback (line-oriented raw ingest).
    """

    def __init__(self) -> None:
        self._pipelines: dict[str, ParserPipeline] = {}
        self._discovery_done = False

    def register(self, pipeline: ParserPipeline) -> None:
        if not pipeline.parser_key:
            raise ValueError("parser_key must be set for parser pipeline registration")

        if pipeline.parser_key in self._pipelines:
            logger.warning(
                "Overwriting parser pipeline for key '%s'.", pipeline.parser_key
            )

        self._pipelines[pipeline.parser_key] = pipeline
        logger.debug("Registered parser pipeline: %s", pipeline.parser_key)

    def route(self, parser_key: str) -> ParserPipeline:
        self.discover()
        if parser_key not in self._pipelines:
            raise KeyError(
                f"No parser pipeline registered for key '{parser_key}'. Registered keys: {sorted(self._pipelines)}"
            )
        return self._pipelines[parser_key]

    def registered_keys(self) -> list[str]:
        self.discover()
        return list(self._pipelines.keys())

    def discover(self, force: bool = False) -> None:
        if self._discovery_done and not force:
            return

        if force:
            self._pipelines.clear()

        try:
            from parsers.engine import (
                BinaryFileParser,
                RawIngestFallbackParser,
                UniversalAIParser,
            )

            self.register(UniversalAIParser())
            self.register(BinaryFileParser())
            self.register(RawIngestFallbackParser())
        except Exception as error:  # noqa: BLE001
            logger.warning("Could not register parser pipelines: %s", error)

        self._discovery_done = True


ParserRegistry = _ParserRegistry()
