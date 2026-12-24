"""Limits and data preservation in the parser pipelines."""

import json
import time
import unittest
from unittest import mock

from helpers import fixtures  # noqa: F401
from parsers import engine, orchestrator
from parsers.contracts import (
    AiColumnPlan,
    AiExtractionBatch,
    AiSchemaPlan,
    ParserPipelineResult,
)
from parsers.llm import LlmEngine
from parsers.preprocessor import FileInput, LogPreprocessorService


def parse(content, name="a.log"):
    file = FileInput(filename=name, content=content)
    classification = LogPreprocessorService().classify([file])
    return engine.UniversalAIParser().parse(file, classification)


def rows_of(result):
    return next(iter(result.records.values()))


class ExtractionTests(unittest.TestCase):
    def setUp(self):
        plan = AiSchemaPlan(columns=[AiColumnPlan(name="message")], confidence=0.9)
        patch = mock.patch.object(
            LlmEngine, "discover_schema_from_records", return_value=plan
        )
        patch.start()
        self.addCleanup(patch.stop)

    def extract(self, answer):
        return mock.patch.object(
            LlmEngine, "extract_rows_from_records", side_effect=answer
        )

    def test_ai_calls_are_limited_and_no_record_is_lost(self):
        content = "\n".join(f"event {n}" for n in range(100))

        def answer(records, *_, **__):
            return AiExtractionBatch(
                rows=[{"message": record["message"]} for record in records],
                confidence=1,
            )

        with (
            self.extract(answer) as call,
            mock.patch.object(engine, "MAX_AI_BATCHES", 2),
        ):
            result = parse(content)
        self.assertEqual(call.call_count, 2)
        self.assertEqual(
            [row["message"] for row in rows_of(result)], content.splitlines()
        )
        self.assertEqual(rows_of(result)[0]["raw"], "event 0")
        self.assertIn("2 of 5 batches", " ".join(result.warnings))

    def test_a_short_answer_does_not_drop_records(self):
        with self.extract(
            lambda *_, **__: AiExtractionBatch(rows=[{"message": "one"}], confidence=1)
        ):
            result = parse("one\ntwo\nthree")
        self.assertEqual(
            [row["message"] for row in rows_of(result)], ["one", "two", "three"]
        )

    def test_a_failing_model_is_not_asked_again(self):
        with self.extract(lambda *_, **__: None) as call:
            result = parse("\n".join(f"event {n}" for n in range(200)))
        self.assertEqual(call.call_count, engine.MAX_AI_FAILURES)
        self.assertEqual(len(rows_of(result)), 200)

    def test_ai_calls_stop_when_the_time_is_up(self):
        with (
            self.extract(lambda *_, **__: None) as call,
            mock.patch.object(engine, "MAX_AI_SECONDS", -1),
        ):
            result = parse("\n".join(f"event {n}" for n in range(200)))
        call.assert_not_called()
        self.assertEqual(len(rows_of(result)), 200)

    def test_batches_fit_the_prompt(self):
        records = [{"raw": "x" * 3000, "record_index": n} for n in range(7)]
        batches = list(engine._ai_batches(records))
        self.assertEqual([len(batch) for batch in batches], [3, 3, 1])
        for batch in batches:
            self.assertLessEqual(len(json.dumps(batch, indent=2)), 10_000)


class LimitTests(unittest.TestCase):
    def setUp(self):
        patch = mock.patch.object(
            LlmEngine, "discover_schema_from_records", return_value=None
        )
        patch.start()
        self.addCleanup(patch.stop)

    def test_wide_tables_fit_the_column_limit(self):
        header = ",".join(f"c{n}" for n in range(150))
        values = ",".join(str(n) for n in range(150))
        result = parse(f"{header}\n{values}\n{values}\n", "wide.csv")
        self.assertLessEqual(len(result.table_definitions[0].columns), 99)
        row = rows_of(result)[0]
        self.assertEqual({**row, **json.loads(row["extra"])}["c149"], "149")

    def test_long_json_lines_files_are_not_read_as_csv(self):
        lines = [json.dumps({"seq": n, "tool": "etch, 1"}) for n in range(300)]
        rows = rows_of(parse("\n".join(lines)))
        self.assertEqual([row["seq"] for row in rows], list(range(300)))

    def test_a_message_that_is_not_text_does_not_stop_the_parser(self):
        records = [{"message": None, "code": 1}, {"message": 5, "code": 2}]
        rows = rows_of(parse(json.dumps(records), "events.json"))
        self.assertEqual(
            [(row["message"], row["code"]) for row in rows], [(None, 1), ("5", 2)]
        )

    def test_raw_ingest_stores_one_row_per_line(self):
        result = engine.RawIngestFallbackParser().parse(
            FileInput(filename="a.log", content="a\n\nb=1 c=2\n")
        )
        rows = rows_of(result)
        self.assertEqual(
            [(row["raw"], row["source_line"]) for row in rows],
            [("a", 1), ("b=1 c=2", 3)],
        )

    def test_hostile_lines_parse_in_reasonable_time(self):
        nested = '{"a":' * 500 + '"' + "x" * 200_000 + '"' + "}" * 500
        for content in ("a" * 300_000, "a." * 150_000, nested, "[" * 100_000):
            started = time.monotonic()
            rows = rows_of(parse(content))
            self.assertLess(time.monotonic() - started, 10)
            self.assertLess(len(json.dumps(rows)), 5_000_000)

    def test_results_fit_a_database_row(self):
        rows = [{"raw": "x" * 5000} for _ in range(1500)]
        result = ParserPipelineResult(
            table_definitions=[], records={"t": rows}, parser_key="raw_ingest"
        )
        text = orchestrator._serialize_process_result(result)
        self.assertLessEqual(len(text), orchestrator.MAX_PROCESS_RESULT_LENGTH)
        stored = json.loads(text)
        self.assertEqual(
            stored["diagnostics"]["truncated_records"]["t"],
            {"stored": 250, "total": 1500},
        )
        self.assertEqual(len(stored["records"]["t"]), 250)


if __name__ == "__main__":
    unittest.main()
