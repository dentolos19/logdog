import gzip
import io
import os
import struct
import sys
import tarfile
import unittest
import warnings
import zipfile
import zlib
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch
from uuid import uuid4

os.environ["SECRET_KEY"] = "test-secret-with-at-least-thirty-two-characters"
for name in ("DATABASE_URL", "MEGABASE_URL"):
    os.environ[name] = "postgresql+psycopg://test:test@127.0.0.1/test"
for name in (
    "OPENROUTER_API_KEY",
    "AWS_ACCESS_KEY_ID",
    "AWS_ENDPOINT_URL_S3",
    "AWS_SECRET_ACCESS_KEY",
):
    os.environ[name] = "test"
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src" / "server"))

from fastapi import HTTPException, UploadFile

from lib.models import User
from parsers import orchestrator
from parsers.engine import UniversalAIParser
from parsers.normalization import parse_timestamp
from parsers.preprocessor import FileInput, LogPreprocessorService
from routes import logs


class ArchiveTests(unittest.TestCase):
    def test_universal_parser_retains_records_without_an_ai_schema(self):
        files = [
            FileInput(
                filename="events.csv", content="message,count\nstarted,1\nfinished,2\n"
            )
        ]
        classification = LogPreprocessorService(use_llm=False).classify(files)
        with patch(
            "parsers.llm.LlmEngine.discover_schema_from_records", return_value=None
        ):
            result = UniversalAIParser().parse(files, classification)
        self.assertEqual(len(result.table_definitions), 1)
        rows = next(iter(result.records.values()))
        self.assertEqual(len(rows), 2)
        self.assertTrue(
            {"started", "finished"}.issubset({row["message"] for row in rows})
        )

    def test_invalid_numeric_timestamp_does_not_abort_parsing(self):
        self.assertIsNone(parse_timestamp(float("inf")))
        self.assertIsNone(parse_timestamp(10**100))
        self.assertEqual(
            parse_timestamp(1_700_000_000),
            datetime(2023, 11, 14, 22, 13, 20, tzinfo=UTC),
        )

    def test_zip_members_with_duplicate_names_keep_their_contents(self):
        archive = io.BytesIO()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", UserWarning)
            with zipfile.ZipFile(archive, "w") as zf:
                zf.writestr("same.log", b"first")
                zf.writestr("same.log", b"second")

        members = orchestrator._extract_archive_members("logs.zip", archive.getvalue())
        self.assertEqual(members, [("same.log", b"first"), ("same.log", b"second")])

    def test_oversized_gzip_is_rejected_without_truncating(self):
        with patch.object(orchestrator, "MAX_ARCHIVE_MEMBER_SIZE", 8):
            self.assertEqual(
                orchestrator._extract_archive_members(
                    "a.gz", gzip.compress(b"12345678")
                ),
                [("a", b"12345678")],
            )
            with self.assertRaisesRegex(ValueError, "exceeds"):
                orchestrator._extract_archive_members(
                    "a.gz", gzip.compress(b"123456789")
                )

    def test_oversized_and_excess_zip_members_are_not_silently_omitted(self):
        archive = io.BytesIO()
        with zipfile.ZipFile(archive, "w") as zf:
            zf.writestr("large.log", b"12345")
            zf.writestr("small.log", b"ok")
        with (
            patch.object(orchestrator, "MAX_ARCHIVE_MEMBER_SIZE", 4),
            self.assertRaisesRegex(ValueError, "exceeds"),
        ):
            orchestrator._extract_archive_members("logs.zip", archive.getvalue())
        with (
            patch.object(orchestrator, "MAX_ARCHIVE_MEMBERS", 1),
            self.assertRaisesRegex(ValueError, "members"),
        ):
            orchestrator._extract_archive_members("logs.zip", archive.getvalue())

    def test_nested_archives_share_the_expansion_budget(self):
        inner = io.BytesIO()
        with zipfile.ZipFile(inner, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("nested.log", b"a" * 40)
        outer = io.BytesIO()
        with zipfile.ZipFile(outer, "w") as zf:
            zf.writestr("nested.zip", inner.getvalue())
        with (
            patch.object(
                orchestrator, "MAX_ARCHIVE_TOTAL_SIZE", len(inner.getvalue()) + 10
            ),
            self.assertRaisesRegex(ValueError, "expansion"),
        ):
            orchestrator._decode_payload("outer.zip", outer.getvalue())

    def test_zip_stream_size_is_checked_independently_of_metadata(self):
        archive = io.BytesIO()
        with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("large.log", b"A" * 1_000_000)
        contents = bytearray(archive.getvalue())
        directory = contents.rfind(b"PK\x01\x02")
        struct.pack_into("<I", contents, directory + 16, zlib.crc32(b"A"))
        struct.pack_into("<I", contents, directory + 24, 1)
        with self.assertRaises(ValueError):
            orchestrator._extract_archive_members("logs.zip", bytes(contents))

    def test_supported_zip_compression_methods(self):
        for compression in (
            zipfile.ZIP_STORED,
            zipfile.ZIP_DEFLATED,
            zipfile.ZIP_BZIP2,
            zipfile.ZIP_LZMA,
        ):
            with self.subTest(compression=compression):
                archive = io.BytesIO()
                with zipfile.ZipFile(archive, "w", compression=compression) as zf:
                    zf.writestr("log.txt", b"example log\n" * 100)
                self.assertEqual(
                    orchestrator._extract_archive_members(
                        "logs.zip", archive.getvalue()
                    ),
                    [("log.txt", b"example log\n" * 100)],
                )

    def test_oversized_tar_member_is_not_silently_omitted(self):
        archive = io.BytesIO()
        with tarfile.open(fileobj=archive, mode="w") as tf:
            member = tarfile.TarInfo("large.log")
            member.size = 5
            tf.addfile(member, io.BytesIO(b"12345"))
        with (
            patch.object(orchestrator, "MAX_ARCHIVE_MEMBER_SIZE", 4),
            self.assertRaisesRegex(ValueError, "exceeds"),
        ):
            orchestrator._extract_archive_members("logs.tar", archive.getvalue())

    def test_workbook_contents_obey_archive_limits(self):
        archive = io.BytesIO()
        with zipfile.ZipFile(archive, "w") as zf:
            zf.writestr("[Content_Types].xml", b"12345")
            zf.writestr("xl/workbook.xml", b"ok")
        with (
            patch.object(orchestrator, "MAX_ARCHIVE_MEMBER_SIZE", 4),
            self.assertRaisesRegex(ValueError, "exceeds"),
        ):
            orchestrator._decode_payload("large.xlsx", archive.getvalue())

    def test_sample_workbook_still_decodes(self):
        sample = (
            Path(__file__).resolve().parents[1] / "samples" / "sensor_readings.xlsx"
        )
        self.assertTrue(orchestrator._decode_payload(sample.name, sample.read_bytes()))
        with (
            patch.object(orchestrator, "MAX_XLSX_ROWS_PER_SHEET", 1),
            self.assertRaisesRegex(ValueError, "rows"),
        ):
            orchestrator._decode_payload(sample.name, sample.read_bytes())


class UploadTests(unittest.IsolatedAsyncioTestCase):
    async def test_rejected_batch_does_not_persist_earlier_files(self):
        group = SimpleNamespace(id=uuid4())
        files = [
            UploadFile(filename="first.log", file=io.BytesIO(b"123")),
            UploadFile(filename="second.log", file=io.BytesIO(b"456")),
        ]
        with (
            patch.object(logs, "_MAX_UPLOAD_BYTES", 5),
            patch.object(logs, "_require_owned_group", return_value=group),
            patch.object(logs, "upload_file") as upload,
            self.assertRaises(HTTPException) as raised,
        ):
            user = User(id=uuid4(), email="test@example.test", password="unused")
            await logs.upload_log_files(str(group.id), files, user, Mock())
        self.assertEqual(raised.exception.status_code, 413)
        upload.assert_not_called()


if __name__ == "__main__":
    unittest.main()
