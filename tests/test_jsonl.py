"""Regression coverage for JSON Lines aliases and CLI input detection."""

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


class TestJsonl(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = Path(self.tmp.name)

    def test_public_alias_preserves_existing_reader(self):
        import data_pipeline_toolkit
        from data_pipeline_toolkit import read_json_lines, read_jsonl
        from data_pipeline_toolkit.ingestion import read_jsonl as ingestion_read_jsonl

        self.assertIs(read_jsonl, read_json_lines)
        self.assertIs(read_jsonl, ingestion_read_jsonl)
        self.assertIn("read_jsonl", data_pipeline_toolkit.__all__)
        src = self.dir / "rows.jsonl"
        src.write_text('{"id": 1, "ok": true, "name": "café"}\n\n'
                       '{"id": 2, "ok": false, "name": null}\n', encoding="utf-8")
        self.assertEqual(read_jsonl(src), [
            {"id": 1, "ok": True, "name": "café"},
            {"id": 2, "ok": False, "name": None},
        ])

    def test_alias_keeps_physical_line_numbers(self):
        from data_pipeline_toolkit import read_jsonl

        src = self.dir / "bad.jsonl"
        for value, message in (("not json", "Invalid JSON on line 3"),
                               ("[]", "Line 3 is not a JSON object")):
            with self.subTest(value=value):
                src.write_text('{"id": 1}\n\n' + value + "\n", encoding="utf-8")
                with self.assertRaisesRegex(ValueError, message):
                    read_jsonl(src)

    def run_convert(self, src, dst):
        return subprocess.run(
            [sys.executable, "-m", "data_pipeline_toolkit", "convert",
             str(src), str(dst)],
            cwd=Path(__file__).resolve().parents[1],
            capture_output=True, check=False, timeout=10,
        )

    def test_cli_accepts_both_json_lines_extensions(self):
        rows = [{"id": 1, "ready": True}, {"id": 2, "ready": False}]
        for suffix in (".jsonl", ".ndjson", ".JSONL"):
            with self.subTest(suffix=suffix):
                src = self.dir / ("rows" + suffix)
                dst = self.dir / "out.json"
                src.write_text(json.dumps(rows[0]) + "\n\n" +
                               json.dumps(rows[1]) + "\n", encoding="utf-8")
                result = self.run_convert(src, dst)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stderr, b"")
                self.assertEqual(json.loads(dst.read_text(encoding="utf-8")), rows)

    def test_cli_reports_bad_line_without_writing_output(self):
        src = self.dir / "bad.jsonl"
        dst = self.dir / "out.json"
        for value, message in (("not json", b"Invalid JSON on line 3"),
                               ("[]", b"Line 3 is not a JSON object")):
            with self.subTest(value=value):
                src.write_text('{"id": 1}\n\n' + value + "\n", encoding="utf-8")
                result = self.run_convert(src, dst)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(message, result.stderr)
                self.assertFalse(dst.exists())


if __name__ == "__main__":
    unittest.main()
