"""Exercise the aggregate command through the public CLI."""

import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from data_pipeline_toolkit.cli import main


class AggregateTests(unittest.TestCase):
    def aggregate(self, data, func, suffix=".json", group="team", extra=()):
        with tempfile.TemporaryDirectory() as tmp, redirect_stdout(io.StringIO()) as out:
            path = Path(tmp) / ("data" + suffix)
            path.write_text(data, encoding="utf-8")
            self.assertEqual(main(["aggregate", str(path), group, "score",
                                   "--func", func, *extra]), 0)
            return json.loads(out.getvalue())

    def test_sum_csv_casts_numbers_and_sorts_groups(self):
        data = "team,score\nB,1.25\nA,\nB,2\nA,-1\n"
        self.assertEqual(self.aggregate(data, "sum", ".csv"), [
            {"team": "A", "score_sum": -1},
            {"team": "B", "score_sum": 3.25},
        ])

    def test_tsv_and_explicit_delimiter_use_numeric_values(self):
        expected = [{"team": "01", "score_sum": 3.5}]
        for suffix, sep, extra in ((".TSV", "\t", ()), (".csv", "|", ("--delimiter", "|"))):
            with self.subTest(suffix=suffix):
                rows = f"team{sep}score\n01{sep}1.5\n01{sep}2\n"
                self.assertEqual(self.aggregate(rows, "sum", suffix, extra=extra), expected)

    def test_count_includes_text_but_not_null(self):
        rows = [{"team": "C", "score": v} for v in ("pass", None, 0)]
        self.assertEqual(self.aggregate(json.dumps(rows), "count"),
                         [{"team": "C", "score_count": 2}])

    def test_average_skips_nulls_and_sorts_numeric_groups(self):
        rows = [{"team": 10, "score": None}, {"team": 2, "score": 4},
                {"team": 2, "score": None}, {"team": 2, "score": 5}]
        self.assertEqual(self.aggregate(json.dumps(rows), "avg"), [
            {"team": 2, "score_avg": 4.5},
            {"team": 10, "score_avg": None},
        ])

    def test_missing_column_identifies_row_and_name(self):
        for missing in ("team", "score"):
            row = {"team": "A", "score": 0}
            bad = row.copy()
            del bad[missing]
            with self.subTest(missing=missing), self.assertRaisesRegex(
                    SystemExit, f"row 2: missing column '{missing}'"):
                self.aggregate(json.dumps([row, bad]), "count")

    def test_empty_input(self):
        self.assertEqual(self.aggregate("[]", "sum"), [])

    def test_csv_group_labels_are_not_cast_with_the_value(self):
        self.assertEqual(self.aggregate("score\n01\n1\n01\n", "sum", ".csv", "score"), [
            {"score": "01", "score_sum": 2}, {"score": "1", "score_sum": 1},
        ])

    def test_non_finite_sum_is_not_printed_as_json(self):
        with self.assertRaisesRegex(SystemExit, "non-finite"):
            self.aggregate("team,score\nA,inf\n", "sum", ".csv")

    def test_mixed_json_labels_and_null(self):
        rows = [{"team": label, "score": 1} for label in (None, "west", 2)]
        result = self.aggregate(json.dumps(rows), "count")
        self.assertEqual([row["team"] for row in result], [2, "west", None])
