"""Tests for the SQLite load target and aggregation helpers.

Run: python3 -m unittest discover -s tests -v
"""

import csv
import io
import json
import sqlite3
import sys
import tempfile
import unittest
from contextlib import closing, redirect_stdout
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from data_pipeline_toolkit import (  # noqa: E402
    Column, Pipeline, Schema, group_by_aggregate, load_rows,
)
from data_pipeline_toolkit.cli import main as cli_main  # noqa: E402
from data_pipeline_toolkit.ingestion import write_csv  # noqa: E402

SCHEMA = Schema([
    Column("order_id", "int", nullable=False, unique=True),
    Column("customer", "str", nullable=False),
    Column("amount", "float", nullable=False, min_value=0),
])

ROWS = [
    {"order_id": 1, "customer": "Asha", "amount": 499.0},
    {"order_id": 2, "customer": "Rohan", "amount": 1250.5},
    {"order_id": 3, "customer": "Meera", "amount": 299.0},
]


class TestSqliteTarget(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.db = self.dir / "app.db"

    def tearDown(self):
        self.tmp.cleanup()

    def fetch(self, sql):
        conn = sqlite3.connect(self.db)
        try:
            return conn.execute(sql).fetchall()
        finally:
            conn.close()

    def test_insert_creates_table_from_schema(self):
        result = load_rows(self.db, "orders", ROWS, schema=SCHEMA)
        self.assertEqual((result.inserted, result.updated, result.rejected),
                         (3, 0, 0))
        self.assertEqual(self.fetch("SELECT COUNT(*) FROM orders"), [(3,)])
        self.assertEqual(
            self.fetch("SELECT customer FROM orders WHERE order_id = 2"),
            [("Rohan",)])

    def test_insert_infers_types_without_schema(self):
        result = load_rows(self.db, "t", [{"id": 1, "name": "x", "score": 1.5}])
        self.assertEqual(result.inserted, 1)
        cols = {r[1]: r[2] for r in self.fetch("PRAGMA table_info(t)")}
        self.assertEqual(cols, {"id": "INTEGER", "name": "TEXT",
                                "score": "REAL"})

    def test_upsert_updates_existing_key(self):
        load_rows(self.db, "orders", ROWS, schema=SCHEMA,
                  primary_key="order_id")
        changed = [dict(ROWS[0], amount=599.0),
                   {"order_id": 4, "customer": "Kiran", "amount": 100.0}]
        result = load_rows(self.db, "orders", changed, schema=SCHEMA,
                           primary_key="order_id")
        self.assertEqual((result.inserted, result.updated), (1, 1))
        self.assertEqual(self.fetch("SELECT COUNT(*) FROM orders"), [(4,)])
        self.assertEqual(
            self.fetch("SELECT amount FROM orders WHERE order_id = 1"),
            [(599.0,)])

    def test_upsert_counts_use_the_existing_integer_key_in_dry_run_and_real_load(self):
        load_rows(self.db, "items", [{"id": 1, "label": "old"}], primary_key="id")
        batch = [{"id": "01", "label": "changed"},
                 {"id": "2", "label": "new"},
                 {"id": "02", "label": "latest"}]
        preview = load_rows(self.db, "items", batch, primary_key="id", dry_run=True)
        self.assertEqual(self.fetch("SELECT * FROM items"), [(1, "old")])
        result = load_rows(self.db, "items", batch, primary_key="id")
        self.assertEqual(self.fetch("SELECT * FROM items ORDER BY id"),
                         [(1, "changed"), (2, "latest")])
        self.assertEqual((result.inserted, result.updated), (1, 2))
        self.assertEqual(preview, result)

    def test_composite_key_respects_sqlite_collation(self):
        with closing(sqlite3.connect(self.db)) as conn:
            conn.execute("CREATE TABLE items (shop TEXT COLLATE NOCASE, id INTEGER, "
                         "label TEXT, PRIMARY KEY (shop, id))")
        rows = [{"shop": "A", "id": 1, "label": "old"},
                {"shop": "a", "id": "1", "label": "changed"},
                {"shop": "B", "id": 1, "label": "other"}]
        result = load_rows(self.db, "items", rows, primary_key=["shop", "id"])
        self.assertEqual(self.fetch("SELECT COUNT(*) FROM items"), [(2,)])
        self.assertEqual((result.inserted, result.updated), (2, 1))

    def test_nulls_in_composite_keys_do_not_conflict(self):
        rows = [{"shop": "B", "id": None, "label": "first"},
                {"shop": "B", "id": None, "label": "second"}]
        result = load_rows(self.db, "items", rows, primary_key=["shop", "id"])
        self.assertEqual(self.fetch("SELECT COUNT(*) FROM items"), [(2,)])
        self.assertEqual((result.inserted, result.updated), (2, 0))

    def test_upsert_rolls_back_the_batch_after_a_constraint_error(self):
        with closing(sqlite3.connect(self.db)) as conn:
            conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT UNIQUE)")
        rows = [{"id": 1, "label": "same"}, {"id": 2, "label": "same"}]
        with self.assertRaises(sqlite3.IntegrityError):
            load_rows(self.db, "items", rows, primary_key="id")
        self.assertEqual(self.fetch("SELECT * FROM items"), [])

    def test_primary_key_only_counts_existing_keys_as_updates(self):
        result = load_rows(self.db, "items", [{"id": 1}, {"id": 1}], primary_key="id")
        self.assertEqual((result.inserted, result.updated), (1, 1))
        self.assertEqual(self.fetch("SELECT * FROM items"), [(1,)])

    def test_rejects_written_with_reason(self):
        rows = ROWS + [
            {"order_id": 4, "customer": "Bad", "amount": -50.0},
            {"order_id": 5, "customer": None, "amount": 10.0},
        ]
        reject_path = self.dir / "rejects.csv"
        result = load_rows(self.db, "orders", rows, schema=SCHEMA,
                           primary_key="order_id", reject_path=reject_path)
        self.assertEqual((result.inserted, result.rejected), (3, 2))
        self.assertEqual(self.fetch("SELECT COUNT(*) FROM orders"), [(3,)])
        with reject_path.open(newline="") as fh:
            rejects = list(csv.DictReader(fh))
        self.assertEqual(len(rejects), 2)
        self.assertIn("below minimum", rejects[0]["_reject_reason"])
        self.assertIn("null value", rejects[1]["_reject_reason"])
        self.assertEqual(rejects[0]["customer"], "Bad")

    def test_rejects_counted_without_reject_file(self):
        rows = [{"order_id": 1, "customer": "Asha", "amount": -1.0}]
        result = load_rows(self.db, "orders", rows, schema=SCHEMA)
        self.assertEqual((result.inserted, result.rejected), (0, 1))
        self.assertIsNone(result.reject_path)

    def test_pipeline_load_step(self):
        result = (Pipeline("orders")
                  .with_schema(SCHEMA)
                  .load_to_sqlite(str(self.db), "orders",
                                  primary_key="order_id",
                                  reject_path=str(self.dir / "r.csv"))
                  .run(ROWS + [{"order_id": 9, "customer": "X",
                                "amount": -5.0}]))
        self.assertIsNotNone(result.load_result)
        self.assertEqual(result.load_result.inserted, 3)
        self.assertEqual(result.load_result.rejected, 1)
        self.assertIn("load:", result.summary())

    def test_cli_load_command(self):
        csv_path = write_csv(
            [{"order_id": "1", "customer": "Asha", "amount": "499"}],
            self.dir / "in.csv")
        rc = cli_main(["load", str(csv_path), str(self.db), "orders",
                       "--primary-key", "order_id"])
        self.assertEqual(rc, 0)
        self.assertEqual(self.fetch("SELECT customer FROM orders"),
                         [("Asha",)])

    def test_cli_dry_run_validates_without_creating_outputs(self):
        src = self.dir / "in.json"
        src.write_text(json.dumps(ROWS + [dict(ROWS[0], order_id=4, amount=-1)]),
                       encoding="utf-8")
        schema_file = self.dir / "schema.json"
        schema_file.write_text(json.dumps([
            {"name": "order_id", "type": "int"},
            {"name": "customer", "type": "str"},
            {"name": "amount", "type": "float", "min_value": 0},
        ]), encoding="utf-8")
        rejects = self.dir / "output" / "rejects.csv"
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(cli_main([
                "load", str(src), str(self.db), "orders", "--schema", str(schema_file),
                "--rejects", str(rejects), "--dry-run",
            ]), 0)
        self.assertIn("inserted=3 updated=0 rejected=1", out.getvalue())
        self.assertFalse(self.db.exists())
        self.assertFalse(rejects.parent.exists())

    def test_dry_run_matches_real_upsert_and_preserves_existing_outputs(self):
        load_rows(self.db, "orders", ROWS, schema=SCHEMA, primary_key="order_id")
        before = self.db.read_bytes()
        rejects = self.dir / "rejects.csv"
        rejects.write_bytes(b"existing reject report\n")
        changed = [dict(ROWS[0], amount=600), dict(ROWS[1], order_id=4),
                   dict(ROWS[2], order_id=5, amount=-1)]
        result = load_rows(self.db, "orders", changed, schema=SCHEMA,
                           primary_key="order_id", reject_path=rejects, dry_run=True)
        self.assertEqual((result.inserted, result.updated, result.rejected), (1, 1, 1))
        self.assertIsNone(result.reject_path)
        self.assertEqual(self.db.read_bytes(), before)
        self.assertEqual(rejects.read_bytes(), b"existing reject report\n")
        real = load_rows(self.db, "orders", changed, schema=SCHEMA,
                         primary_key="order_id")
        self.assertEqual(result, real)


class TestGroupByAggregate(unittest.TestCase):
    ROWS = [
        {"city": "Pune", "amount": 100.0},
        {"city": "Pune", "amount": 300.0},
        {"city": "Delhi", "amount": 200.0},
        {"city": "Delhi", "amount": None},
    ]

    def test_sum_count_avg(self):
        out = group_by_aggregate(self.ROWS, ["city"],
                                 {"amount": "sum", "*": "count"})
        self.assertEqual(out[0], {"city": "Pune", "amount_sum": 400.0,
                                  "count": 2})
        self.assertEqual(out[1]["amount_sum"], 200.0)
        avg = group_by_aggregate(self.ROWS, ["city"], {"amount": "avg"})
        self.assertEqual(avg[0]["amount_avg"], 200.0)
        self.assertEqual(avg[1]["amount_avg"], 200.0)  # null skipped

    def test_min_max_and_bad_aggregation(self):
        out = group_by_aggregate(self.ROWS, ["city"], {"amount": "max"})
        self.assertEqual(out[0]["amount_max"], 300.0)
        with self.assertRaises(ValueError):
            group_by_aggregate(self.ROWS, ["city"], {"amount": "median"})


if __name__ == "__main__":
    unittest.main()
