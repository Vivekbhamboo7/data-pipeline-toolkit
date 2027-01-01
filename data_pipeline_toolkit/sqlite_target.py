"""SQLite load target: create, insert, upsert, and reject reporting.

This is the "load" step of the toolkit. Rows are validated against an
optional :class:`~data_pipeline_toolkit.schema.Schema` first; rows that
fail are written to a reject CSV with the reason, the way ETL tools
such as Informatica produce reject files, instead of aborting the
whole load. Good rows are inserted, or upserted by primary key when
one is given (SQLite ``INSERT ... ON CONFLICT ... DO UPDATE``, the
local equivalent of a warehouse MERGE).

Standard library only (``sqlite3``). Identifiers are validated and
quoted via :func:`quote_identifier`; values are always bind
parameters.
"""

from __future__ import annotations

import csv
import sqlite3
from contextlib import closing
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any, Mapping, Sequence

from .config import get_logger
from .schema import Schema, validate_rows
from .sql_builder import quote_identifier

Row = dict[str, Any]

_SQL_TYPES = {
    "str": "TEXT",
    "int": "INTEGER",
    "float": "REAL",
    "bool": "INTEGER",
    "date": "TEXT",
    "any": "TEXT",
}


@dataclass
class LoadResult:
    """Counts from one load run."""

    inserted: int = 0
    updated: int = 0
    rejected: int = 0
    reject_path: str | None = None
    reject_reasons: list[str] = field(default_factory=list)

    @property
    def loaded(self) -> int:
        return self.inserted + self.updated

    def summary(self) -> str:
        text = (f"inserted={self.inserted} updated={self.updated} "
                f"rejected={self.rejected}")
        if self.reject_path:
            text += f" rejects -> {self.reject_path}"
        return text


def _infer_type(value: Any) -> str:
    if isinstance(value, bool):
        return "INTEGER"
    if isinstance(value, int):
        return "INTEGER"
    if isinstance(value, float):
        return "REAL"
    return "TEXT"


def _columns_for(rows: Sequence[Mapping[str, Any]],
                 schema: Schema | None) -> list[tuple[str, str]]:
    """Ordered (name, sql_type) pairs from the schema, else inferred."""
    if schema is not None:
        return [(c.name, _SQL_TYPES[c.type]) for c in schema.columns]
    columns: dict[str, str] = {}
    for row in rows:
        for key, value in row.items():
            if key not in columns:
                columns[key] = _infer_type(value)
            elif value is not None and columns[key] == "TEXT":
                columns[key] = _infer_type(value)
    return list(columns.items())


def create_table(conn: sqlite3.Connection, table: str,
                 rows: Sequence[Mapping[str, Any]] = (),
                 *, schema: Schema | None = None,
                 primary_key: str | Sequence[str] | None = None) -> list[str]:
    """Create ``table`` if it does not exist; return its column names.

    Column types come from ``schema`` when given, otherwise they are
    inferred from the first non-null value seen in ``rows``.
    """
    columns = _columns_for(rows, schema)
    if not columns:
        raise ValueError("cannot create a table with no columns; "
                         "pass rows or a schema")
    pk = [primary_key] if isinstance(primary_key, str) else list(primary_key or [])
    for key in pk:
        if key not in dict(columns):
            raise ValueError(f"primary key column {key!r} not in columns")
    defs = [f"{quote_identifier(name)} {sql_type}" for name, sql_type in columns]
    if pk:
        defs.append("PRIMARY KEY (" + ", ".join(quote_identifier(k) for k in pk) + ")")
    conn.execute(
        f"CREATE TABLE IF NOT EXISTS {quote_identifier(table)} "
        f"({', '.join(defs)})")
    return [name for name, _ in columns]


def _to_db_value(value: Any) -> Any:
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    return value


def write_rejects(rows: Sequence[Mapping[str, Any]], reasons: Sequence[str],
                  path: str | Path) -> Path:
    """Write rejected rows to a CSV with a ``_reject_reason`` column."""
    path = Path(path)
    if path.parent and str(path.parent) not in ("", "."):
        path.parent.mkdir(parents=True, exist_ok=True)
    columns: list[str] = []
    for row in rows:
        for key in row:
            if key not in columns:
                columns.append(key)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=columns + ["_reject_reason"],
                                extrasaction="ignore")
        writer.writeheader()
        for row, reason in zip(rows, reasons):
            out = {k: ("" if row.get(k) is None else row.get(k)) for k in columns}
            out["_reject_reason"] = reason
            writer.writerow(out)
    return path


def load_rows(db_path: str | Path, table: str,
              rows: Sequence[Mapping[str, Any]],
              *, schema: Schema | None = None,
              primary_key: str | Sequence[str] | None = None,
              reject_path: str | Path | None = None,
              dry_run: bool = False) -> LoadResult:
    """Load ``rows`` into a SQLite table, rejecting invalid rows.

    - Creates the table if needed (types from ``schema`` or inferred).
    - With ``schema``, rows failing validation are not loaded; they go
      to ``reject_path`` (CSV with reasons) when given.
    - With ``primary_key``, existing keys are updated (upsert) and new
      keys inserted; counts distinguish the two. Without a primary
      key every good row is a plain insert.
    - With ``dry_run``, runs the load on an in-memory snapshot and skips
      writing the reject file.
    """
    logger = get_logger("sqlite_target")
    rows = [dict(r) for r in rows]
    result = LoadResult()

    good: list[Row] = rows
    if schema is not None and rows:
        errors = validate_rows(rows, schema)
        bad: dict[int, list[str]] = {}
        for err in errors:
            bad.setdefault(err.row_index, []).append(
                f"{err.column}: {err.message}")
        if bad:
            good = [r for i, r in enumerate(rows) if i not in bad]
            rejected = [rows[i] for i in sorted(bad)]
            reasons = ["; ".join(bad[i]) for i in sorted(bad)]
            result.rejected = len(rejected)
            result.reject_reasons = reasons
            if reject_path is not None and not dry_run:
                result.reject_path = str(write_rejects(rejected, reasons,
                                                       reject_path))

    pk = [primary_key] if isinstance(primary_key, str) else list(primary_key or [])
    conn = sqlite3.connect(":memory:" if dry_run else str(db_path))
    try:
        if dry_run and Path(db_path).exists():
            db_uri = Path(db_path).resolve().as_uri() + "?mode=ro"
            with closing(sqlite3.connect(db_uri, uri=True)) as source:
                source.backup(conn)
        columns = create_table(conn, table, good or rows,
                               schema=schema, primary_key=pk or None)
        if good:
            placeholders = ", ".join("?" for _ in columns)
            col_sql = ", ".join(quote_identifier(c) for c in columns)
            if pk:
                updates = [c for c in columns if c not in pk]
                if updates:
                    set_sql = ", ".join(
                        f"{quote_identifier(c)} = excluded.{quote_identifier(c)}"
                        for c in updates)
                    action = f"DO UPDATE SET {set_sql}"
                else:
                    action = "DO NOTHING"
                sql = (f"INSERT INTO {quote_identifier(table)} ({col_sql}) "
                       f"VALUES ({placeholders}) "
                       f"ON CONFLICT ({', '.join(quote_identifier(k) for k in pk)}) "
                       f"{action}")
                # Let SQLite apply the target columns' affinity, collation and
                # NULL semantics. Keep the lookup and upsert in one transaction
                # so later rows see earlier writes and no writer can intervene.
                where = " AND ".join(f"{quote_identifier(k)} = ?" for k in pk)
                lookup = f"SELECT 1 FROM {quote_identifier(table)} WHERE {where} LIMIT 1"
                key_indices = [columns.index(k) for k in pk]
                if not conn.in_transaction:
                    conn.execute("BEGIN IMMEDIATE")
            else:
                sql = (f"INSERT INTO {quote_identifier(table)} ({col_sql}) "
                       f"VALUES ({placeholders})")
            for row in good:
                values = [_to_db_value(row.get(c)) for c in columns]
                exists = False
                if pk:
                    key = [values[i] for i in key_indices]
                    exists = conn.execute(lookup, key).fetchone() is not None
                conn.execute(sql, values)
                if exists:
                    result.updated += 1
                else:
                    result.inserted += 1
        conn.commit()
    finally:
        conn.close()
    if not dry_run:
        logger.info("loaded into %s.%s: %s", db_path, table, result.summary())
    return result
