"""Row transformations: dedupe, casting, dates, renaming, filtering."""

from __future__ import annotations

from datetime import date, datetime
from typing import Any, Callable, Mapping, Sequence

Row = dict[str, Any]

_TRUE = {"true", "yes", "y", "1"}
_FALSE = {"false", "no", "n", "0"}


def _dedupe_value(value: Any) -> Any:
    """Ignore object key order at any depth while preserving array order."""
    if isinstance(value, dict):
        return frozenset((k, _dedupe_value(v)) for k, v in value.items())
    if isinstance(value, list):
        return tuple(_dedupe_value(v) for v in value)
    return repr(value)


def dedupe(rows: Sequence[Mapping[str, Any]], key_columns: Sequence[str] | None = None,
           *, keep: str = "first") -> list[Row]:
    """Remove duplicate rows, optionally keyed on ``key_columns``.

    ``keep`` is ``"first"`` or ``"last"`` - which occurrence survives,
    like a warehouse MERGE keeping the latest record per key.
    """
    if keep not in ("first", "last"):
        raise ValueError("keep must be 'first' or 'last'")
    seen: dict[tuple, Row] = {}
    order: list[tuple] = []
    for row in rows:
        if key_columns:
            key = tuple(row.get(c) for c in key_columns)
        else:
            key = tuple(sorted((k, _dedupe_value(v)) for k, v in row.items()))
        if key not in seen:
            order.append(key)
            seen[key] = dict(row)
        elif keep == "last":
            seen[key] = dict(row)
    return [seen[k] for k in order]


def _cast_one(value: Any, target: str) -> Any:
    if value is None or (isinstance(value, str) and value.strip() == ""):
        return None
    if target == "str":
        return str(value)
    if target == "int":
        return int(float(value)) if isinstance(value, str) else int(value)
    if target == "float":
        return float(value)
    if target == "bool":
        if isinstance(value, bool):
            return value
        text = str(value).strip().lower()
        if text in _TRUE:
            return True
        if text in _FALSE:
            return False
        raise ValueError(f"cannot cast {value!r} to bool")
    raise ValueError(f"unknown cast target {target!r}")


def cast_types(rows: Sequence[Mapping[str, Any]], casts: Mapping[str, str],
               *, on_error: str = "raise") -> list[Row]:
    """Cast columns to ``str``/``int``/``float``/``bool``.

    ``on_error``: ``"raise"`` stops on a bad value, ``"null"`` sets it
    to ``None`` so a quality check can flag it downstream.
    """
    if on_error not in ("raise", "null"):
        raise ValueError("on_error must be 'raise' or 'null'")
    out: list[Row] = []
    for row in rows:
        new = dict(row)
        for col, target in casts.items():
            if col not in new:
                continue
            try:
                new[col] = _cast_one(new[col], target)
            except (ValueError, TypeError):
                if on_error == "raise":
                    raise
                new[col] = None
        out.append(new)
    return out


def parse_dates(rows: Sequence[Mapping[str, Any]], columns: Sequence[str],
                *, formats: Sequence[str] = ("%Y-%m-%d", "%d/%m/%Y", "%Y-%m-%d %H:%M:%S"),
                on_error: str = "null") -> list[Row]:
    """Parse date/datetime strings into ``date`` objects."""
    out: list[Row] = []
    for row in rows:
        new = dict(row)
        for col in columns:
            value = new.get(col)
            if value is None or isinstance(value, (date, datetime)):
                continue
            parsed = None
            for fmt in formats:
                try:
                    parsed = datetime.strptime(str(value).strip(), fmt).date()
                    break
                except ValueError:
                    continue
            if parsed is None and on_error == "raise":
                raise ValueError(f"cannot parse date {value!r} in column {col!r}")
            new[col] = parsed
        out.append(new)
    return out


def rename_columns(rows: Sequence[Mapping[str, Any]], mapping: Mapping[str, str]) -> list[Row]:
    """Rename columns according to ``mapping`` (old -> new)."""
    return [{mapping.get(k, k): v for k, v in row.items()} for row in rows]


def filter_rows(rows: Sequence[Mapping[str, Any]],
                predicate: Callable[[Mapping[str, Any]], bool]) -> list[Row]:
    """Keep only rows for which ``predicate`` returns True."""
    return [dict(r) for r in rows if predicate(r)]


def add_column(rows: Sequence[Mapping[str, Any]], name: str,
               func: Callable[[Mapping[str, Any]], Any]) -> list[Row]:
    """Add a derived column computed from each row."""
    out = []
    for row in rows:
        new = dict(row)
        new[name] = func(row)
        out.append(new)
    return out


def trim_strings(rows: Sequence[Mapping[str, Any]]) -> list[Row]:
    """Strip surrounding whitespace from every string value."""
    return [{k: (v.strip() if isinstance(v, str) else v) for k, v in row.items()}
            for row in rows]


_AGGREGATIONS = ("sum", "count", "avg", "min", "max")


def group_by_aggregate(rows: Sequence[Mapping[str, Any]],
                       group_columns: Sequence[str],
                       aggregations: Mapping[str, str]) -> list[Row]:
    """Group rows and aggregate, like SQL ``GROUP BY``.

    ``aggregations`` maps a column to one of ``sum``/``count``/``avg``/
    ``min``/``max``; output columns are named ``<column>_<agg>`` (for
    ``count`` the column may be ``"*"`` to count rows, output ``count``).
    Null/non-numeric values are skipped for sum/avg/min/max; a group
    with no usable values gets ``None`` (``0`` for sum). Groups appear
    in first-seen order.
    """
    for col, agg in aggregations.items():
        if agg not in _AGGREGATIONS:
            raise ValueError(
                f"unknown aggregation {agg!r}; expected one of {_AGGREGATIONS}")
    groups: dict[tuple, list[Mapping[str, Any]]] = {}
    order: list[tuple] = []
    for row in rows:
        key = tuple(row.get(c) for c in group_columns)
        if key not in groups:
            groups[key] = []
            order.append(key)
        groups[key].append(row)
    out: list[Row] = []
    for key in order:
        members = groups[key]
        result: Row = dict(zip(group_columns, key))
        for col, agg in aggregations.items():
            name = "count" if col == "*" else f"{col}_{agg}"
            if agg == "count":
                result[name] = (len(members) if col == "*"
                                else sum(1 for r in members
                                         if r.get(col) is not None))
                continue
            values = [r[col] for r in members
                      if isinstance(r.get(col), (int, float))
                      and not isinstance(r.get(col), bool)]
            if agg == "sum":
                result[name] = sum(values) if values else 0
            elif agg == "avg":
                result[name] = sum(values) / len(values) if values else None
            elif agg == "min":
                result[name] = min(values) if values else None
            else:  # max
                result[name] = max(values) if values else None
        out.append(result)
    return out
