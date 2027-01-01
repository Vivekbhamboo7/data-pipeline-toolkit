"""Incremental-load watermark tracking.

A watermark records the highest value (timestamp or id) already
loaded for a source, so the next run only extracts newer rows - the
standard incremental pattern in ETL jobs.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


class WatermarkStore:
    """JSON-file backed store of per-source watermarks."""

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self._data: dict[str, dict[str, Any]] = {}
        if self.path.exists():
            with open(self.path, encoding="utf-8") as fh:
                self._data = json.load(fh)

    def get(self, source: str, default: Any = None) -> Any:
        entry = self._data.get(source)
        return entry["value"] if entry else default

    def set(self, source: str, value: Any) -> None:
        self._data[source] = {
            "value": value,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        self._save()

    def sources(self) -> list[str]:
        return sorted(self._data)

    def reset(self, source: str) -> bool:
        if source in self._data:
            del self._data[source]
            self._save()
            return True
        return False

    def _save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.path, "w", encoding="utf-8") as fh:
            json.dump(self._data, fh, indent=2, default=str)
            fh.write("\n")


def filter_new_rows(rows: list[dict[str, Any]], column: str, watermark: Any
                    ) -> tuple[list[dict[str, Any]], Any]:
    """Return rows with ``column`` greater than ``watermark`` and the new max.

    Comparison is string-based for ISO dates/timestamps and numeric for
    numbers, matching how source systems usually expose a change column.
    """
    values = [r[column] for r in rows if r.get(column) is not None]
    # Use the same ordering for filtering and advancing the watermark.
    # Keep the existing text comparison for dates and mixed input.
    numeric = (watermark is None or isinstance(watermark, (int, float))) and all(
        isinstance(value, (int, float)) for value in values)

    def key(value: Any) -> Any:
        return value if numeric else str(value)

    if watermark is None:
        return list(rows), max(values, key=key, default=None)

    threshold = key(watermark)
    new_rows = [r for r in rows
                if r.get(column) is not None and key(r[column]) > threshold]
    return new_rows, max((r[column] for r in new_rows), key=key, default=watermark)
