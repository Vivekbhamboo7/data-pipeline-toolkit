"""Data Pipeline Toolkit - a personal ETL utility library.

Original code written by Vivek Bhamboo. Started December 2026.
Standard-library only: ingestion, schema validation, data-quality
checks, transformations, SQL building, and incremental-load tracking.
"""

from .ingestion import read_csv, read_json, read_json_lines, read_jsonl, write_csv, write_json
from .schema import Column, Schema, ValidationError, validate_rows
from .quality import QualityReport, check_unique, run_quality_checks
from .transform import (dedupe, cast_types, parse_dates, rename_columns,
                        filter_rows, group_by_aggregate)
from .sql_builder import SelectQuery, build_insert, quote_identifier
from .watermark import WatermarkStore
from .sqlite_target import LoadResult, create_table, load_rows, write_rejects
from .pipeline import Pipeline, PipelineResult
from .config import load_pipeline_config
from .pandas_adapter import rows_to_dataframe, dataframe_to_rows

__version__ = "0.2.0"

__all__ = [
    "read_csv", "read_json", "read_json_lines", "read_jsonl", "write_csv", "write_json",
    "Column", "Schema", "ValidationError", "validate_rows",
    "QualityReport", "check_unique", "run_quality_checks",
    "dedupe", "cast_types", "parse_dates", "rename_columns", "filter_rows",
    "group_by_aggregate",
    "SelectQuery", "build_insert", "quote_identifier",
    "WatermarkStore", "LoadResult", "create_table", "load_rows", "write_rejects",
    "Pipeline", "PipelineResult", "load_pipeline_config",
    "rows_to_dataframe", "dataframe_to_rows",
    "__version__",
]
