from datetime import datetime

import pyarrow as pa
import pytest

from datalab_loader.columns import Column, UnsupportedTypeError, arrow_schema
from datalab_loader.sources.base import ExtractWindow
from datalab_loader.sources.postgres import build_select
from loader_fakes import table_config


def test_postgres_types_map_to_the_raw_contract() -> None:
    assert Column("amount", "numeric", 18, 2).arrow_type == pa.decimal128(18, 2)
    assert Column("id", "bigint").arrow_type == pa.int64()
    assert Column("ts", "timestamp with time zone").arrow_type == pa.timestamp("us")
    assert Column("pk", "jsonb").needs_text_cast


def test_unbounded_numeric_and_unknown_types_are_refused() -> None:
    with pytest.raises(UnsupportedTypeError):
        _ = Column("x", "numeric").arrow_type
    with pytest.raises(UnsupportedTypeError):
        _ = Column("x", "tsvector").arrow_type


def test_technical_columns_are_appended() -> None:
    names = arrow_schema([Column("id", "bigint")], with_technical=True).names
    assert names == ["id", "_loaded_at", "_batch_id", "_source_file"]


def test_select_casts_timestamptz_to_utc_and_filters_the_window() -> None:
    columns = [Column("id", "bigint"), Column("updated_at", "timestamp with time zone")]
    window = ExtractWindow(datetime(2025, 1, 1), datetime(2025, 1, 2))
    text = build_select(table_config(), columns, window).as_string(None)
    assert """("updated_at" at time zone 'UTC') as "updated_at\"""" in text
    assert """where "updated_at" > '2025-01-01 00:00:00'""" in text
    assert """and "updated_at" <= '2025-01-02 00:00:00'""" in text


def test_select_without_bounds_has_no_where_clause() -> None:
    text = build_select(table_config(), [Column("id", "bigint")], ExtractWindow()).as_string(None)
    assert text == 'select "id" from "bank"."items"'
