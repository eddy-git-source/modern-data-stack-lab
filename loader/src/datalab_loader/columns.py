"""Column model and PostgreSQL -> Arrow type mapping (RAW contract, ADR 0006)."""

from dataclasses import dataclass

import pyarrow as pa

# Technical columns appended to every row (ADR 0006).
LOADED_AT = "_loaded_at"
BATCH_ID = "_batch_id"
SOURCE_FILE = "_source_file"
TECHNICAL_FIELDS = (
    pa.field(LOADED_AT, pa.timestamp("us")),
    pa.field(BATCH_ID, pa.string()),
    pa.field(SOURCE_FILE, pa.string()),
)

_SIMPLE: dict[str, pa.DataType] = {
    "smallint": pa.int64(),
    "integer": pa.int64(),
    "bigint": pa.int64(),
    "text": pa.string(),
    "character varying": pa.string(),
    "character": pa.string(),
    "date": pa.date32(),
    "boolean": pa.bool_(),
    "double precision": pa.float64(),
    "real": pa.float32(),
    # Converted in the SELECT list (see Column.needs_utc_cast / needs_text_cast).
    "timestamp with time zone": pa.timestamp("us"),
    "timestamp without time zone": pa.timestamp("us"),
    "json": pa.string(),
    "jsonb": pa.string(),
}


class UnsupportedTypeError(TypeError):
    pass


@dataclass(frozen=True)
class Column:
    name: str
    data_type: str  # information_schema.columns.data_type
    precision: int | None = None
    scale: int | None = None

    @property
    def arrow_type(self) -> pa.DataType:
        if self.data_type == "numeric":
            if self.precision is None:
                raise UnsupportedTypeError(f"{self.name}: unbounded numeric is not supported")
            return pa.decimal128(self.precision, self.scale or 0)
        try:
            return _SIMPLE[self.data_type]
        except KeyError:
            raise UnsupportedTypeError(
                f"{self.name}: unsupported type {self.data_type!r}"
            ) from None

    @property
    def needs_utc_cast(self) -> bool:
        """timestamptz is extracted as a naive UTC timestamp (RAW: TIMESTAMP_NTZ in UTC)."""
        return self.data_type == "timestamp with time zone"

    @property
    def needs_text_cast(self) -> bool:
        return self.data_type in {"json", "jsonb"}


def arrow_schema(columns: list[Column], with_technical: bool = False) -> pa.Schema:
    fields = [pa.field(c.name, c.arrow_type) for c in columns]
    if with_technical:
        fields.extend(TECHNICAL_FIELDS)
    return pa.schema(fields)
