from datetime import timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from datalab_loader.columns import arrow_schema
from datalab_loader.stage import ParquetStager
from loader_fakes import COLUMNS, T0, rows

SCHEMA = arrow_schema(COLUMNS)


def _stager(directory: Path, rows_per_file: int = 3) -> ParquetStager:
    return ParquetStager(
        directory,
        "b1",
        T0,
        SCHEMA,
        rows_per_file=rows_per_file,
        compression="zstd",
    )


def _batch(data: list[dict[str, object]]) -> pa.RecordBatch:
    return pa.RecordBatch.from_pylist(data, schema=SCHEMA)


def test_files_roll_over_and_carry_technical_columns(tmp_path: Path) -> None:
    data = rows(7)
    data[4]["updated_at"] = T0 + timedelta(hours=1)
    with _stager(tmp_path) as stager:
        stager.write(_batch(data[:4]))
        stager.write(_batch(data[4:]))
    result = stager.result
    assert [p.name for p in result.files] == [f"part-0000{i}.parquet" for i in range(3)]
    assert [pq.read_metadata(p).num_rows for p in result.files] == [3, 3, 1]
    assert result.rows == 7
    second = pq.read_table(result.files[1])
    assert set(second.column("_source_file").to_pylist()) == {"part-00001.parquet"}
    assert set(second.column("_batch_id").to_pylist()) == {"b1"}
    assert set(second.column("_loaded_at").to_pylist()) == {T0}


def test_empty_extraction_still_writes_one_file_with_the_schema(tmp_path: Path) -> None:
    with _stager(tmp_path) as stager:
        pass
    assert len(stager.result.files) == 1
    table = pq.read_table(stager.result.files[0])
    assert table.num_rows == 0
    assert table.schema.names[-3:] == ["_loaded_at", "_batch_id", "_source_file"]
