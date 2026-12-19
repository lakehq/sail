# SPDX-License-Identifier: Apache-2.0

"""Non-SQL Arrow physical type tests for structured JSON, CSV, and XML temporal functions."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pyarrow as pa
import pytest
from pyarrow import ipc
from pyspark.sql import functions as F  # noqa: N812

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.spark(skip_if_jvm=True, reason="Sail Arrow IPC reader for non-Spark physical Arrow types")


def _write_arrow(directory: Path, table: pa.Table, name: str = "part0.arrow") -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / name
    with pa.OSFile(str(path), "wb") as sink, ipc.new_file(sink, table.schema) as writer:
        writer.write_table(table)
    return directory


def test_arrow_time32_date64_dictionary_and_multi_unit_to_csv_json_xml(spark, tmp_path: Path) -> None:
    old_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "+05:30:45")
        struct_arr = pa.StructArray.from_arrays(
            [
                pa.array([0], type=pa.timestamp("s", tz="UTC")),
                pa.array([86_400_000], type=pa.date64()),
                pa.array([52_205], type=pa.time32("s")),
            ],
            names=["ts", "d", "tm"],
        )
        dict_csv = pa.DictionaryArray.from_arrays(
            pa.array([0], type=pa.int8()),
            pa.array(["1970-01-01 05:30:45,1970-01-02,14:30:05"], type=pa.string()),
        )
        src = _write_arrow(tmp_path / "m6_arrow_src", pa.table({"st": struct_arr, "raw_csv": dict_csv}))
        df = spark.read.format("arrow").load(str(src))
        row = df.select(
            F.to_csv("st").alias("csv_out"),
            F.to_json("st").alias("json_out"),
            F.to_xml("st").alias("xml_out"),
            F.expr("unix_seconds(from_csv(raw_csv, 'ts TIMESTAMP, d DATE, tm TIME(0)').ts)").alias("parsed_s"),
        ).collect()[0]
        assert "1970-01-01T05:30:45.000+05:30:45,1970-01-02,14:30:05" in row.csv_out
        assert '"tm":"14:30:05"' in row.json_out
        assert "<tm>14:30:05</tm>" in row.xml_out
        assert row.parsed_s == 0
    finally:
        spark.conf.set("spark.sql.session.timeZone", old_tz)
