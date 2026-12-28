# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import json

import pytest

from pysail.tests._dev.spark.catalog.unity.conftest import (
    _delta_api_table,
    _location_to_path,
    _table_location,
    _unity_table_info,
)
from pysail.tests._dev.spark.delta.utils import _active_files, _check_parquet_pages, _effective


@pytest.mark.parametrize("managed", [True, False], ids=["managed", "external"])
def test_unity_delta_parquet_properties(
    spark, database, managed, unity_storage_root, unity_rest_url, unity_uses_delta_api
):
    table = f"{database}.t"
    location = "" if managed else f"LOCATION '{(unity_storage_root / database).as_uri()}'"
    version = "delta.parquet.format.version"
    prefix = "delta.dataSkippingStringPrefixLength"
    spark.sql(
        f"CREATE TABLE {table} (s STRING) USING DELTA {location} TBLPROPERTIES ('{version}'='2.12.0', '{prefix}'='2')"
    )
    spark.sql(f"INSERT INTO {table} VALUES ('abcdef')")  # noqa: S608
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('{version}'='1.0.0', '{prefix}'='4')")
    spark.sql(f"INSERT INTO {table} VALUES ('uvwxyz')")  # noqa: S608
    assert spark.table(table).orderBy("s").collect() == [("abcdef",), ("uvwxyz",)]

    path = _location_to_path(_table_location(spark, table))
    metadata = _effective(path, "metaData")
    properties = {version: "1.0.0", prefix: "4"}
    assert properties.items() <= metadata["configuration"].items()
    if managed:
        assert properties.items() <= _unity_table_info(unity_rest_url, table)["properties"].items()
        if unity_uses_delta_api:
            state = _delta_api_table(unity_rest_url, table)
            assert state["latest-table-version"] == 3
            assert properties.items() <= state["metadata"]["properties"].items()

    (field,) = json.loads(metadata["schemaString"])["fields"]
    column = field["metadata"].get("delta.columnMapping.physicalName", "s")
    expected = [(True, "abcdef", "ab"), (False, "uvwxyz", "uvwx")]
    for add, (v2, value, bound) in zip(_active_files(path), expected, strict=True):
        assert _check_parquet_pages(path, add, v2=v2) == [{column: value}]
        stats = json.loads(add.stats)
        assert stats["minValues"] == {column: bound}
        assert stats["maxValues"] == {column: bound + "\x7f"}
        assert stats["nullCount"] == {column: 0}
