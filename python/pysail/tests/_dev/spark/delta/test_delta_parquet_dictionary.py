# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import json
import uuid
from typing import TYPE_CHECKING

import pytest

from pysail.testing._dev.spark.parquet_dictionary import (
    NARROW_KEYS,
    assert_hinted_view_dictionary_scan,
    assert_narrow_and_special_dictionary_scan,
    write_field_id_narrow_dictionary_parquet,
    write_hinted_view_dictionary_parquet,
    write_narrow_and_special_dictionary_parquet,
)

if TYPE_CHECKING:
    from pathlib import Path


def _commit_delta_table(
    path: Path,
    schema_fields: list[dict],
    data_file: Path,
    num_rows: int,
    *,
    min_reader_version: int = 1,
    min_writer_version: int = 2,
    configuration: dict[str, str] | None = None,
) -> None:
    actions = [
        {"protocol": {"minReaderVersion": min_reader_version, "minWriterVersion": min_writer_version}},
        {
            "metaData": {
                "id": str(uuid.uuid4()),
                "format": {"provider": "parquet", "options": {}},
                "schemaString": json.dumps({"type": "struct", "fields": schema_fields}),
                "partitionColumns": [],
                "configuration": configuration or {},
                "createdTime": 1_700_000_000_000,
            }
        },
        {
            "add": {
                "path": data_file.name,
                "partitionValues": {},
                "size": data_file.stat().st_size,
                "modificationTime": 1_700_000_000_000,
                "dataChange": True,
                "stats": json.dumps({"numRecords": num_rows}),
            }
        },
    ]
    log_dir = path / "_delta_log"
    log_dir.mkdir(parents=True, exist_ok=True)
    (log_dir / "00000000000000000000.json").write_text(
        "".join(json.dumps(action) + "\n" for action in actions),
        encoding="utf-8",
    )


@pytest.mark.parametrize("key_name", NARROW_KEYS.keys())
def test_delta_scan_pyarrow_narrow_and_special_dictionaries(spark, tmp_path, key_name):
    """Delta Lake scans over external PyArrow Parquet files sanitize narrow (<32-bit) and
    non-byte-array ARROW:schema dictionaries across scalar and nested columns.
    """
    table_dir = tmp_path / f"delta_dict_{key_name}"
    table_dir.mkdir(parents=True, exist_ok=True)
    data_file = table_dir / "part-00000.parquet"
    rows = write_narrow_and_special_dictionary_parquet(data_file, NARROW_KEYS[key_name])

    schema_fields = [
        {"name": "id", "type": "long", "nullable": True, "metadata": {}},
        {"name": "s", "type": "string", "nullable": True, "metadata": {}},
        {"name": "ls", "type": "string", "nullable": True, "metadata": {}},
        {"name": "b", "type": "binary", "nullable": True, "metadata": {}},
        {"name": "fsb", "type": "binary", "nullable": True, "metadata": {}},
        {"name": "flag", "type": "boolean", "nullable": True, "metadata": {}},
        {"name": "i64", "type": "long", "nullable": True, "metadata": {}},
        {"name": "dec", "type": "decimal(10,2)", "nullable": True, "metadata": {}},
        {"name": "ts", "type": "timestamp", "nullable": True, "metadata": {}},
        {
            "name": "st",
            "type": {
                "type": "struct",
                "fields": [
                    {"name": "x", "type": "string", "nullable": True, "metadata": {}},
                    {"name": "y", "type": "boolean", "nullable": True, "metadata": {}},
                ],
            },
            "nullable": True,
            "metadata": {},
        },
        {
            "name": "lst",
            "type": {"type": "array", "elementType": "string", "containsNull": True},
            "nullable": True,
            "metadata": {},
        },
        {
            "name": "llst",
            "type": {"type": "array", "elementType": "string", "containsNull": True},
            "nullable": True,
            "metadata": {},
        },
        {
            "name": "fsl",
            "type": {"type": "array", "elementType": "string", "containsNull": True},
            "nullable": True,
            "metadata": {},
        },
        {
            "name": "mp",
            "type": {"type": "map", "keyType": "string", "valueType": "long", "valueContainsNull": True},
            "nullable": True,
            "metadata": {},
        },
    ]
    _commit_delta_table(table_dir, schema_fields, data_file, rows)

    assert_narrow_and_special_dictionary_scan(spark.read.format("delta").load(str(table_dir)))


def test_delta_scan_hinted_view_and_list_view_dictionaries(spark, tmp_path):
    """Delta Lake scans handle ARROW:schema hints with Utf8View, BinaryView, ListView,
    LargeListView, and RunEndEncoded wrapping narrow Int8 dictionaries.
    """
    table_dir = tmp_path / "delta_view_dicts"
    table_dir.mkdir(parents=True, exist_ok=True)
    data_file = table_dir / "part-00000.parquet"
    rows = write_hinted_view_dictionary_parquet(data_file)

    schema_fields = [
        {"name": "id", "type": "long", "nullable": True, "metadata": {}},
        {"name": "sv", "type": "string", "nullable": True, "metadata": {}},
        {"name": "bv", "type": "binary", "nullable": True, "metadata": {}},
        {
            "name": "lv",
            "type": {"type": "array", "elementType": "string", "containsNull": True},
            "nullable": True,
            "metadata": {},
        },
        {
            "name": "llv",
            "type": {"type": "array", "elementType": "string", "containsNull": True},
            "nullable": True,
            "metadata": {},
        },
        {"name": "ree", "type": "string", "nullable": True, "metadata": {}},
    ]
    _commit_delta_table(table_dir, schema_fields, data_file, rows)

    assert_hinted_view_dictionary_scan(spark.read.format("delta").load(str(table_dir)))


@pytest.mark.parametrize("mapping_mode", ["id", "name"])
def test_delta_column_mapping_preserves_field_ids_and_physical_names_on_sanitized_dictionaries(
    spark, tmp_path, mapping_mode
):
    """Delta column mapping (id & name modes) preserves PARQUET:field_id and physicalName
    across sanitized narrow scalar and nested struct dictionary columns.
    """
    table_dir = tmp_path / f"delta_cm_{mapping_mode}"
    table_dir.mkdir(parents=True, exist_ok=True)
    data_file = table_dir / "part-00000.parquet"
    rows = write_field_id_narrow_dictionary_parquet(
        data_file,
        id_name="phys_id",
        str_name="phys_s",
        struct_name="phys_st",
        inner_str_name="phys_x",
        inner_bool_name="phys_y",
        prefix="cm",
    )

    schema_fields = [
        {
            "name": "id",
            "type": "long",
            "nullable": True,
            "metadata": {"delta.columnMapping.id": 1, "delta.columnMapping.physicalName": "phys_id"},
        },
        {
            "name": "label_renamed",
            "type": "string",
            "nullable": True,
            "metadata": {"delta.columnMapping.id": 2, "delta.columnMapping.physicalName": "phys_s"},
        },
        {
            "name": "nested_renamed",
            "type": {
                "type": "struct",
                "fields": [
                    {
                        "name": "inner_str",
                        "type": "string",
                        "nullable": True,
                        "metadata": {"delta.columnMapping.id": 4, "delta.columnMapping.physicalName": "phys_x"},
                    },
                    {
                        "name": "inner_flag",
                        "type": "boolean",
                        "nullable": True,
                        "metadata": {"delta.columnMapping.id": 5, "delta.columnMapping.physicalName": "phys_y"},
                    },
                ],
            },
            "nullable": True,
            "metadata": {"delta.columnMapping.id": 3, "delta.columnMapping.physicalName": "phys_st"},
        },
    ]
    _commit_delta_table(
        table_dir,
        schema_fields,
        data_file,
        rows,
        min_reader_version=2,
        min_writer_version=5,
        configuration={
            "delta.columnMapping.mode": mapping_mode,
            "delta.columnMapping.maxColumnId": "5",
        },
    )

    df = spark.read.format("delta").load(str(table_dir))
    assert df.selectExpr(
        "count(*)",
        "count(distinct label_renamed)",
        "sum(CASE WHEN nested_renamed.inner_flag THEN 1 ELSE 0 END)",
    ).collect() == [(300, 300, 150)]
    assert df.where("id = 250").selectExpr("label_renamed", "nested_renamed.inner_str").collect() == [
        ("cm_250", "cm_250")
    ]
