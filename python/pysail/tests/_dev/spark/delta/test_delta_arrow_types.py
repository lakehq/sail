# SPDX-License-Identifier: Apache-2.0

"""End-to-end Arrow type coverage for Delta Lake schema conversion, statistics, and decimal promotion.

Uses Sail's built-in ``spark.read.format("arrow")`` reader to feed all 31 Arrow data types
(including non-Spark Arrow types, raw ``ARROW:extension:name`` field metadata, and Arrow
``Decimal32``/``Decimal64``/``Decimal128``/``Decimal256``) directly through Delta Lake's
write, commit, checkpoint ``stats_parsed``, and schema-evolution paths.
"""

from __future__ import annotations

import datetime
import json
import uuid
from decimal import Decimal
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pytest
from pyarrow import ipc
from pyspark.sql import Row

from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.delta.test_delta_clustering import (
    _inject_clustering_commit,
    _read_checkpoint_adds_stats_parsed,
)
from pysail.tests._dev.spark.delta.utils import _commits, _effective

if TYPE_CHECKING:
    from pathlib import Path

_VARIANT_EXT_NAME = b"arrow.parquet.variant"


def _write_arrow_file(directory: Path, table: pa.Table, filename: str = "part0.arrow") -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / filename
    with pa.OSFile(str(target), "wb") as sink, ipc.new_file(sink, table.schema) as writer:
        writer.write_table(table)
    return directory


def _field_json(name: str, data_type: Any, *, nullable: bool = True) -> dict[str, Any]:
    return {"name": name, "type": data_type, "nullable": nullable, "metadata": {}}


def _array_json(element_type: Any, *, contains_null: bool = True) -> dict[str, Any]:
    return {"type": "array", "elementType": element_type, "containsNull": contains_null}


def _map_json(key_type: Any, value_type: Any, *, value_contains_null: bool = True) -> dict[str, Any]:
    return {
        "type": "map",
        "keyType": key_type,
        "valueType": value_type,
        "valueContainsNull": value_contains_null,
    }


def _struct_json(fields: list[dict[str, Any]]) -> dict[str, Any]:
    return {"type": "struct", "fields": fields}


def _delta_schema_fields(path: Path) -> dict[str, Any]:
    schema = json.loads(_effective(path, "metaData")["schemaString"])
    return {field["name"]: field["type"] for field in schema["fields"]}


def test_arrow_types_delta_log_schema_conversion(spark, tmp_path: Path) -> None:
    """Every supported Arrow type maps to the expected Delta log schema type, and every
    unsupported Arrow type (including negative-scale / overflow decimals) is rejected."""
    # 1. Supported Arrow types written with data (including Utf8View & BinaryView nested inside
    # a struct so top-level `normalize_unsupported_fields` passes them through untouched).
    supported_table = pa.table(
        {
            "bool_col": pa.array([True], type=pa.bool_()),
            "i8": pa.array([1], type=pa.int8()),
            "i16": pa.array([2], type=pa.int16()),
            "i32": pa.array([3], type=pa.int32()),
            "i64": pa.array([4], type=pa.int64()),
            "u8": pa.array([5], type=pa.uint8()),
            "u16": pa.array([6], type=pa.uint16()),
            "u32": pa.array([7], type=pa.uint32()),
            "u64": pa.array([8], type=pa.uint64()),
            "f32": pa.array([1.5], type=pa.float32()),
            "f64": pa.array([2.5], type=pa.float64()),
            "utf8": pa.array(["a"], type=pa.string()),
            "large_utf8": pa.array(["b"], type=pa.large_string()),
            "views": pa.StructArray.from_arrays(
                [pa.array(["v"], type=pa.string_view()), pa.array([b"x"], type=pa.binary_view())],
                names=["utf8_view", "binary_view"],
            ),
            "binary": pa.array([b"ab"], type=pa.binary()),
            "large_binary": pa.array([b"cd"], type=pa.large_binary()),
            "fixed_binary": pa.array([b"0123456789abcdef"], type=pa.binary(16)),
            "date32": pa.array([datetime.date(2025, 1, 2)], type=pa.date32()),
            "date64": pa.array([datetime.date(2025, 1, 3)], type=pa.date64()),
            "ts_ntz": pa.array([datetime.datetime(2025, 1, 2, 3, 4, 5)], type=pa.timestamp("us")),  # noqa: DTZ001
            "ts_utc": pa.array(
                [datetime.datetime(2025, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc)],
                type=pa.timestamp("us", tz="UTC"),
            ),
            "ts_offset": pa.array(
                [datetime.datetime(2025, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc)],
                type=pa.timestamp("us", tz="+05:30"),
            ),
            "dec128_10_2": pa.array([Decimal("12.34")], type=pa.decimal128(10, 2)),
            "dec128_38_0": pa.array([Decimal(123)], type=pa.decimal128(38, 0)),
            "dec128_38_10": pa.array([Decimal("1.23")], type=pa.decimal128(38, 10)),
            "dec32_9_2": pa.array([Decimal("12.34")], type=pa.decimal32(9, 2)),
            "dec32_1_0": pa.array([Decimal(1)], type=pa.decimal32(1, 0)),
            "dec64_18_4": pa.array([Decimal("12.34")], type=pa.decimal64(18, 4)),
            "dec256_10_2": pa.array([Decimal("12.34")], type=pa.decimal256(10, 2)),
            "dec256_38_10": pa.array([Decimal("1.23")], type=pa.decimal256(38, 10)),
            "dec256_1_1": pa.array([Decimal("0.1")], type=pa.decimal256(1, 1)),
            "dict_utf8": pa.DictionaryArray.from_arrays(
                pa.array([0], type=pa.int32()),
                pa.array(["k"], type=pa.string()),
            ),
            "list_i32": pa.array([[1, 2]], type=pa.list_(pa.int32())),
            "large_list_utf8": pa.array([["x"]], type=pa.large_list(pa.string())),
            "fixed_list_f64": pa.array([[1.0, 2.0, 3.0]], type=pa.list_(pa.float64(), 3)),
            "map_str_i32": pa.array([[("k", 1)]], type=pa.map_(pa.string(), pa.int32())),
            "map_nested": pa.array(
                [[("k", [{"x": datetime.date(2025, 1, 2)}])]],
                type=pa.map_(pa.string(), pa.list_(pa.struct([pa.field("x", pa.date32())]))),
            ),
            "list_map": pa.array(
                [[[("k", Decimal("1.2"))]]],
                type=pa.list_(pa.map_(pa.string(), pa.decimal128(5, 1))),
            ),
        }
    )
    src_supported = _write_arrow_file(tmp_path / "src_supported", supported_table)
    out_supported = tmp_path / "delta_supported"
    spark.read.format("arrow").load(str(src_supported)).write.format("delta").save(str(out_supported))

    actual_fields = _delta_schema_fields(out_supported)
    assert actual_fields == {
        "bool_col": "boolean",
        "i8": "byte",
        "i16": "short",
        "i32": "integer",
        "i64": "long",
        "u8": "byte",
        "u16": "short",
        "u32": "integer",
        "u64": "long",
        "f32": "float",
        "f64": "double",
        "utf8": "string",
        "large_utf8": "string",
        "views": _struct_json([_field_json("utf8_view", "string"), _field_json("binary_view", "binary")]),
        "binary": "binary",
        "large_binary": "binary",
        "fixed_binary": "binary",
        "date32": "date",
        "date64": "date",
        "ts_ntz": "timestamp_ntz",
        "ts_utc": "timestamp",
        "ts_offset": "timestamp",
        "dec128_10_2": "decimal(10,2)",
        "dec128_38_0": "decimal(38,0)",
        "dec128_38_10": "decimal(38,10)",
        "dec32_9_2": "decimal(9,2)",
        "dec32_1_0": "decimal(1,0)",
        "dec64_18_4": "decimal(18,4)",
        "dec256_10_2": "decimal(10,2)",
        "dec256_38_10": "decimal(38,10)",
        "dec256_1_1": "decimal(1,1)",
        "dict_utf8": "string",
        "list_i32": _array_json("integer"),
        "large_list_utf8": _array_json("string"),
        "fixed_list_f64": _array_json("double"),
        "map_str_i32": _map_json("string", "integer"),
        "map_nested": _map_json("string", _array_json(_struct_json([_field_json("x", "date")]))),
        "list_map": _array_json(_map_json("string", "decimal(5,1)")),
    }

    # 2. ListView, LargeListView, and Struct<ts: timestamp_ntz, v: variant> (raw ARROW:extension:name
    # metadata) written as a 0-row Arrow IPC table so schema conversion writes the Delta log schema
    # without needing Parquet physical encoding for list-view arrays.
    variant_field = pa.field(
        "v",
        pa.struct(
            [
                pa.field("metadata", pa.binary(), nullable=False),
                pa.field("value", pa.binary(), nullable=False),
            ]
        ),
        nullable=True,
        metadata={b"ARROW:extension:name": _VARIANT_EXT_NAME},
    )
    schema_only_arrow = pa.schema(
        [
            pa.field("list_view", pa.list_view(pa.int64())),
            pa.field("large_list_view", pa.large_list_view(pa.int64())),
            pa.field("struct_ts_variant", pa.struct([pa.field("ts", pa.timestamp("us")), variant_field])),
        ]
    )
    src_schema_only = _write_arrow_file(
        tmp_path / "src_schema_only", pa.Table.from_pylist([], schema=schema_only_arrow)
    )
    out_schema_only = tmp_path / "delta_schema_only"
    spark.read.format("arrow").load(str(src_schema_only)).write.format("delta").save(str(out_schema_only))
    assert _delta_schema_fields(out_schema_only) == {
        "list_view": _array_json("long"),
        "large_list_view": _array_json("long"),
        "struct_ts_variant": _struct_json([_field_json("ts", "timestamp_ntz"), _field_json("v", "variant")]),
    }

    # 3. Unsupported Arrow types (nested timestamps bypass top-level Arrow normalization).
    unsupported_tables: list[tuple[str, pa.Table]] = [
        (label, pa.Table.from_pylist([], schema=arrow_schema))
        for label, arrow_schema in [
            ("float16", pa.schema([pa.field("c", pa.float16())])),
            ("struct_float16", pa.schema([pa.field("c", pa.struct([pa.field("bad", pa.float16())]))])),
            ("nested_ts_s_ntz", pa.schema([pa.field("c", pa.struct([pa.field("ts", pa.timestamp("s"))]))])),
            ("nested_ts_ms_ntz", pa.schema([pa.field("c", pa.struct([pa.field("ts", pa.timestamp("ms"))]))])),
            ("ts_ns_ntz", pa.schema([pa.field("c", pa.timestamp("ns"))])),
            ("time32_s", pa.schema([pa.field("c", pa.time32("s"))])),
            ("time64_us", pa.schema([pa.field("c", pa.time64("us"))])),
            ("duration_us", pa.schema([pa.field("c", pa.duration("us"))])),
            ("interval_mdn", pa.schema([pa.field("c", pa.month_day_nano_interval())])),
            ("null_type", pa.schema([pa.field("c", pa.null())])),
            ("ree", pa.schema([pa.field("c", pa.run_end_encoded(pa.int32(), pa.utf8()))])),
            ("dec32_neg_scale", pa.schema([pa.field("c", pa.decimal32(5, -1))])),
            ("dec64_neg_scale", pa.schema([pa.field("c", pa.decimal64(5, -1))])),
            ("dec64_scale_gt_prec", pa.schema([pa.field("c", pa.decimal64(5, 6))])),
            ("dec128_neg_scale", pa.schema([pa.field("c", pa.decimal128(10, -2))])),
            ("dec256_neg_scale", pa.schema([pa.field("c", pa.decimal256(5, -1))])),
            ("dec256_prec_39", pa.schema([pa.field("c", pa.decimal256(39, 2))])),
            ("dec256_prec_76", pa.schema([pa.field("c", pa.decimal256(76, 10))])),
        ]
    ]
    unsupported_tables.append(
        ("sparse_union", pa.table({"c": pa.UnionArray.from_sparse(pa.array([], type=pa.int8()), [])}))
    )
    for label, arrow_tbl in unsupported_tables:
        src = _write_arrow_file(tmp_path / f"src_bad_{label}", arrow_tbl)
        out = tmp_path / f"delta_bad_{label}"
        with pytest.raises(Exception):  # noqa: B017, PT011
            spark.read.format("arrow").load(str(src)).write.format("delta").save(str(out))
        assert not (out / "_delta_log").exists(), label

    # YearMonth and DayTime intervals via SQL expressions are also rejected by Delta writes.
    for label, expr in [("interval_ym", "INTERVAL '1' YEAR"), ("interval_dt", "INTERVAL '1' DAY")]:
        out = tmp_path / f"delta_bad_{label}"
        with pytest.raises(Exception):  # noqa: B017, PT011
            spark.sql(f"SELECT {expr} AS iv").write.format("delta").save(str(out))
        assert not (out / "_delta_log").exists(), label


def test_non_spark_arrow_types_stats_schema_and_skipping_eligibility(spark, tmp_path: Path) -> None:
    """Checkpoint `stats_parsed` and JSON `stats` for non-Spark Arrow types (unsigned ints,
    LargeUtf8, nested Utf8View, FixedSizeBinary, timestamp_ntz, bool) emit min/max only for
    skipping-eligible types while tracking nullCount for all required columns."""
    arrow_table = pa.table(
        {
            "u8": pa.array([1, None], type=pa.uint8()),
            "u16": pa.array([10, 20], type=pa.uint16()),
            "u32": pa.array([100, 200], type=pa.uint32()),
            "i8": pa.array([-1, 2], type=pa.int8()),
            "f32": pa.array([1.25, 2.5], type=pa.float32()),
            "dec": pa.array([Decimal("1.50"), Decimal("2.50")], type=pa.decimal128(10, 2)),
            "large_utf8": pa.array(["alpha", "zeta"], type=pa.large_string()),
            "view_wrap": pa.StructArray.from_arrays(
                [pa.array(["aaa", None], type=pa.string_view())],
                names=["utf8_view"],
            ),
            "date32": pa.array([datetime.date(2025, 1, 1), datetime.date(2025, 1, 2)], type=pa.date32()),
            "ts_utc": pa.array(
                [
                    datetime.datetime(2025, 1, 1, tzinfo=datetime.timezone.utc),
                    datetime.datetime(2025, 1, 2, tzinfo=datetime.timezone.utc),
                ],
                type=pa.timestamp("us", tz="UTC"),
            ),
            "ts_ntz": pa.array(
                [
                    datetime.datetime(2025, 1, 1, 1, 0, 0),  # noqa: DTZ001
                    datetime.datetime(2025, 1, 2, 2, 0, 0),  # noqa: DTZ001
                ],
                type=pa.timestamp("us"),
            ),
            "fixed_bin": pa.array([b"abcd", None], type=pa.binary(4)),
            "bool_col": pa.array([True, None], type=pa.bool_()),
        }
    )
    src = _write_arrow_file(tmp_path / "src_arrow_stats", arrow_table)
    out = tmp_path / "delta_arrow_stats"

    # Bootstrap empty v0 table from the Arrow schema, enable zero default indexed cols + checkpointing,
    # inject clustering over eligible + non-eligible Arrow columns, then append the 2-row Arrow IPC batch.
    spark.read.format("arrow").load(str(src)).where("false").write.format("delta").option(
        "delta.dataSkippingNumIndexedCols", "0"
    ).option("delta.checkpointInterval", "2").option("delta.checkpoint.writeStatsAsStruct", "true").option(
        "delta.checkpoint.writeStatsAsJson", "false"
    ).save(str(out))

    _inject_clustering_commit(
        out,
        [["u8"], ["large_utf8"], ["view_wrap", "utf8_view"], ["ts_ntz"], ["fixed_bin"], ["bool_col"]],
    )
    spark.read.format("arrow").load(str(src)).coalesce(1).write.format("delta").mode("append").save(str(out))

    sp_fields, ckpt_adds = _read_checkpoint_adds_stats_parsed(out, 2, "classic")
    assert {"numRecords", "minValues", "maxValues", "nullCount"} <= sp_fields
    sp = ckpt_adds[0]["stats_parsed"]
    assert set(sp["minValues"]) == {"u8", "large_utf8", "view_wrap", "ts_ntz"}
    assert set(sp["maxValues"]) == {"u8", "large_utf8", "view_wrap", "ts_ntz"}
    assert set(sp["minValues"]["view_wrap"]) == {"utf8_view"}
    assert sp["minValues"]["u8"] == 1
    assert sp["minValues"]["large_utf8"] == "alpha"
    assert sp["maxValues"]["large_utf8"] == "zeta"
    assert sp["minValues"]["view_wrap"]["utf8_view"] == "aaa"
    assert "fixed_bin" not in sp["minValues"]
    assert "bool_col" not in sp["minValues"]
    assert sp["nullCount"] == {
        "u8": 1,
        "large_utf8": 0,
        "view_wrap": {"utf8_view": 1},
        "ts_ntz": 0,
        "fixed_bin": 1,
        "bool_col": 1,
    }


def test_arrow_decimal_variants_promotion_and_narrowing(spark, tmp_path: Path) -> None:
    """Delta type promotion and cast safety handle Arrow Decimal32, Decimal64, Decimal128,
    and Decimal256 inputs consistently: widening succeeds under `mergeSchema`, narrower inputs
    do not shrink the table's decimal type, and narrowing / incompatible scales are rejected."""
    table_path = tmp_path / "delta_decimal_promo"
    src_base = _write_arrow_file(
        tmp_path / "src_dec128_base",
        pa.table({"amount": pa.array([Decimal("12.34")], type=pa.decimal128(10, 2))}),
    )
    (
        spark.read.format("arrow")
        .load(str(src_base))
        .write.format("delta")
        .option("delta.enableTypeWidening", "true")
        .save(str(table_path))
    )
    assert _delta_schema_fields(table_path) == {"amount": "decimal(10,2)"}

    # 1. Appending Decimal32(9, 2) into Decimal128(10, 2) widens cleanly and does not shrink schema.
    src_d32 = _write_arrow_file(
        tmp_path / "src_dec32",
        pa.table({"amount": pa.array([Decimal("5.67")], type=pa.decimal32(9, 2))}),
    )
    spark.read.format("arrow").load(str(src_d32)).write.format("delta").mode("append").option(
        "mergeSchema", "true"
    ).save(str(table_path))
    assert _delta_schema_fields(table_path) == {"amount": "decimal(10,2)"}

    # 2. Appending wider Decimal64(15, 2) without `mergeSchema` fails precision-loss / schema checks,
    # and succeeds with `mergeSchema=true` widening the table to decimal(15,2).
    src_d64 = _write_arrow_file(
        tmp_path / "src_dec64",
        pa.table({"amount": pa.array([Decimal("1234567890.12")], type=pa.decimal64(15, 2))}),
    )
    with pytest.raises(Exception, match=r"(?i)precision|schema|mismatch|decimal"):
        spark.read.format("arrow").load(str(src_d64)).write.format("delta").mode("append").save(str(table_path))
    assert _delta_schema_fields(table_path) == {"amount": "decimal(10,2)"}

    spark.read.format("arrow").load(str(src_d64)).write.format("delta").mode("append").option(
        "mergeSchema", "true"
    ).save(str(table_path))
    assert _delta_schema_fields(table_path) == {"amount": "decimal(15,2)"}

    # 3. Appending wider Decimal256(20, 2) without `mergeSchema` fails, and succeeds with `mergeSchema=true`.
    # Use two distinct values so DataFusion scans Parquet rather than folding 1-row file stats.
    src_d256 = _write_arrow_file(
        tmp_path / "src_dec256",
        pa.table(
            {
                "amount": pa.array(
                    [Decimal("123456789012345.67"), Decimal("234567890123456.78")],
                    type=pa.decimal256(20, 2),
                )
            }
        ),
    )
    with pytest.raises(Exception, match=r"(?i)precision|schema|mismatch|decimal"):
        spark.read.format("arrow").load(str(src_d256)).write.format("delta").mode("append").save(str(table_path))
    assert _delta_schema_fields(table_path) == {"amount": "decimal(15,2)"}

    spark.read.format("arrow").load(str(src_d256)).write.format("delta").mode("append").option(
        "mergeSchema", "true"
    ).save(str(table_path))
    assert _delta_schema_fields(table_path) == {"amount": "decimal(20,2)"}

    rows = spark.read.format("delta").load(str(table_path)).orderBy("amount").collect()
    assert rows == [
        Row(amount=Decimal("5.67")),
        Row(amount=Decimal("12.34")),
        Row(amount=Decimal("1234567890.12")),
        Row(amount=Decimal("123456789012345.67")),
        Row(amount=Decimal("234567890123456.78")),
    ]

    # 4. Incompatible scale narrowing / mismatch: Decimal64(10, 4) into Decimal128(12, 2) is rejected
    # both without and with `mergeSchema=true`.
    mismatch_path = tmp_path / "delta_decimal_mismatch"
    name = f"dec_mismatch_{uuid.uuid4().hex[:8]}"
    spark.sql(
        f"CREATE TABLE {name} (amount DECIMAL(12, 2)) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(mismatch_path))}'"
    ).collect()
    try:
        src_bad_scale = _write_arrow_file(
            tmp_path / "src_dec64_bad_scale",
            pa.table({"amount": pa.array([Decimal("1.2345")], type=pa.decimal64(10, 4))}),
        )
        for merge_schema in ("false", "true"):
            with pytest.raises(Exception, match=r"(?i)precision|scale|mismatch|decimal"):
                spark.read.format("arrow").load(str(src_bad_scale)).write.format("delta").mode("append").option(
                    "mergeSchema", merge_schema
                ).save(str(mismatch_path))
        assert list(_commits(mismatch_path)) == [0]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()
