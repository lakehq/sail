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
import struct
import uuid
from decimal import Decimal
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pytest
from pyspark.sql import Row

from pysail.testing.spark.utils.common import write_arrow_file
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.delta.test_delta_clustering import (
    _inject_clustering_commit,
    _read_checkpoint_adds_stats_parsed,
)
from pysail.tests._dev.spark.delta.utils import _commits, _effective, _table_name

if TYPE_CHECKING:
    from pathlib import Path

_VARIANT_EXT_NAME = b"arrow.parquet.variant"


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
    src_supported = write_arrow_file(tmp_path / "src_supported", supported_table)
    out_supported = tmp_path / "delta_supported"
    spark.read.format("arrow").load(str(src_supported)).write.format("delta").save(str(out_supported))

    actual_fields = _delta_schema_fields(out_supported)
    assert actual_fields == {
        "bool_col": "boolean",
        "i8": "byte",
        "i16": "short",
        "i32": "integer",
        "i64": "long",
        "u8": "short",
        "u16": "integer",
        "u32": "long",
        "u64": "decimal(20,0)",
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
            pa.field("nested_ts_s_ntz", pa.struct([pa.field("ts", pa.timestamp("s"))])),
            pa.field("nested_ts_ms_ntz", pa.struct([pa.field("ts", pa.timestamp("ms"))])),
            pa.field("ts_ns_ntz", pa.timestamp("ns")),
        ]
    )
    src_schema_only = write_arrow_file(tmp_path / "src_schema_only", pa.Table.from_pylist([], schema=schema_only_arrow))
    out_schema_only = tmp_path / "delta_schema_only"
    spark.read.format("arrow").load(str(src_schema_only)).write.format("delta").save(str(out_schema_only))
    assert _delta_schema_fields(out_schema_only) == {
        "list_view": _array_json("long"),
        "large_list_view": _array_json("long"),
        "struct_ts_variant": _struct_json([_field_json("ts", "timestamp_ntz"), _field_json("v", "variant")]),
        "nested_ts_s_ntz": _struct_json([_field_json("ts", "timestamp_ntz")]),
        "nested_ts_ms_ntz": _struct_json([_field_json("ts", "timestamp_ntz")]),
        "ts_ns_ntz": "timestamp_ntz",
    }

    # 3. Unsupported Arrow types and empty-physical-leaf write schemas.
    unsupported_tables: list[tuple[str, pa.Table]] = [
        (label, pa.Table.from_pylist([], schema=arrow_schema))
        for label, arrow_schema in [
            ("float16", pa.schema([pa.field("c", pa.float16())])),
            ("struct_float16", pa.schema([pa.field("c", pa.struct([pa.field("bad", pa.float16())]))])),
            ("time32_s", pa.schema([pa.field("c", pa.time32("s"))])),
            ("time64_us", pa.schema([pa.field("c", pa.time64("us"))])),
            ("duration_us", pa.schema([pa.field("c", pa.duration("us"))])),
            ("interval_mdn", pa.schema([pa.field("c", pa.month_day_nano_interval())])),
            ("null_type", pa.schema([pa.field("c", pa.null())])),
            ("empty_struct", pa.schema([pa.field("id", pa.int32()), pa.field("s", pa.struct([]))])),
            (
                "void_only_struct",
                pa.schema([pa.field("id", pa.int32()), pa.field("s", pa.struct([pa.field("v", pa.null())]))]),
            ),
            ("array_of_void", pa.schema([pa.field("id", pa.int32()), pa.field("a", pa.list_(pa.null()))])),
            ("map_of_void", pa.schema([pa.field("id", pa.int32()), pa.field("m", pa.map_(pa.string(), pa.null()))])),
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
        src = write_arrow_file(tmp_path / f"src_bad_{label}", arrow_tbl)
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
    src = write_arrow_file(tmp_path / "src_arrow_stats", arrow_table)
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

    # Also verify the JSON commit `add["stats"]` excludes ineligible types (`bool_col`, `fixed_bin`)
    # from `minValues`/`maxValues` while retaining their `nullCount`.
    (add_v2,) = [a["add"] for a in _commits(out)[2] if "add" in a]
    json_stats = json.loads(add_v2["stats"])
    assert set(json_stats["minValues"]) == {"u8", "large_utf8", "view_wrap", "ts_ntz"}
    assert set(json_stats["maxValues"]) == {"u8", "large_utf8", "view_wrap", "ts_ntz"}
    assert "fixed_bin" not in json_stats["minValues"]
    assert "bool_col" not in json_stats["minValues"]
    assert json_stats["nullCount"]["fixed_bin"] == 1
    assert json_stats["nullCount"]["bool_col"] == 1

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
    src_base = write_arrow_file(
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
    src_d32 = write_arrow_file(
        tmp_path / "src_dec32",
        pa.table({"amount": pa.array([Decimal("5.67")], type=pa.decimal32(9, 2))}),
    )
    spark.read.format("arrow").load(str(src_d32)).write.format("delta").mode("append").option(
        "mergeSchema", "true"
    ).save(str(table_path))
    assert _delta_schema_fields(table_path) == {"amount": "decimal(10,2)"}

    # 2. Appending wider Decimal64(15, 2) without `mergeSchema` fails precision-loss / schema checks,
    # and succeeds with `mergeSchema=true` widening the table to decimal(15,2).
    src_d64 = write_arrow_file(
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
    src_d256 = write_arrow_file(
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
    name = _table_name("dec_mismatch")
    spark.sql(
        f"CREATE TABLE {name} (amount DECIMAL(12, 2)) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(mismatch_path))}'"
    ).collect()
    try:
        src_bad_scale = write_arrow_file(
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

    # 5. Unsafe decimal integer-digit narrowing (same or larger precision with larger scale so
    # integer digits shrink, e.g. Decimal(10, 0) -> Decimal(10, 2), Decimal(8, 0) -> Decimal(8, 2),
    # Decimal(9, 1) -> Decimal(10, 3), including inside a struct) must be rejected both without
    # and with `mergeSchema=true`.
    narrow_cases: list[tuple[str, str, pa.Table]] = [
        (
            "dec128_10_0_into_10_2",
            "amount DECIMAL(10, 2)",
            pa.table({"amount": pa.array([Decimal(1234567890)], type=pa.decimal128(10, 0))}),
        ),
        (
            "dec32_8_0_into_8_2",
            "amount DECIMAL(8, 2)",
            pa.table({"amount": pa.array([Decimal(12345678)], type=pa.decimal32(8, 0))}),
        ),
        (
            "dec64_9_1_into_10_3",
            "amount DECIMAL(10, 3)",
            pa.table({"amount": pa.array([Decimal("12345678.9")], type=pa.decimal64(9, 1))}),
        ),
        (
            "nested_struct_dec128_10_0_into_10_2",
            "s STRUCT<amount: DECIMAL(10, 2)>",
            pa.table(
                {
                    "s": pa.StructArray.from_arrays(
                        [pa.array([Decimal(1234567890)], type=pa.decimal128(10, 0))],
                        names=["amount"],
                    )
                }
            ),
        ),
    ]
    for label, ddl, src_tbl in narrow_cases:
        narrow_path = tmp_path / f"delta_dec_narrow_{label}"
        narrow_name = _table_name(f"dec_narrow_{label}")
        spark.sql(
            f"CREATE TABLE {narrow_name} ({ddl}) USING delta "
            f"LOCATION '{escape_sql_string_literal(str(narrow_path))}' "
            "TBLPROPERTIES ('delta.enableTypeWidening' = 'true')"
        ).collect()
        try:
            src_narrow = write_arrow_file(tmp_path / f"src_{label}", src_tbl)
            for merge_schema in ("false", "true"):
                with pytest.raises(Exception, match=r"(?i)precision|scale|mismatch|decimal|unsafe"):
                    spark.read.format("arrow").load(str(src_narrow)).write.format("delta").mode("append").option(
                        "mergeSchema", merge_schema
                    ).save(str(narrow_path))
            assert list(_commits(narrow_path)) == [0], label
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {narrow_name}").collect()


def test_arrow_list_variants_schema_merging_and_fixed_size_list(spark, tmp_path: Path) -> None:
    """Cross-variant Arrow list schema merging (`List`, `LargeList`, `ListView`, `LargeListView`,
    `FixedSizeList` of mismatched lengths) promotes cleanly to Delta's canonical `array` (`List`)
    under `mergeSchema=true`, while rejecting incompatible element types or unwidened writes."""
    table_path = tmp_path / "delta_list_variants"

    # Bootstrap with `FixedSizeList<Int32, 2>` (Delta stores canonical `array<integer>`).
    src_base = write_arrow_file(
        tmp_path / "src_fsl2_i32",
        pa.table({"items": pa.array([[1, 2]], type=pa.list_(pa.int32(), 2))}),
    )
    (
        spark.read.format("arrow")
        .load(str(src_base))
        .write.format("delta")
        .option("delta.enableTypeWidening", "true")
        .save(str(table_path))
    )
    assert _delta_schema_fields(table_path) == {"items": _array_json("integer")}

    # Incompatible element type (`FixedSizeList<String, 2>`) is rejected both with and without mergeSchema.
    src_bad_elem = write_arrow_file(
        tmp_path / "src_fsl2_str",
        pa.table({"items": pa.array([["a", "b"]], type=pa.list_(pa.string(), 2))}),
    )
    for merge_schema in ("false", "true"):
        with pytest.raises(Exception, match=r"(?i)schema|merge|cast|incompatible|mismatch|type"):
            spark.read.format("arrow").load(str(src_bad_elem)).write.format("delta").mode("append").option(
                "mergeSchema", merge_schema
            ).save(str(table_path))

    # Mismatched-length `FixedSizeList<Int64, 3>` fails without mergeSchema (element widening),
    # then succeeds with `mergeSchema=true` promoting to canonical `array<long>`.
    src_fsl3_i64 = write_arrow_file(
        tmp_path / "src_fsl3_i64",
        pa.table({"items": pa.array([[3, 4, 5]], type=pa.list_(pa.int64(), 3))}),
    )
    with pytest.raises(Exception, match=r"(?i)schema|cast|mismatch|merge|type"):
        spark.read.format("arrow").load(str(src_fsl3_i64)).write.format("delta").mode("append").save(str(table_path))

    spark.read.format("arrow").load(str(src_fsl3_i64)).write.format("delta").mode("append").option(
        "mergeSchema", "true"
    ).save(str(table_path))
    assert _delta_schema_fields(table_path) == {"items": _array_json("long")}

    # Cross-variant appends: `LargeList<Int64>` and `List<Int64>` (with rows), plus 0-row
    # `ListView<Int64>` and `LargeListView<Int64>` all merge cleanly into canonical `array<long>`.
    src_large_list = write_arrow_file(
        tmp_path / "src_large_list_i64",
        pa.table({"items": pa.array([[6, 7]], type=pa.large_list(pa.int64()))}),
    )
    src_list = write_arrow_file(
        tmp_path / "src_list_i64",
        pa.table({"items": pa.array([[8]], type=pa.list_(pa.int64()))}),
    )
    src_list_view = write_arrow_file(
        tmp_path / "src_list_view_i64",
        pa.Table.from_pylist([], schema=pa.schema([pa.field("items", pa.list_view(pa.int64()))])),
    )
    src_large_list_view = write_arrow_file(
        tmp_path / "src_large_list_view_i64",
        pa.Table.from_pylist([], schema=pa.schema([pa.field("items", pa.large_list_view(pa.int64()))])),
    )
    for src_dir in (src_large_list, src_list, src_list_view, src_large_list_view):
        spark.read.format("arrow").load(str(src_dir)).write.format("delta").mode("append").option(
            "mergeSchema", "true"
        ).save(str(table_path))

    assert _delta_schema_fields(table_path) == {"items": _array_json("long")}
    rows = sorted(row.items for row in spark.read.format("delta").load(str(table_path)).collect())
    assert rows == [[1, 2], [3, 4, 5], [6, 7], [8]]

    # Also verify `ListView` and `LargeListView` widening `array<integer>` -> `array<long>` directly.
    for label, view_type in [
        ("list_view", pa.list_view(pa.int64())),
        ("large_list_view", pa.large_list_view(pa.int64())),
    ]:
        view_path = tmp_path / f"delta_{label}_widen"
        src_init = write_arrow_file(
            tmp_path / f"src_{label}_init",
            pa.table({"items": pa.array([[10]], type=pa.list_(pa.int32()))}),
        )
        (
            spark.read.format("arrow")
            .load(str(src_init))
            .write.format("delta")
            .option("delta.enableTypeWidening", "true")
            .save(str(view_path))
        )
        src_view = write_arrow_file(
            tmp_path / f"src_{label}_widen",
            pa.Table.from_pylist([], schema=pa.schema([pa.field("items", view_type)])),
        )
        spark.read.format("arrow").load(str(src_view)).write.format("delta").mode("append").option(
            "mergeSchema", "true"
        ).save(str(view_path))
        assert _delta_schema_fields(view_path) == {"items": _array_json("long")}, label


def test_delta_add_stats_json_skipping_eligibility_and_decimals(spark, tmp_path: Path) -> None:
    """Commit JSON `add["stats"]` must never emit `minValues`/`maxValues` for skipping-ineligible
    types (`Boolean`, `Binary`, `FixedSizeBinary`, `Uuid`, `Array`, `Map`) while still tracking
    their `nullCount`, and must emit accurate `minValues`/`maxValues` for eligible types including
    all four Arrow Decimal widths (`Decimal32`, `Decimal64`, `Decimal128`, `Decimal256`)."""
    uuid_field = pa.field(
        "uuid_col",
        pa.binary(16),
        nullable=True,
        metadata={b"ARROW:extension:name": b"arrow.uuid"},
    )
    table = pa.table(
        [
            pa.array([-5, 10], type=pa.int32()),
            pa.array([1, 250], type=pa.uint8()),
            pa.array([-1.5, 3.25], type=pa.float64()),
            pa.array(["alpha", "zeta"], type=pa.string()),
            pa.array([datetime.date(2025, 1, 1), datetime.date(2025, 12, 31)], type=pa.date32()),
            pa.array(
                [
                    datetime.datetime(2025, 1, 1, 0, 0, 0, tzinfo=datetime.timezone.utc),
                    datetime.datetime(2025, 1, 2, 12, 30, 0, tzinfo=datetime.timezone.utc),
                ],
                type=pa.timestamp("us", tz="UTC"),
            ),
            pa.array(
                [
                    datetime.datetime(2025, 1, 1, 1, 0, 0),  # noqa: DTZ001
                    datetime.datetime(2025, 1, 2, 2, 0, 0),  # noqa: DTZ001
                ],
                type=pa.timestamp("us"),
            ),
            pa.array([Decimal("-12.34"), Decimal("56.78")], type=pa.decimal32(9, 2)),
            pa.array([Decimal("-100.0001"), Decimal("200.0002")], type=pa.decimal64(18, 4)),
            pa.array(
                [Decimal("-123456789012345.67"), Decimal("987654321098765.43")],
                type=pa.decimal128(20, 2),
            ),
            pa.array(
                [Decimal("-999999999999999999999.123456"), Decimal("999999999999999999999.654321")],
                type=pa.decimal256(38, 6),
            ),
            pa.array([True, None], type=pa.bool_()),
            pa.array([b"ab", None], type=pa.binary()),
            pa.array([b"abcd", None], type=pa.binary(4)),
            pa.array([uuid.UUID("12345678-1234-5678-1234-567812345678").bytes, None], type=pa.binary(16)),
            pa.array([[1, 2], None], type=pa.list_(pa.int32())),
            pa.array([[("k", 1)], None], type=pa.map_(pa.string(), pa.int32())),
        ],
        schema=pa.schema(
            [
                pa.field("i32", pa.int32()),
                pa.field("u8", pa.uint8()),
                pa.field("f64", pa.float64()),
                pa.field("utf8", pa.string()),
                pa.field("date32", pa.date32()),
                pa.field("ts_utc", pa.timestamp("us", tz="UTC")),
                pa.field("ts_ntz", pa.timestamp("us")),
                pa.field("dec32", pa.decimal32(9, 2)),
                pa.field("dec64", pa.decimal64(18, 4)),
                pa.field("dec128", pa.decimal128(20, 2)),
                pa.field("dec256", pa.decimal256(38, 6)),
                pa.field("bool_col", pa.bool_()),
                pa.field("bin_col", pa.binary()),
                pa.field("fixed_bin", pa.binary(4)),
                uuid_field,
                pa.field("arr_col", pa.list_(pa.int32())),
                pa.field("map_col", pa.map_(pa.string(), pa.int32())),
            ]
        ),
    )

    src = write_arrow_file(tmp_path / "src_add_stats_json", table)
    out = tmp_path / "delta_add_stats_json"
    spark.read.format("arrow").load(str(src)).coalesce(1).write.format("delta").save(str(out))

    (add_v0,) = [a["add"] for a in _commits(out)[0] if "add" in a]
    stats = json.loads(add_v0["stats"], parse_float=Decimal)
    assert stats["numRecords"] == 2

    ineligible = {"bool_col", "bin_col", "fixed_bin", "uuid_col", "arr_col", "map_col"}
    eligible = {"i32", "u8", "f64", "utf8", "date32", "ts_utc", "ts_ntz", "dec32", "dec64", "dec128", "dec256"}
    assert set(stats["minValues"]) == eligible
    assert set(stats["maxValues"]) == eligible
    assert not (ineligible & set(stats["minValues"]))
    assert not (ineligible & set(stats["maxValues"]))
    for col_name in ineligible:
        assert stats["nullCount"][col_name] == 1, col_name

    assert stats["minValues"]["dec32"] == Decimal("-12.34")
    assert stats["maxValues"]["dec32"] == Decimal("56.78")
    assert stats["minValues"]["dec64"] == Decimal("-100.0001")
    assert stats["maxValues"]["dec64"] == Decimal("200.0002")
    assert stats["minValues"]["dec128"] == Decimal("-123456789012345.67")
    assert stats["maxValues"]["dec128"] == Decimal("987654321098765.43")
    assert stats["minValues"]["dec256"] == Decimal("-999999999999999999999.123456")
    assert stats["maxValues"]["dec256"] == Decimal("999999999999999999999.654321")


def test_arrow_timestamp_variants_merge_schema(spark, tmp_path: Path) -> None:
    """mergeSchema accepts same-kind Arrow timestamp unit/timezone representations while rejecting
    cross-kind TIMESTAMP <-> TIMESTAMP_NTZ writes."""
    ltz_path = tmp_path / "delta_arrow_ts_ltz"
    ntz_path = tmp_path / "delta_arrow_ts_ntz"

    src_ltz_base = write_arrow_file(
        tmp_path / "src_ltz_base",
        pa.table(
            {
                "id": pa.array([1], type=pa.int32()),
                "ts": pa.array(
                    [datetime.datetime(2025, 1, 15, 12, 0, 0, tzinfo=datetime.timezone.utc)],
                    type=pa.timestamp("us", tz="UTC"),
                ),
            }
        ),
    )
    src_ntz_base = write_arrow_file(
        tmp_path / "src_ntz_base",
        pa.table(
            {
                "id": pa.array([1], type=pa.int32()),
                "ts": pa.array(
                    [datetime.datetime(2025, 1, 15, 12, 0, 0)],  # noqa: DTZ001
                    type=pa.timestamp("us"),
                ),
            }
        ),
    )
    spark.read.format("arrow").load(str(src_ltz_base)).write.format("delta").save(str(ltz_path))
    spark.read.format("arrow").load(str(src_ntz_base)).write.format("delta").save(str(ntz_path))

    # Same-kind timezone-aware variants: Timestamp(Second, Some("UTC")) and Timestamp(Microsecond, Some("America/New_York")).
    src_ltz_sec = write_arrow_file(
        tmp_path / "src_ltz_sec",
        pa.table(
            {
                "id": pa.array([2], type=pa.int32()),
                "ts": pa.array(
                    [datetime.datetime(2025, 1, 16, 12, 0, 0, tzinfo=datetime.timezone.utc)],
                    type=pa.timestamp("s", tz="UTC"),
                ),
            }
        ),
    )
    src_ltz_ny = write_arrow_file(
        tmp_path / "src_ltz_ny",
        pa.table(
            {
                "id": pa.array([3], type=pa.int32()),
                "ts": pa.array(
                    [datetime.datetime(2025, 1, 17, 12, 0, 0, tzinfo=datetime.timezone.utc)],
                    type=pa.timestamp("us", tz="America/New_York"),
                ),
            }
        ),
    )
    for src_dir in (src_ltz_sec, src_ltz_ny):
        spark.read.format("arrow").load(str(src_dir)).write.format("delta").mode("append").option(
            "mergeSchema", "true"
        ).save(str(ltz_path))
    assert _delta_schema_fields(ltz_path) == {"id": "integer", "ts": "timestamp"}
    assert [
        (row.id, row.ts_epoch)
        for row in spark.read.format("delta")
        .load(str(ltz_path))
        .selectExpr("id", "unix_timestamp(ts) AS ts_epoch")
        .orderBy("id")
        .collect()
    ] == [
        (1, int(datetime.datetime(2025, 1, 15, 12, 0, 0, tzinfo=datetime.timezone.utc).timestamp())),
        (2, int(datetime.datetime(2025, 1, 16, 12, 0, 0, tzinfo=datetime.timezone.utc).timestamp())),
        (3, int(datetime.datetime(2025, 1, 17, 12, 0, 0, tzinfo=datetime.timezone.utc).timestamp())),
    ]

    # Same-kind timezone-naive variant: Timestamp(Nanosecond, None) -> Timestamp(Microsecond, None).
    src_ntz_ns = write_arrow_file(
        tmp_path / "src_ntz_ns",
        pa.table(
            {
                "id": pa.array([2], type=pa.int32()),
                "ts": pa.array(
                    [datetime.datetime(2025, 1, 16, 13, 30, 0)],  # noqa: DTZ001
                    type=pa.timestamp("ns"),
                ),
            }
        ),
    )
    spark.read.format("arrow").load(str(src_ntz_ns)).write.format("delta").mode("append").option(
        "mergeSchema", "true"
    ).save(str(ntz_path))
    assert _delta_schema_fields(ntz_path) == {"id": "integer", "ts": "timestamp_ntz"}
    assert [(row.id, row.ts) for row in spark.read.format("delta").load(str(ntz_path)).orderBy("id").collect()] == [
        (1, datetime.datetime(2025, 1, 15, 12, 0, 0)),  # noqa: DTZ001
        (2, datetime.datetime(2025, 1, 16, 13, 30, 0)),  # noqa: DTZ001
    ]

    # Cross-kind Arrow timestamp writes with mergeSchema=true must be rejected in both directions.
    ltz_commits_before = list(_commits(ltz_path))
    ntz_commits_before = list(_commits(ntz_path))
    with pytest.raises(Exception, match=r"(?i)(incompatible|schema evolution|cannot merge)"):
        spark.read.format("arrow").load(str(src_ntz_base)).write.format("delta").mode("append").option(
            "mergeSchema", "true"
        ).save(str(ltz_path))
    with pytest.raises(Exception, match=r"(?i)(incompatible|schema evolution|cannot merge)"):
        spark.read.format("arrow").load(str(src_ltz_base)).write.format("delta").mode("append").option(
            "mergeSchema", "true"
        ).save(str(ntz_path))
    assert list(_commits(ltz_path)) == ltz_commits_before
    assert list(_commits(ntz_path)) == ntz_commits_before


def test_void_ddl_evolution_unsigned_safety_and_field_metadata_preservation(spark, tmp_path: Path) -> None:
    """Covers VOID DDL creation & mergeSchema evolution, lossy unsigned-to-same-width-signed
    rejection, and closed-set string vs typed column metadata preservation."""
    # 1. Pure DDL CREATE TABLE with VOID column succeeds, while ARRAY<VOID> and data writes to
    # all-VOID schemas fail with exact Delta error classes.
    void_only_ddl_path = tmp_path / "delta_void_only_ddl"
    void_only_tbl = _table_name("void_only_ddl")
    spark.sql(
        f"CREATE TABLE {void_only_tbl} (v VOID) USING DELTA "
        f"LOCATION '{escape_sql_string_literal(str(void_only_ddl_path))}'"
    ).collect()
    try:
        assert _delta_schema_fields(void_only_ddl_path) == {"v": "void"}
        with pytest.raises(Exception, match="DELTA_CANNOT_WRITE_EMPTY_SCHEMA"):
            spark.sql(f"INSERT INTO {void_only_tbl} VALUES (NULL)").collect()  # noqa: S608
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {void_only_tbl}").collect()

    bad_void_arr_tbl = _table_name("bad_void_arr")
    with pytest.raises(Exception, match="DELTA_COMPLEX_TYPE_COLUMN_CONTAINS_NULL_TYPE"):
        spark.sql(
            f"CREATE TABLE {bad_void_arr_tbl} (a ARRAY<VOID>) USING DELTA "
            f"LOCATION '{escape_sql_string_literal(str(tmp_path / 'bad_void_arr'))}'"
        ).collect()

    # VOID alongside a physical leaf column writes cleanly and evolves to concrete types via mergeSchema
    # without requiring delta.enableTypeWidening.
    void_evolve_path = tmp_path / "delta_void_evolve"
    void_evolve_tbl = _table_name("void_evolve")
    spark.sql(
        f"CREATE TABLE {void_evolve_tbl} (id INT, v VOID) USING DELTA "
        f"LOCATION '{escape_sql_string_literal(str(void_evolve_path))}'"
    ).collect()
    try:
        spark.sql(f"INSERT INTO {void_evolve_tbl} VALUES (1, NULL)").collect()  # noqa: S608
        spark.sql("SELECT 2 AS id, 'promoted' AS v").write.format("delta").mode("append").option(
            "mergeSchema", "true"
        ).save(str(void_evolve_path))
        assert _delta_schema_fields(void_evolve_path) == {"id": "integer", "v": "string"}
        assert [(r.id, r.v) for r in spark.table(void_evolve_tbl).orderBy("id").collect()] == [
            (1, None),
            (2, "promoted"),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {void_evolve_tbl}").collect()

    # 2. Appending UInt32 into an Int32 table column must NOT silently allow a lossy same-width cast.
    int32_path = tmp_path / "delta_int32_vs_uint32"
    int32_tbl = _table_name("int32_vs_uint32")
    spark.sql(
        f"CREATE TABLE {int32_tbl} (val INT) USING DELTA LOCATION '{escape_sql_string_literal(str(int32_path))}'"
    ).collect()
    try:
        src_u32 = write_arrow_file(
            tmp_path / "src_u32_overflow",
            pa.table({"val": pa.array([3_000_000_000], type=pa.uint32())}),
        )
        with pytest.raises(Exception, match=r"(?i)(schema|cast|mismatch|overflow|incompatible)"):
            spark.read.format("arrow").load(str(src_u32)).write.format("delta").mode("append").save(str(int32_path))
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {int32_tbl}").collect()

    # 3. Closed-set field metadata: string values that look like numbers/booleans/JSON in `comment`
    # or custom string keys stay JSON strings in `schemaString`, while `SPARK::metadata::json` unpacks
    # preserving exact JSON value types.
    meta_arrow_schema = pa.schema(
        [
            pa.field(
                "Éclair",
                pa.int32(),
                nullable=True,
                metadata={
                    b"comment": b"123",
                    b"custom_bool_looking": b"true",
                    b"SPARK::metadata::json": json.dumps(
                        {"spark_num": 42, "spark_flag": True, "spark_str": "false"}
                    ).encode("utf-8"),
                },
            )
        ]
    )
    src_meta = write_arrow_file(
        tmp_path / "src_field_metadata",
        pa.table([pa.array([7], type=pa.int32())], schema=meta_arrow_schema),
    )
    out_meta = tmp_path / "delta_field_metadata"
    spark.read.format("arrow").load(str(src_meta)).write.format("delta").save(str(out_meta))

    raw_schema = json.loads(_effective(out_meta, "metaData")["schemaString"])
    field_meta = raw_schema["fields"][0]["metadata"]
    assert field_meta["comment"] == "123"
    assert isinstance(field_meta["comment"], str)
    assert field_meta["custom_bool_looking"] == "true"
    assert isinstance(field_meta["custom_bool_looking"], str)
    assert field_meta["spark_num"] == 42
    assert field_meta["spark_flag"] is True
    assert field_meta["spark_str"] == "false"
    assert "SPARK::metadata::json" not in field_meta

    # Case-insensitive non-ASCII write into `Éclair` via `éclair`.
    src_ci = write_arrow_file(
        tmp_path / "src_eclair_lower",
        pa.table({"éclair": pa.array([9], type=pa.int32())}),
    )
    spark.read.format("arrow").load(str(src_ci)).write.format("delta").mode("append").save(str(out_meta))
    assert [r[0] for r in spark.read.format("delta").load(str(out_meta)).orderBy("`Éclair`").collect()] == [7, 9]

    # 4. Max unsigned values (`UInt8..UInt64`) round-trip across `.save()` and `.mode("append")`,
    # while lossy same-width signed targets (`BYTE`, `SHORT`, `INT`, `BIGINT`) reject unsigned appends.
    max_u64 = (1 << 64) - 1
    unsigned_tbl = pa.table(
        {
            "id": pa.array([1], type=pa.int32()),
            "u8": pa.array([255], type=pa.uint8()),
            "u16": pa.array([65535], type=pa.uint16()),
            "u32": pa.array([4_294_967_295], type=pa.uint32()),
            "u64": pa.array([max_u64], type=pa.uint64()),
        }
    )
    src_u_max = write_arrow_file(tmp_path / "src_unsigned_max", unsigned_tbl)
    out_u_max = tmp_path / "delta_unsigned_max"
    spark.read.format("arrow").load(str(src_u_max)).write.format("delta").save(str(out_u_max))
    spark.read.format("arrow").load(str(src_u_max)).write.format("delta").mode("append").save(str(out_u_max))
    u_rows = spark.read.format("delta").load(str(out_u_max)).collect()
    assert [(r.u8, r.u16, r.u32, r.u64) for r in u_rows] == [
        (255, 65535, 4_294_967_295, Decimal(max_u64)),
        (255, 65535, 4_294_967_295, Decimal(max_u64)),
    ]

    for label, sql_type, pa_arr in (
        ("u8_to_byte", "BYTE", pa.array([200], type=pa.uint8())),
        ("u16_to_short", "SHORT", pa.array([50000], type=pa.uint16())),
        ("u64_to_bigint", "BIGINT", pa.array([max_u64], type=pa.uint64())),
    ):
        signed_path = tmp_path / f"delta_{label}"
        signed_tbl = _table_name(label)
        spark.sql(
            f"CREATE TABLE {signed_tbl} (val {sql_type}) USING DELTA "
            f"LOCATION '{escape_sql_string_literal(str(signed_path))}'"
        ).collect()
        try:
            src_lossy = write_arrow_file(tmp_path / f"src_{label}", pa.table({"val": pa_arr}))
            with pytest.raises(Exception, match=r"(?i)(schema|cast|mismatch|overflow|incompatible)"):
                spark.read.format("arrow").load(str(src_lossy)).write.format("delta").mode("append").save(
                    str(signed_path)
                )
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {signed_tbl}").collect()

    # 5. Nested `STRUCT<a: INT, v: VOID>` DDL table supports `INSERT`, `SELECT`, and `mergeSchema` evolution.
    nested_void_path = tmp_path / "delta_nested_void_evolve"
    nested_void_tbl = _table_name("nested_void_evolve")
    spark.sql(
        f"CREATE TABLE {nested_void_tbl} (id INT, s STRUCT<a: INT, v: VOID>) USING DELTA "
        f"LOCATION '{escape_sql_string_literal(str(nested_void_path))}'"
    ).collect()
    try:
        spark.sql(f"INSERT INTO {nested_void_tbl} VALUES (1, named_struct('a', 10, 'v', NULL))").collect()  # noqa: S608
        initial_nested = spark.sql(f"SELECT id, s.a, s.v FROM {nested_void_tbl}").collect()  # noqa: S608
        assert initial_nested == [Row(id=1, a=10, v=None)]
        (
            spark.sql("SELECT 2 AS id, named_struct('a', 20, 'v', 'nested_ok') AS s")
            .write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .save(str(nested_void_path))
        )
        assert spark.sql(f"SELECT id, s.a, s.v FROM {nested_void_tbl} ORDER BY id").collect() == [  # noqa: S608
            Row(id=1, a=10, v=None),
            Row(id=2, a=20, v="nested_ok"),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {nested_void_tbl}").collect()

    # 6. IEEE `-NaN` bit patterns (`0xFFF8000000000001` and `0xFFC00001`) canonicalize cleanly
    # for Delta statistics, metadata aggregates, and `= NaN` predicates.
    neg_nan_f64 = struct.unpack("<d", struct.pack("<Q", 0xFFF8000000000001))[0]
    neg_nan_f32 = struct.unpack("<f", struct.pack("<I", 0xFFC00001))[0]
    src_neg_nan = write_arrow_file(
        tmp_path / "src_neg_nan_bits",
        pa.table(
            {
                "id": pa.array([1], type=pa.int32()),
                "d": pa.array([neg_nan_f64], type=pa.float64()),
                "f": pa.array([neg_nan_f32], type=pa.float32()),
            }
        ),
    )
    out_neg_nan = tmp_path / "delta_neg_nan_bits"
    spark.read.format("arrow").load(str(src_neg_nan)).write.format("delta").save(str(out_neg_nan))
    nan_agg = (
        spark.read.format("delta")
        .load(str(out_neg_nan))
        .selectExpr(
            "isnan(MIN(d)) AS min_d",
            "isnan(MAX(d)) AS max_d",
            "isnan(MIN(f)) AS min_f",
            "isnan(MAX(f)) AS max_f",
        )
        .first()
    )
    assert (nan_agg.min_d, nan_agg.max_d, nan_agg.min_f, nan_agg.max_f) == (True, True, True, True)
    assert (
        spark.read.format("delta")
        .load(str(out_neg_nan))
        .where("d = CAST('NaN' AS DOUBLE) AND f = CAST('NaN' AS FLOAT)")
        .count()
        == 1
    )

    # 7. Duplicate case-colliding sibling fields inside `ARRAY<STRUCT>` and `MAP<..., STRUCT>`
    # via Arrow IPC fail with `DELTA_DUPLICATE_COLUMNS_FOUND` without creating `_delta_log`.
    dup_struct = pa.struct([pa.field("x", pa.int32()), pa.field("X", pa.int32())])
    for label, bad_schema in (
        ("dup_arr_struct", pa.schema([pa.field("a", pa.list_(dup_struct))])),
        ("dup_map_struct", pa.schema([pa.field("m", pa.map_(pa.string(), dup_struct))])),
    ):
        src_dup = write_arrow_file(tmp_path / f"src_{label}", pa.Table.from_pylist([], schema=bad_schema))
        out_dup = tmp_path / f"delta_{label}"
        with pytest.raises(Exception, match="DELTA_DUPLICATE_COLUMNS_FOUND"):
            spark.read.format("arrow").load(str(src_dup)).write.format("delta").save(str(out_dup))
        assert not (out_dup / "_delta_log").exists(), label
