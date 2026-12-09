# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""Arrow data type coverage and Unity Catalog / Delta REST wire-type tests against real UC containers."""

from __future__ import annotations

import datetime
import json
from decimal import Decimal
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

import pyarrow as pa
import pyspark.sql.types as T  # noqa: N812
import pytest
from pyarrow import ipc

from pysail.testing._dev.containers.unity_defaults import DEFAULT_CATALOG
from pysail.testing._dev.isolated_server import isolated_spark_connect_server
from pysail.tests._dev.spark.catalog.unity._fault_proxy import (
    FaultRule,
    RecordedRequest,
)

if TYPE_CHECKING:
    from collections.abc import Generator
    from pathlib import Path

    from pyspark.sql import SparkSession

    from pysail.tests._dev.spark.catalog.unity._fault_proxy import UnityFaultProxy

_U8_BOUNDARIES = [0, 127, 128, 255]
_U16_BOUNDARIES = [0, 32767, 32768, 65535]
_U32_BOUNDARIES = [0, 2147483647, 2147483648, 4294967295]
_U8_ARRAYS = [[0, 127], [128, 255], [255], [0, 255]]
_U16_ARRAYS = [[0, 32767], [32768, 65535], [65535], [0, 65535]]
_U32_ARRAYS = [[0, 2147483647], [2147483648, 4294967295], [4294967295], [0, 4294967295]]


def _write_arrow_file(directory: Path, table: pa.Table, filename: str = "part0.arrow") -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / filename
    with pa.OSFile(str(target), "wb") as sink, ipc.new_file(sink, table.schema) as writer:
        writer.write_table(table)
    return directory


def _as_utc(dt: datetime.datetime) -> datetime.datetime:
    if dt.tzinfo is None:
        return datetime.datetime.fromtimestamp(dt.timestamp(), tz=datetime.timezone.utc)
    return dt.astimezone(datetime.timezone.utc)


def _table_create_posts(unity_fault_proxy: UnityFaultProxy) -> list[dict]:
    return [
        json.loads(r.body.decode("utf-8"))
        for r in unity_fault_proxy.records("main")
        if r.method == "POST" and urlsplit(r.rel_path).path == "/tables"
    ]


@pytest.fixture(scope="module")
def remote(unity_fault_proxy: UnityFaultProxy) -> Generator[str, None, None]:
    catalog_config = (
        f'[{{name="sail", type="unity", uri="{unity_fault_proxy.url_for("main")}", '
        f'default_catalog="{DEFAULT_CATALOG}"}}]'
    )
    with isolated_spark_connect_server(
        mode="local",
        envs={
            "SAIL_CATALOG__LIST": catalog_config,
            "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
            "UNITY_ALLOW_HTTP_URL": "true",
        },
    ) as server:
        yield server.remote


def test_external_parquet_arrow_types_and_lossless_unsigned_round_trip(
    spark: SparkSession,
    unity_fault_proxy: UnityFaultProxy,
    unity_storage_root: Path,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
    tmp_path: Path,
) -> None:
    """All supported Arrow types (including high-bit UInt8/UInt16/UInt32 top-level and nested
    in STRUCT/ARRAY/MAP, Decimal32/64/128/256, large/view/fixed binary & string, LargeList,
    raw ARROW:extension:name variant, SPARK::metadata::json, and SQL INTERVALs) register with
    lossless widened Unity Catalog types and round-trip cleanly via SELECT * on both uc-0.7.0
    and uc-0.4.0; malformed metadata and out-of-range read decimals are rejected cleanly."""
    unity_fault_proxy.reset()
    try:
        spark_meta = json.dumps(
            {
                "comment": "top-col-note",
                "custom_k": "custom_v",
                "num_meta": 42,
                "flag_meta": True,
                "nested_meta": {"a": 1},
            }
        ).encode("utf-8")
        nested_meta = json.dumps({"comment": "nested-note"}).encode("utf-8")
        variant_struct = pa.struct(
            [
                pa.field("metadata", pa.binary(), nullable=False),
                pa.field("value", pa.binary(), nullable=False),
            ]
        )
        variant_field = pa.field(
            "raw_variant",
            variant_struct,
            nullable=True,
            metadata={b"ARROW:extension:name": b"arrow.parquet.variant"},
        )
        supports_pyspark_variant = hasattr(T, "VariantType") and hasattr(T, "VariantVal")
        expected_variants = [
            (b"\x01\x01\x00\x01k", b"\x02\x01\x00\x00\x02\x0c\x00", '{"k":0}'),
            (b"\x01\x01\x00\x01k", b"\x02\x01\x00\x00\x02\x0c\x01", '{"k":1}'),
            (b"\x01\x00\x00", b"\x00", "null"),
            (b"\x01\x01\x00\x01k", b"\x02\x01\x00\x00\x03\x10\xff\x00", '{"k":255}'),
        ]
        nested_struct = pa.struct(
            [
                pa.field("utf8_view", pa.string_view()),
                pa.field("binary_view", pa.binary_view()),
                pa.field("inner_annotated", pa.int32(), metadata={b"SPARK::metadata::json": nested_meta}),
                pa.field("u8", pa.uint8()),
                pa.field("u16", pa.uint16()),
                pa.field("u32", pa.uint32()),
            ]
        )
        arrow_schema = pa.schema(
            [
                pa.field("b", pa.bool_(), metadata={b"SPARK::metadata::json": spark_meta}),
                pa.field("i8", pa.int8()),
                pa.field("i16", pa.int16()),
                pa.field("i32", pa.int32()),
                pa.field("i64", pa.int64()),
                pa.field("u8", pa.uint8()),
                pa.field("u16", pa.uint16()),
                pa.field("u32", pa.uint32()),
                pa.field("f32", pa.float32()),
                pa.field("f64", pa.float64()),
                pa.field("s", pa.string()),
                pa.field("ls", pa.large_string()),
                pa.field("bin", pa.binary()),
                pa.field("lbin", pa.large_binary()),
                pa.field("fbin", pa.binary(8)),
                pa.field("d32", pa.date32()),
                pa.field("ts_us", pa.timestamp("us")),
                pa.field("ts_utc", pa.timestamp("us", tz="UTC")),
                pa.field("dec32", pa.decimal32(9, 2)),
                pa.field("dec64", pa.decimal64(18, 4)),
                pa.field("dec128", pa.decimal128(18, 4)),
                pa.field("dec256", pa.decimal256(20, 4)),
                pa.field("arr", pa.list_(pa.int32())),
                pa.field("larr", pa.large_list(pa.string())),
                pa.field("u_arr8", pa.list_(pa.uint8())),
                pa.field("u_arr16", pa.list_(pa.uint16())),
                pa.field("u_arr32", pa.list_(pa.uint32())),
                pa.field("mp", pa.map_(pa.string(), pa.int64())),
                pa.field("u_map", pa.map_(pa.uint8(), pa.uint32())),
                pa.field("u_map16", pa.map_(pa.uint16(), pa.uint16())),
                pa.field("nested", nested_struct),
                variant_field,
            ]
        )
        i8_vals = [-128, -1, 0, 127]
        i16_vals = [-32768, -1, 0, 32767]
        i32_vals = [-2147483648, -1, 0, 2147483647]
        i64_vals = [-9223372036854775808, -1, 0, 9223372036854775807]
        f32_vals = [1.25, -2.5, 0.0, 3.75]
        f64_vals = [2.5, -4.125, 0.0, 8.75]
        s_vals = ["a", "bb", "ccc", "dddd"]
        ls_vals = ["large0", "large1", "large2", "large3"]
        bin_vals = [b"ab", b"cd", b"ef", b"gh"]
        lbin_vals = [b"l0", b"l1", b"l2", b"l3"]
        fbin_vals = [b"00000000", b"11111111", b"22222222", b"33333333"]
        d32_vals = [
            datetime.date(2025, 2, 1),
            datetime.date(2025, 2, 2),
            datetime.date(2025, 2, 3),
            datetime.date(2025, 2, 4),
        ]
        ts_us_vals = [
            datetime.datetime(2025, 2, 1, 1, 2, 3),  # noqa: DTZ001
            datetime.datetime(2025, 2, 2, 4, 5, 6),  # noqa: DTZ001
            datetime.datetime(2025, 2, 3, 7, 8, 9),  # noqa: DTZ001
            datetime.datetime(2025, 2, 4, 10, 11, 12),  # noqa: DTZ001
        ]
        ts_utc_vals = [
            datetime.datetime(2025, 2, 1, 1, 2, 3, tzinfo=datetime.timezone.utc),
            datetime.datetime(2025, 2, 2, 4, 5, 6, tzinfo=datetime.timezone.utc),
            datetime.datetime(2025, 2, 3, 7, 8, 9, tzinfo=datetime.timezone.utc),
            datetime.datetime(2025, 2, 4, 10, 11, 12, tzinfo=datetime.timezone.utc),
        ]
        dec32_vals = [Decimal("1.23"), Decimal("-45.67"), Decimal("0.00"), Decimal("9999999.99")]
        dec64_vals = [
            Decimal("12.3456"),
            Decimal("-78.9012"),
            Decimal("0.0000"),
            Decimal("99999999999999.9999"),
        ]
        dec128_vals = [
            Decimal("123.4567"),
            Decimal("-0.0001"),
            Decimal("0.0000"),
            Decimal("12345678901234.5678"),
        ]
        dec256_vals = [
            Decimal("9876.5432"),
            Decimal("-1234.5678"),
            Decimal("0.0000"),
            Decimal("1234567890123456.7890"),
        ]
        arr_vals = [[1, 2], [3], [], [4, 5, 6]]
        larr_vals = [["x"], ["y", "z"], [], ["w"]]
        mp_vals = [[("k0", 10)], [("k1", 20), ("k2", 30)], [], [("k3", 40)]]
        u_map_vals = [
            [(0, 0), (127, 2147483647)],
            [(128, 2147483648)],
            [(255, 4294967295)],
            [(0, 4294967295), (255, 0)],
        ]
        u_map16_vals = [
            [(0, 0), (32767, 32767)],
            [(32768, 32768)],
            [(65535, 65535)],
            [(0, 65535)],
        ]
        b_vals = [True, False, True, False]

        arrow_tbl = pa.table(
            {
                "b": pa.array(b_vals, type=pa.bool_()),
                "i8": pa.array(i8_vals, type=pa.int8()),
                "i16": pa.array(i16_vals, type=pa.int16()),
                "i32": pa.array(i32_vals, type=pa.int32()),
                "i64": pa.array(i64_vals, type=pa.int64()),
                "u8": pa.array(_U8_BOUNDARIES, type=pa.uint8()),
                "u16": pa.array(_U16_BOUNDARIES, type=pa.uint16()),
                "u32": pa.array(_U32_BOUNDARIES, type=pa.uint32()),
                "f32": pa.array(f32_vals, type=pa.float32()),
                "f64": pa.array(f64_vals, type=pa.float64()),
                "s": pa.array(s_vals, type=pa.string()),
                "ls": pa.array(ls_vals, type=pa.large_string()),
                "bin": pa.array(bin_vals, type=pa.binary()),
                "lbin": pa.array(lbin_vals, type=pa.large_binary()),
                "fbin": pa.array(fbin_vals, type=pa.binary(8)),
                "d32": pa.array(d32_vals, type=pa.date32()),
                "ts_us": pa.array(ts_us_vals, type=pa.timestamp("us")),
                "ts_utc": pa.array(ts_utc_vals, type=pa.timestamp("us", tz="UTC")),
                "dec32": pa.array(dec32_vals, type=pa.decimal32(9, 2)),
                "dec64": pa.array(dec64_vals, type=pa.decimal64(18, 4)),
                "dec128": pa.array(dec128_vals, type=pa.decimal128(18, 4)),
                "dec256": pa.array(dec256_vals, type=pa.decimal256(20, 4)),
                "arr": pa.array(arr_vals, type=pa.list_(pa.int32())),
                "larr": pa.array(larr_vals, type=pa.large_list(pa.string())),
                "u_arr8": pa.array(_U8_ARRAYS, type=pa.list_(pa.uint8())),
                "u_arr16": pa.array(_U16_ARRAYS, type=pa.list_(pa.uint16())),
                "u_arr32": pa.array(_U32_ARRAYS, type=pa.list_(pa.uint32())),
                "mp": pa.array(mp_vals, type=pa.map_(pa.string(), pa.int64())),
                "u_map": pa.array(u_map_vals, type=pa.map_(pa.uint8(), pa.uint32())),
                "u_map16": pa.array(u_map16_vals, type=pa.map_(pa.uint16(), pa.uint16())),
                "nested": pa.array(
                    [
                        {
                            "utf8_view": f"v{i}",
                            "binary_view": f"z{i}".encode(),
                            "inner_annotated": 10 + i,
                            "u8": _U8_BOUNDARIES[i],
                            "u16": _U16_BOUNDARIES[i],
                            "u32": _U32_BOUNDARIES[i],
                        }
                        for i in range(4)
                    ],
                    type=nested_struct,
                ),
                "raw_variant": pa.array(
                    [{"metadata": meta, "value": val} for meta, val, _ in expected_variants],
                    type=variant_struct,
                ),
            },
            schema=arrow_schema,
        )
        src_dir = _write_arrow_file(tmp_path / "arrow_src", arrow_tbl)
        out_loc = (unity_storage_root / database / "ext_arrow_pq").as_uri()
        spark.read.format("arrow").load(str(src_dir)).write.format("parquet").option("path", out_loc).saveAsTable(
            f"{database}.ext_arrow_pq"
        )

        create_posts = _table_create_posts(unity_fault_proxy)
        assert create_posts
        cols_by_name = {c["name"]: c for c in create_posts[-1]["columns"]}
        assert cols_by_name["i8"]["type_name"] == "BYTE"
        assert cols_by_name["i16"]["type_name"] == "SHORT"
        assert cols_by_name["i32"]["type_name"] == "INT"
        assert cols_by_name["i64"]["type_name"] == "LONG"
        assert cols_by_name["u8"]["type_name"] == "SHORT"
        assert cols_by_name["u16"]["type_name"] == "INT"
        assert cols_by_name["u32"]["type_name"] == "LONG"
        assert json.loads(cols_by_name["u8"]["type_json"])["type"] == "short"
        assert json.loads(cols_by_name["u16"]["type_json"])["type"] == "integer"
        assert json.loads(cols_by_name["u32"]["type_json"])["type"] == "long"

        assert cols_by_name["u_arr8"]["type_name"] == "ARRAY"
        assert cols_by_name["u_arr8"]["type_text"] == "array<short>"
        assert cols_by_name["u_arr16"]["type_name"] == "ARRAY"
        assert cols_by_name["u_arr16"]["type_text"] == "array<int>"
        assert cols_by_name["u_arr32"]["type_name"] == "ARRAY"
        assert cols_by_name["u_arr32"]["type_text"] == "array<long>"

        assert cols_by_name["u_map"]["type_name"] == "MAP"
        assert cols_by_name["u_map"]["type_text"] == "map<short,long>"
        u_map_json = json.loads(cols_by_name["u_map"]["type_json"])["type"]
        assert u_map_json["keyType"] == "short"
        assert u_map_json["valueType"] == "long"
        assert cols_by_name["u_map16"]["type_name"] == "MAP"
        assert cols_by_name["u_map16"]["type_text"] == "map<int,int>"

        for col_name, prec, scale in [
            ("dec32", 9, 2),
            ("dec64", 18, 4),
            ("dec128", 18, 4),
            ("dec256", 20, 4),
        ]:
            assert cols_by_name[col_name]["type_name"] == "DECIMAL"
            assert cols_by_name[col_name]["type_precision"] == prec
            assert cols_by_name[col_name]["type_scale"] == scale

        # Servers with Delta REST API (uc-0.7.0) encode Arrow variant as VARIANT; legacy (uc-0.4.0) uses STRUCT.
        expected_variant_type = "VARIANT" if unity_uses_delta_api else "STRUCT"
        assert cols_by_name["raw_variant"]["type_name"] == expected_variant_type
        b_json = json.loads(cols_by_name["b"]["type_json"])
        assert b_json["metadata"].get("custom_k") == "custom_v"
        assert b_json["metadata"].get("comment") == "top-col-note"
        assert b_json["metadata"].get("num_meta") == 42
        assert b_json["metadata"].get("flag_meta") is True
        assert b_json["metadata"].get("nested_meta") == {"a": 1}
        nested_json = json.loads(cols_by_name["nested"]["type_json"])
        assert nested_json["metadata"] == {}  # nested field metadata does not bleed onto parent column!
        nested_fields_json = {f["name"]: f for f in nested_json["type"]["fields"]}
        assert nested_fields_json["u8"]["type"] == "short"
        assert nested_fields_json["u16"]["type"] == "integer"
        assert nested_fields_json["u32"]["type"] == "long"
        assert nested_fields_json["utf8_view"]["type"] == "string"
        assert nested_fields_json["binary_view"]["type"] == "binary"
        assert nested_fields_json["inner_annotated"]["metadata"].get("comment") == "nested-note"

        # Execute real SELECT and assert widened Spark types and exact lossless values for every column!
        if unity_uses_delta_api and not supports_pyspark_variant:
            non_variant_cols = ", ".join(f.name for f in arrow_schema if f.name != "raw_variant")
            df = spark.sql(
                f"SELECT {non_variant_cols}, to_json(raw_variant) AS raw_variant_json "
                f"FROM {database}.ext_arrow_pq ORDER BY u8"
            )
        else:
            df = spark.sql(f"SELECT * FROM {database}.ext_arrow_pq ORDER BY u8")
        assert df.schema["b"].dataType == T.BooleanType()
        assert df.schema["b"].metadata.get("custom_k") == "custom_v"
        assert df.schema["b"].metadata.get("num_meta") == 42
        assert df.schema["b"].metadata.get("flag_meta") is True
        assert df.schema["b"].metadata.get("nested_meta") == {"a": 1}
        assert df.schema["i8"].dataType == T.ByteType()
        assert df.schema["i16"].dataType == T.ShortType()
        assert df.schema["i32"].dataType == T.IntegerType()
        assert df.schema["i64"].dataType == T.LongType()
        assert df.schema["u8"].dataType == T.ShortType()
        assert df.schema["u16"].dataType == T.IntegerType()
        assert df.schema["u32"].dataType == T.LongType()
        assert df.schema["f32"].dataType == T.FloatType()
        assert df.schema["f64"].dataType == T.DoubleType()
        assert df.schema["s"].dataType == T.StringType()
        assert df.schema["ls"].dataType == T.StringType()
        assert df.schema["bin"].dataType == T.BinaryType()
        assert df.schema["lbin"].dataType == T.BinaryType()
        assert df.schema["fbin"].dataType == T.BinaryType()
        assert df.schema["d32"].dataType == T.DateType()
        assert df.schema["ts_us"].dataType == T.TimestampNTZType()
        assert df.schema["ts_utc"].dataType == T.TimestampType()
        assert df.schema["dec32"].dataType == T.DecimalType(9, 2)
        assert df.schema["dec64"].dataType == T.DecimalType(18, 4)
        assert df.schema["dec128"].dataType == T.DecimalType(18, 4)
        assert df.schema["dec256"].dataType == T.DecimalType(20, 4)
        assert df.schema["arr"].dataType == T.ArrayType(T.IntegerType(), containsNull=True)
        assert df.schema["larr"].dataType == T.ArrayType(T.StringType(), containsNull=True)
        assert df.schema["u_arr8"].dataType == T.ArrayType(T.ShortType(), containsNull=True)
        assert df.schema["u_arr16"].dataType == T.ArrayType(T.IntegerType(), containsNull=True)
        assert df.schema["u_arr32"].dataType == T.ArrayType(T.LongType(), containsNull=True)
        assert df.schema["mp"].dataType == T.MapType(T.StringType(), T.LongType(), valueContainsNull=True)
        assert df.schema["u_map"].dataType == T.MapType(T.ShortType(), T.LongType(), valueContainsNull=True)
        assert df.schema["u_map16"].dataType == T.MapType(T.IntegerType(), T.IntegerType(), valueContainsNull=True)
        nested_schema = df.schema["nested"].dataType
        assert isinstance(nested_schema, T.StructType)
        assert nested_schema["utf8_view"].dataType == T.StringType()
        assert nested_schema["binary_view"].dataType == T.BinaryType()
        assert nested_schema["inner_annotated"].dataType == T.IntegerType()
        assert nested_schema["u8"].dataType == T.ShortType()
        assert nested_schema["u16"].dataType == T.IntegerType()
        assert nested_schema["u32"].dataType == T.LongType()
        if unity_uses_delta_api and not supports_pyspark_variant:
            assert df.schema["raw_variant_json"].dataType == T.StringType()
        elif unity_uses_delta_api:
            assert isinstance(df.schema["raw_variant"].dataType, T.VariantType)
        else:
            assert isinstance(df.schema["raw_variant"].dataType, T.StructType)

        rows = df.collect()
        assert len(rows) == 4
        for i, row in enumerate(rows):
            assert row["b"] == b_vals[i]
            assert row["i8"] == i8_vals[i]
            assert row["i16"] == i16_vals[i]
            assert row["i32"] == i32_vals[i]
            assert row["i64"] == i64_vals[i]
            assert row["u8"] == _U8_BOUNDARIES[i]
            assert row["u16"] == _U16_BOUNDARIES[i]
            assert row["u32"] == _U32_BOUNDARIES[i]
            assert row["f32"] == f32_vals[i]
            assert row["f64"] == f64_vals[i]
            assert row["s"] == s_vals[i]
            assert row["ls"] == ls_vals[i]
            assert bytes(row["bin"]) == bin_vals[i]
            assert bytes(row["lbin"]) == lbin_vals[i]
            assert bytes(row["fbin"]) == fbin_vals[i]
            assert row["d32"] == d32_vals[i]
            assert row["ts_us"] == ts_us_vals[i]
            assert _as_utc(row["ts_utc"]) == ts_utc_vals[i]
            assert row["dec32"] == dec32_vals[i]
            assert row["dec64"] == dec64_vals[i]
            assert row["dec128"] == dec128_vals[i]
            assert row["dec256"] == dec256_vals[i]
            assert row["arr"] == arr_vals[i]
            assert row["larr"] == larr_vals[i]
            assert row["u_arr8"] == _U8_ARRAYS[i]
            assert row["u_arr16"] == _U16_ARRAYS[i]
            assert row["u_arr32"] == _U32_ARRAYS[i]
            assert row["mp"] == dict(mp_vals[i])
            assert row["u_map"] == dict(u_map_vals[i])
            assert row["u_map16"] == dict(u_map16_vals[i])
            nested_row = row["nested"]
            assert nested_row["utf8_view"] == f"v{i}"
            assert bytes(nested_row["binary_view"]) == f"z{i}".encode()
            assert nested_row["inner_annotated"] == 10 + i
            assert nested_row["u8"] == _U8_BOUNDARIES[i]
            assert nested_row["u16"] == _U16_BOUNDARIES[i]
            assert nested_row["u32"] == _U32_BOUNDARIES[i]
            expected_meta, expected_val, expected_json = expected_variants[i]
            if unity_uses_delta_api and not supports_pyspark_variant:
                assert json.loads(row["raw_variant_json"]) == json.loads(expected_json)
            elif unity_uses_delta_api:
                assert isinstance(row["raw_variant"], T.VariantVal)
                assert row["raw_variant"].toJson() == expected_json
            else:
                assert bytes(row["raw_variant"]["metadata"]) == expected_meta
                assert bytes(row["raw_variant"]["value"]) == expected_val

        # SQL YearMonth and DayTime intervals (including sub-qualifiers) map to UC INTERVAL columns
        # without leaking SAIL::spark::interval metadata and round-trip cleanly via INSERT + SELECT.
        iv_loc = (unity_storage_root / database / "ext_intervals").as_uri()
        spark.sql(
            f"""
            CREATE TABLE {database}.ext_intervals (
                iv_ym INTERVAL YEAR TO MONTH,
                iv_y INTERVAL YEAR,
                iv_dt INTERVAL DAY TO SECOND,
                iv_dh INTERVAL DAY TO HOUR
            )
            USING parquet
            LOCATION '{iv_loc}'
            """
        )
        iv_cols = {c["name"]: c for c in _table_create_posts(unity_fault_proxy)[-1]["columns"]}
        assert iv_cols["iv_ym"]["type_name"] == "INTERVAL"
        assert iv_cols["iv_ym"]["type_interval_type"] == "YearMonth"
        assert iv_cols["iv_y"]["type_name"] == "INTERVAL"
        assert iv_cols["iv_y"]["type_interval_type"] == "YearMonth"
        assert iv_cols["iv_dt"]["type_name"] == "INTERVAL"
        assert iv_cols["iv_dt"]["type_interval_type"] == "DayTime"
        assert iv_cols["iv_dh"]["type_name"] == "INTERVAL"
        assert iv_cols["iv_dh"]["type_interval_type"] == "DayTime"
        for col_name in ("iv_ym", "iv_y", "iv_dt", "iv_dh"):
            col_meta = json.loads(iv_cols[col_name]["type_json"]).get("metadata") or {}
            assert "SAIL::spark::interval" not in col_meta, col_meta

        spark.sql(
            f"""
            INSERT INTO {database}.ext_intervals VALUES (
                INTERVAL '1-2' YEAR TO MONTH,
                INTERVAL '3' YEAR,
                INTERVAL '2 03:04:05.000006' DAY TO SECOND,
                INTERVAL '1 05' DAY TO HOUR
            )
            """
        )
        iv_df = spark.sql(f"SELECT iv_ym, iv_y, iv_dt, iv_dh FROM {database}.ext_intervals")
        assert iv_df.schema["iv_ym"].dataType == T.YearMonthIntervalType(
            T.YearMonthIntervalType.YEAR, T.YearMonthIntervalType.MONTH
        )
        assert iv_df.schema["iv_y"].dataType == T.YearMonthIntervalType(
            T.YearMonthIntervalType.YEAR, T.YearMonthIntervalType.YEAR
        )
        assert iv_df.schema["iv_dt"].dataType == T.DayTimeIntervalType(
            T.DayTimeIntervalType.DAY, T.DayTimeIntervalType.SECOND
        )
        assert iv_df.schema["iv_dh"].dataType == T.DayTimeIntervalType(
            T.DayTimeIntervalType.DAY, T.DayTimeIntervalType.HOUR
        )
        iv_rows = spark.sql(
            f"SELECT CAST(iv_ym AS STRING), CAST(iv_y AS STRING), iv_dt, iv_dh FROM {database}.ext_intervals"
        ).collect()
        assert iv_rows == [
            (
                "INTERVAL '1-2' YEAR TO MONTH",
                "INTERVAL '3' YEAR",
                datetime.timedelta(days=2, hours=3, minutes=4, seconds=5, microseconds=6),
                datetime.timedelta(days=1, hours=5),
            )
        ]

        # Invalid SPARK::metadata::json (malformed JSON) is rejected cleanly without creating a UC table.
        bad_meta_tbl = pa.table(
            {"x": pa.array([1], type=pa.int32())},
            schema=pa.schema([pa.field("x", pa.int32(), metadata={b"SPARK::metadata::json": b"{not-json"})]),
        )
        bad_dir = _write_arrow_file(tmp_path / "bad_meta", bad_meta_tbl)
        with pytest.raises(Exception, match=r"(?i)metadata|json|invalid"):
            spark.read.format("arrow").load(str(bad_dir)).write.format("parquet").option(
                "path", (unity_storage_root / database / "bad_meta_pq").as_uri()
            ).saveAsTable(f"{database}.bad_meta_pq")
        assert not spark.catalog.tableExists(f"{database}.bad_meta_pq")

        # Decimal precision >38 rejected on read (real Parquet table in UC, proxy sets type_precision: 40).
        bad_dec_read_loc = (unity_storage_root / database / "bad_dec_read").as_uri()
        spark.sql(
            f"CREATE TABLE {database}.bad_dec_read (d DECIMAL(10, 2)) USING parquet LOCATION '{bad_dec_read_loc}'"
        )
        full_bad_dec = f"{DEFAULT_CATALOG}.{database}.bad_dec_read"

        def _widen_decimal(
            _record: RecordedRequest,
            status: int,
            headers: dict[str, str],
            body: bytes,
        ) -> tuple[int, dict[str, str], bytes]:
            if status == 200 and body:
                data = json.loads(body.decode("utf-8"))
                for col in data.get("columns") or []:
                    if col.get("name") == "d":
                        col["type_precision"] = 40
                        col["type_scale"] = 2
                        col["type_text"] = "decimal(40,2)"
                        col["type_json"] = '{"name":"d","type":"decimal(40,2)","nullable":true,"metadata":{}}'
                return status, headers, json.dumps(data).encode("utf-8")
            return status, headers, body

        unity_fault_proxy.add_rule(
            FaultRule(
                route_tag="main",
                method="GET",
                path_predicate=lambda p: urlsplit(p).path == f"/tables/{full_bad_dec}",
                action="response_transform",
                response_transform=_widen_decimal,
                remaining=1,
            )
        )
        with pytest.raises(Exception, match=r"(?i)decimal|precision"):
            spark.sql(f"SELECT * FROM {database}.bad_dec_read").collect()

        # Nested invalid decimal strings (via parse_simple_type_from_string) are strictly validated on read.
        bad_nested_dec_loc = (unity_storage_root / database / "bad_nested_dec_read").as_uri()
        spark.sql(
            f"CREATE TABLE {database}.bad_nested_dec_read (a ARRAY<DECIMAL(10, 2)>) "
            f"USING parquet LOCATION '{bad_nested_dec_loc}'"
        )
        full_bad_nested = f"{DEFAULT_CATALOG}.{database}.bad_nested_dec_read"
        for bad_dec_str in ("decimal(40,2)", "decimal(5,6)", "decimal(10,-1)"):

            def _inject_nested_bad_dec(
                _record: RecordedRequest,
                status: int,
                headers: dict[str, str],
                body: bytes,
                dec_str: str = bad_dec_str,
            ) -> tuple[int, dict[str, str], bytes]:
                if status == 200 and body:
                    data = json.loads(body.decode("utf-8"))
                    for col in data.get("columns") or []:
                        if col.get("name") == "a":
                            col["type_text"] = f"array<{dec_str}>"
                            col["type_json"] = json.dumps(
                                {
                                    "name": "a",
                                    "type": {"type": "array", "elementType": dec_str, "containsNull": True},
                                    "nullable": True,
                                    "metadata": {},
                                }
                            )
                    return status, headers, json.dumps(data).encode("utf-8")
                return status, headers, body

            unity_fault_proxy.add_rule(
                FaultRule(
                    route_tag="main",
                    method="GET",
                    path_predicate=lambda p: urlsplit(p).path == f"/tables/{full_bad_nested}",
                    action="response_transform",
                    response_transform=_inject_nested_bad_dec,
                    remaining=1,
                )
            )
            with pytest.raises(Exception, match=r"(?i)decimal|precision|scale|invalid|not supported"):
                spark.sql(f"SELECT * FROM {database}.bad_nested_dec_read").collect()
    finally:
        unity_fault_proxy.reset()


def test_external_csv_and_json_lossless_unsigned_round_trip(
    spark: SparkSession,
    unity_fault_proxy: UnityFaultProxy,
    unity_storage_root: Path,
    database: str,
    tmp_path: Path,
) -> None:
    """High-bit UInt8/UInt16/UInt32 values write to external CSV and JSON UC tables and
    SELECT * back losslessly (including nested STRUCT and ARRAY in JSON) on both uc-0.7.0
    and uc-0.4.0."""
    unity_fault_proxy.reset()
    try:
        flat_tbl = pa.table(
            {
                "u8": pa.array(_U8_BOUNDARIES, type=pa.uint8()),
                "u16": pa.array(_U16_BOUNDARIES, type=pa.uint16()),
                "u32": pa.array(_U32_BOUNDARIES, type=pa.uint32()),
            }
        )
        flat_src = _write_arrow_file(tmp_path / "unsigned_flat", flat_tbl)

        for fmt in ("csv", "json"):
            tbl_name = f"{database}.ext_unsigned_{fmt}"
            out_loc = (unity_storage_root / database / f"ext_unsigned_{fmt}").as_uri()
            spark.read.format("arrow").load(str(flat_src)).write.format(fmt).option("path", out_loc).saveAsTable(
                tbl_name
            )
            cols = {c["name"]: c for c in _table_create_posts(unity_fault_proxy)[-1]["columns"]}
            assert cols["u8"]["type_name"] == "SHORT"
            assert cols["u16"]["type_name"] == "INT"
            assert cols["u32"]["type_name"] == "LONG"

            df = spark.sql(f"SELECT * FROM {tbl_name} ORDER BY u8")
            assert df.schema["u8"].dataType == T.ShortType()
            assert df.schema["u16"].dataType == T.IntegerType()
            assert df.schema["u32"].dataType == T.LongType()
            rows = df.collect()
            assert [(r["u8"], r["u16"], r["u32"]) for r in rows] == list(
                zip(_U8_BOUNDARIES, _U16_BOUNDARIES, _U32_BOUNDARIES, strict=True)
            )

        # Nested JSON STRUCT + ARRAY with high-bit unsigned values.
        u_struct_type = pa.struct(
            [
                pa.field("u8", pa.uint8()),
                pa.field("u16", pa.uint16()),
                pa.field("u32", pa.uint32()),
            ]
        )
        nested_json_tbl = pa.table(
            {
                "u8": pa.array(_U8_BOUNDARIES, type=pa.uint8()),
                "u_struct": pa.array(
                    [{"u8": _U8_BOUNDARIES[i], "u16": _U16_BOUNDARIES[i], "u32": _U32_BOUNDARIES[i]} for i in range(4)],
                    type=u_struct_type,
                ),
                "u_arr8": pa.array(_U8_ARRAYS, type=pa.list_(pa.uint8())),
                "u_arr16": pa.array(_U16_ARRAYS, type=pa.list_(pa.uint16())),
                "u_arr32": pa.array(_U32_ARRAYS, type=pa.list_(pa.uint32())),
            }
        )
        nested_src = _write_arrow_file(tmp_path / "unsigned_nested_json", nested_json_tbl)
        nested_tbl_name = f"{database}.ext_unsigned_nested_json"
        nested_loc = (unity_storage_root / database / "ext_unsigned_nested_json").as_uri()
        spark.read.format("arrow").load(str(nested_src)).write.format("json").option("path", nested_loc).saveAsTable(
            nested_tbl_name
        )

        nested_cols = {c["name"]: c for c in _table_create_posts(unity_fault_proxy)[-1]["columns"]}
        assert nested_cols["u8"]["type_name"] == "SHORT"
        assert nested_cols["u_struct"]["type_name"] == "STRUCT"
        assert nested_cols["u_arr8"]["type_text"] == "array<short>"
        assert nested_cols["u_arr16"]["type_text"] == "array<int>"
        assert nested_cols["u_arr32"]["type_text"] == "array<long>"

        nested_df = spark.sql(f"SELECT * FROM {nested_tbl_name} ORDER BY u8")
        assert nested_df.schema["u8"].dataType == T.ShortType()
        assert nested_df.schema["u_arr8"].dataType == T.ArrayType(T.ShortType(), containsNull=True)
        assert nested_df.schema["u_arr16"].dataType == T.ArrayType(T.IntegerType(), containsNull=True)
        assert nested_df.schema["u_arr32"].dataType == T.ArrayType(T.LongType(), containsNull=True)
        struct_schema = nested_df.schema["u_struct"].dataType
        assert isinstance(struct_schema, T.StructType)
        assert struct_schema["u8"].dataType == T.ShortType()
        assert struct_schema["u16"].dataType == T.IntegerType()
        assert struct_schema["u32"].dataType == T.LongType()

        nested_rows = nested_df.collect()
        assert len(nested_rows) == 4
        for i, row in enumerate(nested_rows):
            assert row["u8"] == _U8_BOUNDARIES[i]
            assert row["u_struct"]["u8"] == _U8_BOUNDARIES[i]
            assert row["u_struct"]["u16"] == _U16_BOUNDARIES[i]
            assert row["u_struct"]["u32"] == _U32_BOUNDARIES[i]
            assert row["u_arr8"] == _U8_ARRAYS[i]
            assert row["u_arr16"] == _U16_ARRAYS[i]
            assert row["u_arr32"] == _U32_ARRAYS[i]
    finally:
        unity_fault_proxy.reset()


def test_unsupported_arrow_types_rejected_without_orphaned_uc_tables(
    spark: SparkSession,
    unity_fault_proxy: UnityFaultProxy,
    unity_storage_root: Path,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
    tmp_path: Path,
) -> None:
    """Unsupported Arrow types (UInt64, Date64, FixedSizeList, Dictionary, Float16, nested
    Timestamp(Second), Decimal256(40, 2), negative-scale Decimal, scale > precision Decimal)
    are cleanly rejected across external Parquet, CSV/JSON, external Delta, and legacy uc-0.4.0
    managed Delta without leaving orphaned tables in Unity Catalog."""
    unity_fault_proxy.reset()
    try:
        dict_utf8 = pa.DictionaryArray.from_arrays(pa.array([0], type=pa.int32()), pa.array(["x"], type=pa.string()))
        dict_dec = pa.DictionaryArray.from_arrays(
            pa.array([0], type=pa.int32()), pa.array([Decimal("12.34")], type=pa.decimal128(10, 2))
        )
        dict_dur = pa.DictionaryArray.from_arrays(
            pa.array([0], type=pa.int32()), pa.array([5_000_000], type=pa.duration("us"))
        )
        all_cases: list[tuple[str, pa.Table, str]] = [
            (
                "u64_top",
                pa.table({"c": pa.array([1, 2**64 - 1], type=pa.uint64())}),
                r"(?i)UInt64.*not supported in Unity Catalog",
            ),
            (
                "u64_list",
                pa.table({"c": pa.array([[1, 2**64 - 1]], type=pa.list_(pa.uint64()))}),
                r"(?i)UInt64.*not supported in Unity Catalog",
            ),
            (
                "u64_struct",
                pa.table({"c": pa.array([{"u": 2**64 - 1}], type=pa.struct([pa.field("u", pa.uint64())]))}),
                r"(?i)UInt64.*not supported in Unity Catalog",
            ),
            (
                "u64_map",
                pa.table({"c": pa.array([[("k", 2**64 - 1)]], type=pa.map_(pa.string(), pa.uint64()))}),
                r"(?i)UInt64.*not supported in Unity Catalog",
            ),
            (
                "d64_top",
                pa.table({"c": pa.array([datetime.date(2025, 2, 4)], type=pa.date64())}),
                r"(?i)Date64.*not supported in Unity Catalog",
            ),
            (
                "d64_struct",
                pa.table(
                    {"c": pa.array([{"d": datetime.date(2025, 2, 4)}], type=pa.struct([pa.field("d", pa.date64())]))}
                ),
                r"(?i)Date64.*not supported in Unity Catalog",
            ),
            (
                "d64_list",
                pa.table({"c": pa.array([[datetime.date(2025, 2, 4)]], type=pa.list_(pa.date64()))}),
                r"(?i)Date64.*not supported in Unity Catalog",
            ),
            (
                "fsl_top",
                pa.table({"c": pa.array([[1.0, 2.0]], type=pa.list_(pa.float64(), 2))}),
                r"(?i)FixedSizeList.*not supported in Unity Catalog",
            ),
            (
                "fsl_nested",
                pa.table(
                    {
                        "c": pa.array(
                            [{"f": [1.0, 2.0]}],
                            type=pa.struct([pa.field("f", pa.list_(pa.float64(), 2))]),
                        )
                    }
                ),
                r"(?i)FixedSizeList.*not supported in Unity Catalog",
            ),
            (
                "dict_utf8",
                pa.table({"c": dict_utf8}),
                r"(?i)Dictionary.*not supported in Unity Catalog",
            ),
            (
                "dict_dec",
                pa.table({"c": dict_dec}),
                r"(?i)Dictionary.*not supported in Unity Catalog",
            ),
            (
                "dict_dur",
                pa.table({"c": dict_dur}),
                r"(?i)Dictionary.*not supported in Unity Catalog",
            ),
            (
                "f16",
                pa.table({"c": pa.array([1.5], type=pa.float16())}),
                r"(?i)Float16.*not supported in Unity Catalog",
            ),
            (
                "nested_ts_s",
                pa.table(
                    {
                        "c": pa.array(
                            [{"ts_s": datetime.datetime(2025, 1, 1)}],  # noqa: DTZ001
                            type=pa.struct([pa.field("ts_s", pa.timestamp("s"))]),
                        )
                    }
                ),
                r"(?i)Timestamp\(Second.*not supported in Unity Catalog",
            ),
            (
                "dec256_40_2",
                pa.table({"c": pa.array([Decimal("1.00")], type=pa.decimal256(40, 2))}),
                r"(?i)Decimal\(40,2\).*not supported in Unity Catalog",
            ),
            (
                "dec128_neg_scale",
                pa.table({"c": pa.array([Decimal(100)], type=pa.decimal128(10, -2))}),
                r"(?i)decimal|not supported|unsupported",
            ),
            (
                "dec128_scale_gt_prec",
                pa.Table.from_pylist([], schema=pa.schema([pa.field("c", pa.decimal128(5, 6))])),
                r"(?i)decimal|not supported|unsupported",
            ),
        ]

        parquet_only_cases: list[tuple[str, pa.Table, str]] = [
            (
                "ext_uuid",
                pa.table(
                    {"c": pa.array([b"0123456789abcdef"], type=pa.binary(16))},
                    schema=pa.schema([pa.field("c", pa.binary(16), metadata={b"ARROW:extension:name": b"arrow.uuid"})]),
                ),
                r"(?i)extension|arrow\.uuid|not supported|unsupported",
            ),
            (
                "shredded_variant",
                pa.table(
                    {"c": pa.array([{"metadata": b"\x01", "value": b"\x00", "typed_value": 1}])},
                    schema=pa.schema(
                        [
                            pa.field(
                                "c",
                                pa.struct(
                                    [
                                        pa.field("metadata", pa.binary(), nullable=False),
                                        pa.field("value", pa.binary(), nullable=False),
                                        pa.field("typed_value", pa.int32(), nullable=True),
                                    ]
                                ),
                                metadata={b"ARROW:extension:name": b"arrow.parquet.variant"},
                            )
                        ]
                    ),
                ),
                r"(?i)variant|extension|not supported|unsupported",
            ),
        ]

        src_dirs = {
            label: _write_arrow_file(tmp_path / f"rej_{label}", tbl)
            for label, tbl, _ in [*all_cases, *parquet_only_cases]
        }

        # 1. External Parquet: all cases (including unsupported Arrow extension types) rejected cleanly.
        for label, _, pattern in [*all_cases, *parquet_only_cases]:
            tbl_name = f"{database}.rej_pq_{label}"
            out_loc = (unity_storage_root / database / f"rej_pq_{label}").as_uri()
            with pytest.raises(Exception, match=pattern):
                spark.read.format("arrow").load(str(src_dirs[label])).write.format("parquet").option(
                    "path", out_loc
                ).saveAsTable(tbl_name)
            assert not spark.catalog.tableExists(tbl_name), f"orphaned Parquet UC table: {tbl_name}"

        # 2. External CSV (flat cases) and External JSON (flat + nested cases).
        csv_labels = {
            "u64_top",
            "d64_top",
            "dict_utf8",
            "f16",
            "dec256_40_2",
            "dec128_neg_scale",
            "dec128_scale_gt_prec",
        }
        json_labels = {
            "u64_top",
            "u64_list",
            "u64_struct",
            "d64_top",
            "d64_struct",
            "d64_list",
            "fsl_top",
            "fsl_nested",
            "dict_utf8",
            "dict_dec",
            "dict_dur",
            "f16",
            "nested_ts_s",
            "dec256_40_2",
            "dec128_neg_scale",
            "dec128_scale_gt_prec",
        }
        rejection_re = r"(?i)not supported|unsupported|decimal|invalid|precision"
        for label, _, _ in all_cases:
            if label in csv_labels:
                tbl_name = f"{database}.rej_csv_{label}"
                out_loc = (unity_storage_root / database / f"rej_csv_{label}").as_uri()
                with pytest.raises(Exception, match=rejection_re):
                    spark.read.format("arrow").load(str(src_dirs[label])).write.format("csv").option(
                        "path", out_loc
                    ).saveAsTable(tbl_name)
                assert not spark.catalog.tableExists(tbl_name), f"orphaned CSV UC table: {tbl_name}"

            if label in json_labels:
                tbl_name = f"{database}.rej_json_{label}"
                out_loc = (unity_storage_root / database / f"rej_json_{label}").as_uri()
                with pytest.raises(Exception, match=rejection_re):
                    spark.read.format("arrow").load(str(src_dirs[label])).write.format("json").option(
                        "path", out_loc
                    ).saveAsTable(tbl_name)
                assert not spark.catalog.tableExists(tbl_name), f"orphaned JSON UC table: {tbl_name}"

        # 3. External Delta: cases not normalized by Delta remain rejected cleanly before registration.
        delta_normalized_labels = {
            "u64_top",
            "u64_list",
            "u64_struct",
            "u64_map",
            "d64_top",
            "d64_struct",
            "d64_list",
            "fsl_top",
            "fsl_nested",
            "dict_utf8",
            "dict_dec",
            "nested_ts_s",
        }
        for label, _, _ in all_cases:
            if label in delta_normalized_labels:
                continue
            tbl_name = f"{database}.rej_ext_delta_{label}"
            out_loc = (unity_storage_root / database / f"rej_ext_delta_{label}").as_uri()
            with pytest.raises(Exception, match=rejection_re):
                spark.read.format("arrow").load(str(src_dirs[label])).write.format("delta").option(
                    "path", out_loc
                ).saveAsTable(tbl_name)
            assert not spark.catalog.tableExists(tbl_name), f"orphaned external Delta UC table: {tbl_name}"

        # 4. Managed Delta on legacy uc-0.4.0: un-normalized unsupported cases remain rejected cleanly.
        if not unity_uses_delta_api:
            for label in (
                "dict_dur",
                "f16",
                "dec256_40_2",
                "dec128_neg_scale",
                "dec128_scale_gt_prec",
            ):
                tbl_name = f"{database}.rej_mgr_delta_{label}"
                with pytest.raises(Exception, match=rejection_re):
                    spark.read.format("arrow").load(str(src_dirs[label])).write.format("delta").saveAsTable(tbl_name)
                assert not spark.catalog.tableExists(tbl_name), f"orphaned managed Delta UC table: {tbl_name}"

        # None of the rejected writes should ever have posted POST /tables to Unity Catalog.
        assert _table_create_posts(unity_fault_proxy) == []
    finally:
        unity_fault_proxy.reset()


def test_delta_managed_and_external_round_trip(
    spark: SparkSession,
    unity_storage_root: Path,
    database: str,
) -> None:
    """Managed and external Delta tables round-trip cleanly via INSERT and SELECT * on both
    uc-0.7.0 (Delta REST API) and uc-0.4.0 (legacy API)."""
    ext_loc = (unity_storage_root / database / "ext_delta_rt").as_uri()
    for tbl_name, loc_clause in [
        (f"{database}.mgr_delta_rt", ""),
        (f"{database}.ext_delta_rt", f"LOCATION '{ext_loc}'"),
    ]:
        spark.sql(
            f"""
            CREATE TABLE {tbl_name} (
                id INT,
                s SMALLINT,
                l BIGINT,
                d DECIMAL(12, 3),
                label STRING,
                arr ARRAY<INT>,
                mp MAP<STRING, BIGINT>,
                st STRUCT<a: STRING, b: INT>
            ) USING delta
            {loc_clause}
            """
        )
        spark.sql(
            f"""
            INSERT INTO {tbl_name}
            SELECT
                1 AS id,
                CAST(255 AS SMALLINT) AS s,
                CAST(4294967295 AS BIGINT) AS l,
                CAST(123.456 AS DECIMAL(12, 3)) AS d,
                'ok' AS label,
                array(1, 2) AS arr,
                map('k', CAST(99 AS BIGINT)) AS mp,
                named_struct('a', 'nested', 'b', 7) AS st
            """
        )
        rows = spark.sql(f"SELECT * FROM {tbl_name}").collect()
        assert len(rows) == 1
        row = rows[0]
        assert row["id"] == 1
        assert row["s"] == 255
        assert row["l"] == 4294967295
        assert row["d"] == Decimal("123.456")
        assert row["label"] == "ok"
        assert row["arr"] == [1, 2]
        assert row["mp"] == {"k": 99}
        assert row["st"]["a"] == "nested"
        assert row["st"]["b"] == 7


def test_all_17_delta_wire_types_and_alter_actions_on_delta_rest_api(
    spark: SparkSession,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    """All 17 Delta wire types serialize accurately on POST /delta/v1/.../tables, ALTER sends
    set-properties, remove-properties, and set-columns on POST /delta/v1/.../tables/{table},
    and INSERT + SELECT * round-trips cleanly."""
    if not unity_uses_delta_api:
        pytest.skip("Delta REST API wire-type verification requires Unity Catalog with Delta REST API")
    unity_fault_proxy.reset()
    try:
        spark.sql(
            f"""
            CREATE TABLE {database}.all_delta_types (
                c_bool BOOLEAN COMMENT 'flag col',
                c_byte TINYINT,
                c_short SMALLINT,
                c_int INT,
                c_long BIGINT,
                c_float FLOAT,
                c_double DOUBLE,
                c_dec DECIMAL(12, 3),
                c_str STRING,
                c_bin BINARY,
                c_date DATE,
                c_ts TIMESTAMP,
                c_ts_ntz TIMESTAMP_NTZ,
                c_arr ARRAY<INT>,
                c_map MAP<STRING, BIGINT>,
                c_struct STRUCT<a: STRING, b: ARRAY<DOUBLE>>,
                c_var VARIANT
            ) USING delta
            COMMENT 'all 17 wire types'
            """
        )
        create_posts = [
            json.loads(r.body.decode("utf-8"))
            for r in unity_fault_proxy.records("main")
            if r.method == "POST" and "/delta/v1/" in r.rel_path and urlsplit(r.rel_path).path.endswith("/tables")
        ]
        create_req = next(r for r in create_posts if r.get("name") == "all_delta_types")
        wire_fields = {f["name"]: f for f in create_req["columns"]["fields"]}
        assert wire_fields["c_bool"]["type"] == "boolean"
        assert wire_fields["c_bool"]["metadata"].get("comment") == "flag col"
        assert wire_fields["c_byte"]["type"] == "byte"
        assert wire_fields["c_short"]["type"] == "short"
        assert wire_fields["c_int"]["type"] == "integer"
        assert wire_fields["c_long"]["type"] == "long"
        assert wire_fields["c_float"]["type"] == "float"
        assert wire_fields["c_double"]["type"] == "double"
        assert wire_fields["c_dec"]["type"] == "decimal(12,3)"
        assert wire_fields["c_str"]["type"] == "string"
        assert wire_fields["c_bin"]["type"] == "binary"
        assert wire_fields["c_date"]["type"] == "date"
        assert wire_fields["c_ts"]["type"] == "timestamp"
        assert wire_fields["c_ts_ntz"]["type"] == "timestamp_ntz"
        assert wire_fields["c_arr"]["type"] == {"type": "array", "element-type": "integer", "contains-null": True}
        assert wire_fields["c_map"]["type"] == {
            "type": "map",
            "key-type": "string",
            "value-type": "long",
            "value-contains-null": True,
        }
        assert wire_fields["c_struct"]["type"]["type"] == "struct"
        assert wire_fields["c_var"]["type"] == "variant"

        spark.sql(f"ALTER TABLE {database}.all_delta_types SET TBLPROPERTIES ('custom.p' = 'v1')")
        spark.sql(f"ALTER TABLE {database}.all_delta_types UNSET TBLPROPERTIES ('custom.p')")
        spark.sql(f"ALTER TABLE {database}.all_delta_types ADD COLUMNS (c_extra INT COMMENT 'added')")
        update_posts = [
            json.loads(r.body.decode("utf-8"))
            for r in unity_fault_proxy.records("main")
            if r.method == "POST"
            and "/delta/v1/" in r.rel_path
            and urlsplit(r.rel_path).path.endswith("/tables/all_delta_types")
        ]
        upd_actions = [u["action"] for req in update_posts for u in req.get("updates", [])]
        assert "set-properties" in upd_actions
        assert "remove-properties" in upd_actions
        assert "set-columns" in upd_actions

        spark.sql(
            f"""
            INSERT INTO {database}.all_delta_types
            SELECT
                true,
                CAST(7 AS TINYINT),
                CAST(255 AS SMALLINT),
                65535,
                CAST(4294967295 AS BIGINT),
                CAST(1.25 AS FLOAT),
                CAST(2.5 AS DOUBLE),
                CAST(12.345 AS DECIMAL(12, 3)),
                'hello',
                CAST('ab' AS BINARY),
                DATE '2025-02-03',
                TIMESTAMP '2025-02-03 04:05:06',
                TIMESTAMP_NTZ '2025-02-03 04:05:06',
                array(1, 2),
                map('k', CAST(9 AS BIGINT)),
                named_struct('a', 'x', 'b', array(CAST(1.5 AS DOUBLE), CAST(2.5 AS DOUBLE))),
                parse_json('{{"k":42}}'),
                100
            """
        )
        rows = spark.sql(
            f"SELECT c_bool, c_byte, c_short, c_int, c_long, c_dec, c_str, to_json(c_var) AS vj, c_extra "
            f"FROM {database}.all_delta_types"
        ).collect()
        assert len(rows) == 1
        row = rows[0]
        assert row["c_bool"] is True
        assert row["c_byte"] == 7
        assert row["c_short"] == 255
        assert row["c_int"] == 65535
        assert row["c_long"] == 4294967295
        assert row["c_dec"] == Decimal("12.345")
        assert row["c_str"] == "hello"
        assert row["vj"] == '{"k":42}'
        assert row["c_extra"] == 100
    finally:
        unity_fault_proxy.reset()


def test_delta_v1_arrow_normalization_round_trip_and_pre_staging_rejection(
    spark: SparkSession,
    tmp_path: Path,
    unity_storage_root: Path,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    """UC v0.7.0 managed and external Delta tables normalize UInt8..64, Date64, FixedSizeList,
    Dictionary (including Variant), and Timestamp(s/ms/ns), while rejecting Float16, VOID,
    Interval, Duration, RunEndEncoded, and empty physical write schemas before allocating staging tables."""
    if not unity_uses_delta_api:
        pytest.skip("Unity Catalog Delta REST API v0.7.0 only")

    unity_fault_proxy.reset()
    try:
        u64_max = 2**64 - 1
        variant_struct_type = pa.struct(
            [
                pa.field("metadata", pa.binary(), nullable=False, metadata={b"variant": b"true"}),
                pa.field("value", pa.binary(), nullable=False, metadata={b"variant": b"true"}),
            ]
        )
        # Variant empty metadata (version 1, 0 keys, offset[0]=0: 0x01 0x00 0x00) + primitive int8=7 (0x0c 0x07).
        var_val = {"metadata": b"\x01\x00\x00", "value": b"\x0c\x07"}
        var_arr = pa.array([var_val], type=variant_struct_type)
        fsl_variant_field = pa.field(
            "fsl_var",
            pa.list_(
                pa.field("item", variant_struct_type, metadata={b"ARROW:extension:name": b"arrow.parquet.variant"}),
                1,
            ),
        )
        fsl_variant_arr = pa.FixedSizeListArray.from_arrays(var_arr, type=fsl_variant_field.type)
        dict_variant_arr = pa.DictionaryArray.from_arrays(pa.array([0], type=pa.int32()), var_arr)

        norm_schema = pa.schema(
            [
                pa.field("u8", pa.uint8()),
                pa.field("u16", pa.uint16()),
                pa.field("u32", pa.uint32()),
                pa.field("u64", pa.uint64()),
                pa.field("u64_list", pa.list_(pa.uint64())),
                pa.field("u64_struct", pa.struct([pa.field("u", pa.uint64())])),
                pa.field("u64_map", pa.map_(pa.string(), pa.uint64())),
                pa.field("d64", pa.date64()),
                pa.field("fsl", pa.list_(pa.float64(), 2)),
                pa.field("dict_str", pa.dictionary(pa.int32(), pa.string())),
                pa.field("dict_dec", pa.dictionary(pa.int32(), pa.decimal128(10, 2))),
                pa.field("ts_s_utc", pa.timestamp("s", tz="UTC")),
                pa.field("ts_ms_ntz", pa.timestamp("ms")),
                pa.field("ts_ns_ntz", pa.timestamp("ns")),
                fsl_variant_field,
                pa.field(
                    "dict_var",
                    dict_variant_arr.type,
                    metadata={b"ARROW:extension:name": b"arrow.parquet.variant"},
                ),
            ]
        )
        norm_table = pa.Table.from_arrays(
            [
                pa.array([255], type=pa.uint8()),
                pa.array([65535], type=pa.uint16()),
                pa.array([4294967295], type=pa.uint32()),
                pa.array([u64_max], type=pa.uint64()),
                pa.array([[1, u64_max]], type=pa.list_(pa.uint64())),
                pa.array([{"u": u64_max}], type=pa.struct([pa.field("u", pa.uint64())])),
                pa.array([[("k", u64_max)]], type=pa.map_(pa.string(), pa.uint64())),
                pa.array([datetime.date(2025, 3, 4)], type=pa.date64()),
                pa.array([[1.5, 2.5]], type=pa.list_(pa.float64(), 2)),
                pa.DictionaryArray.from_arrays(pa.array([0], type=pa.int32()), pa.array(["alpha"])),
                pa.DictionaryArray.from_arrays(
                    pa.array([0], type=pa.int32()),
                    pa.array([Decimal("42.50")], type=pa.decimal128(10, 2)),
                ),
                pa.array(
                    [datetime.datetime(2025, 3, 4, 5, 6, 7, tzinfo=datetime.timezone.utc)],
                    type=pa.timestamp("s", tz="UTC"),
                ),
                pa.array([datetime.datetime(2025, 3, 4, 5, 6, 7, 123000)], type=pa.timestamp("ms")),  # noqa: DTZ001
                pa.array([datetime.datetime(2025, 3, 4, 5, 6, 7, 456789)], type=pa.timestamp("ns")),  # noqa: DTZ001
                fsl_variant_arr,
                dict_variant_arr,
            ],
            schema=norm_schema,
        )
        norm_src = _write_arrow_file(tmp_path / "norm_delta_v1", norm_table)

        mgr_tbl = f"{database}.norm_mgr_v1"
        ext_tbl = f"{database}.norm_ext_v1"
        ext_loc = (unity_storage_root / database / "norm_ext_v1").as_uri()
        spark.read.format("arrow").load(str(norm_src)).write.format("delta").saveAsTable(mgr_tbl)
        spark.read.format("arrow").load(str(norm_src)).write.format("delta").option("path", ext_loc).saveAsTable(
            ext_tbl
        )

        for target in (mgr_tbl, ext_tbl):
            row = spark.sql(
                f"SELECT u8, u16, u32, u64, u64_list, u64_struct.u AS su, u64_map['k'] AS mu, "
                f"d64, fsl, dict_str, dict_dec, "
                f"to_json(fsl_var[0]) AS fv, to_json(dict_var) AS dv FROM {target}"
            ).collect()[0]
            assert row["u8"] == 255
            assert row["u16"] == 65535
            assert row["u32"] == 4294967295
            assert row["u64"] == Decimal(u64_max)
            assert row["u64_list"] == [Decimal(1), Decimal(u64_max)]
            assert row["su"] == Decimal(u64_max)
            assert row["mu"] == Decimal(u64_max)
            assert row["d64"] == datetime.date(2025, 3, 4)
            assert row["fsl"] == [1.5, 2.5]
            assert row["dict_str"] == "alpha"
            assert row["dict_dec"] == Decimal("42.50")
            assert row["fv"] == "7"
            assert row["dv"] == "7"

        # Pre-staging rejection: Float16, Duration, Interval, RunEndEncoded, and VOID columns
        # must fail before allocating any staging table or registering any table in UC.
        pre_stage_rejected = [
            ("f16", pa.table({"c": pa.array([1.5], type=pa.float16())})),
            ("dur_us", pa.table({"c": pa.array([1000], type=pa.duration("us"))})),
            (
                "iv_mdn",
                pa.table({"c": pa.array([pa.MonthDayNano([1, 2, 3])], type=pa.month_day_nano_interval())}),
            ),
            (
                "ree_i32",
                pa.table(
                    {
                        "c": pa.RunEndEncodedArray.from_arrays(
                            pa.array([1], type=pa.int32()),
                            pa.array([42], type=pa.int32()),
                        )
                    }
                ),
            ),
            ("void_col", pa.table({"id": pa.array([1], type=pa.int32()), "v": pa.nulls(1, type=pa.null())})),
            ("void_only", pa.table({"v": pa.nulls(1, type=pa.null())})),
        ]
        unity_fault_proxy.clear_records()
        for label, bad_tbl in pre_stage_rejected:
            bad_dir = _write_arrow_file(tmp_path / f"pre_stage_rej_{label}", bad_tbl)
            bad_name = f"{database}.pre_stage_rej_{label}"
            with pytest.raises(Exception, match=r"(?i)not supported|unsupported|empty schema|void|interval|duration"):
                spark.read.format("arrow").load(str(bad_dir)).write.format("delta").saveAsTable(bad_name)
            assert not spark.catalog.tableExists(bad_name)

        post_reqs = [
            r
            for r in unity_fault_proxy.records("main")
            if r.method == "POST" and (r.rel_path.endswith("/staging-tables") or r.rel_path.endswith("/tables"))
        ]
        assert post_reqs == [], f"pre-staging validation leaked UC POST requests: {post_reqs}"
    finally:
        unity_fault_proxy.reset()
