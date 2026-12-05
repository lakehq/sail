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
import pytest
from pyarrow import ipc

from pysail.testing._dev.containers.unity_defaults import DEFAULT_CATALOG
from pysail.testing._dev.isolated_server import isolated_spark_connect_server
from pysail.tests._dev.spark.catalog.unity._fault_proxy import (
    FaultRule,
    RecordedRequest,
    UnityFaultProxy,
)

if TYPE_CHECKING:
    from collections.abc import Generator
    from pathlib import Path

    from pyspark.sql import SparkSession


def _write_arrow_file(directory: Path, table: pa.Table, filename: str = "part0.arrow") -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / filename
    with pa.OSFile(str(target), "wb") as sink, ipc.new_file(sink, table.schema) as writer:
        writer.write_table(table)
    return directory


@pytest.fixture(scope="module")
def unity_fault_proxy(
    unity_rest_url: str,
    unity_catalog_initialized: None,
) -> Generator[UnityFaultProxy, None, None]:
    """Start a thin reverse proxy over real Unity Catalog (both uc-0.7.0 and uc-0.4.0)."""
    del unity_catalog_initialized
    proxy = UnityFaultProxy(unity_rest_url)
    try:
        yield proxy
    finally:
        proxy.close()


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


def test_arrow_types_and_dictionary_decimal_interval_to_unity_catalog(
    spark: SparkSession,
    unity_fault_proxy: UnityFaultProxy,
    unity_storage_root: Path,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
    tmp_path: Path,
) -> None:
    """All supported Arrow types (including unsigned, large, view, fixed, dictionary-wrapped
    Decimal & Duration, raw ARROW:extension:name variant, SPARK::metadata::json, and SQL
    INTERVALs) convert cleanly to Unity Catalog ColumnInfo; invalid metadata, nested
    Timestamp(Second), and out-of-range decimals (>38) are rejected on write and read."""
    unity_fault_proxy.reset()
    try:
        spark_meta = json.dumps({"comment": "top-col-note", "custom_k": "custom_v"}).encode("utf-8")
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
        dict_dec = pa.array([Decimal("12.34")], type=pa.decimal128(10, 2)).dictionary_encode()
        dict_dur = pa.array([5_000_000], type=pa.duration("us")).dictionary_encode()

        nested_struct = pa.struct(
            [
                pa.field("utf8_view", pa.string_view()),
                pa.field("binary_view", pa.binary_view()),
                pa.field("inner_annotated", pa.int32(), metadata={b"SPARK::metadata::json": nested_meta}),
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
                pa.field("u64", pa.uint64()),
                pa.field("f32", pa.float32()),
                pa.field("f64", pa.float64()),
                pa.field("s", pa.string()),
                pa.field("ls", pa.large_string()),
                pa.field("bin", pa.binary()),
                pa.field("lbin", pa.large_binary()),
                pa.field("fbin", pa.binary(8)),
                pa.field("d32", pa.date32()),
                pa.field("d64", pa.date64()),
                pa.field("ts_us", pa.timestamp("us")),
                pa.field("ts_utc", pa.timestamp("us", tz="UTC")),
                pa.field("dec128", pa.decimal128(18, 4)),
                pa.field("dec_dict", dict_dec.type),
                pa.field("dur_dict", dict_dur.type),
                pa.field("arr", pa.list_(pa.int32())),
                pa.field("larr", pa.large_list(pa.string())),
                pa.field("farr", pa.list_(pa.float64(), 2)),
                pa.field("mp", pa.map_(pa.string(), pa.int64())),
                pa.field("nested", nested_struct),
                variant_field,
            ]
        )
        arrow_tbl = pa.table(
            {
                "b": pa.array([True], type=pa.bool_()),
                "i8": pa.array([1], type=pa.int8()),
                "i16": pa.array([2], type=pa.int16()),
                "i32": pa.array([3], type=pa.int32()),
                "i64": pa.array([4], type=pa.int64()),
                "u8": pa.array([5], type=pa.uint8()),
                "u16": pa.array([6], type=pa.uint16()),
                "u32": pa.array([7], type=pa.uint32()),
                "u64": pa.array([8], type=pa.uint64()),
                "f32": pa.array([1.25], type=pa.float32()),
                "f64": pa.array([2.5], type=pa.float64()),
                "s": pa.array(["hi"], type=pa.string()),
                "ls": pa.array(["large"], type=pa.large_string()),
                "bin": pa.array([b"ab"], type=pa.binary()),
                "lbin": pa.array([b"cd"], type=pa.large_binary()),
                "fbin": pa.array([b"12345678"], type=pa.binary(8)),
                "d32": pa.array([datetime.date(2025, 2, 3)], type=pa.date32()),
                "d64": pa.array([datetime.date(2025, 2, 4)], type=pa.date64()),
                "ts_us": pa.array([datetime.datetime(2025, 2, 3, 4, 5, 6)], type=pa.timestamp("us")),  # noqa: DTZ001
                "ts_utc": pa.array(
                    [datetime.datetime(2025, 2, 3, 4, 5, 6, tzinfo=datetime.timezone.utc)],
                    type=pa.timestamp("us", tz="UTC"),
                ),
                "dec128": pa.array([Decimal("123.4567")], type=pa.decimal128(18, 4)),
                "dec_dict": dict_dec,
                "dur_dict": dict_dur,
                "arr": pa.array([[1, 2]], type=pa.list_(pa.int32())),
                "larr": pa.array([["x"]], type=pa.large_list(pa.string())),
                "farr": pa.array([[1.0, 2.0]], type=pa.list_(pa.float64(), 2)),
                "mp": pa.array([[("k", 10)]], type=pa.map_(pa.string(), pa.int64())),
                "nested": pa.array(
                    [
                        {
                            "utf8_view": "v",
                            "binary_view": b"z",
                            "inner_annotated": 9,
                        }
                    ],
                    type=nested_struct,
                ),
                "raw_variant": pa.array([{"metadata": b"\x01\x00\x00", "value": b"\x00"}], type=variant_struct),
            },
            schema=arrow_schema,
        )
        src_dir = _write_arrow_file(tmp_path / "arrow_src", arrow_tbl)
        out_loc = (unity_storage_root / database / "ext_arrow_pq").as_uri()
        spark.read.format("arrow").load(str(src_dir)).write.format("parquet").option("path", out_loc).saveAsTable(
            f"{database}.ext_arrow_pq"
        )
        create_posts = [
            json.loads(r.body.decode("utf-8"))
            for r in unity_fault_proxy.records("main")
            if r.method == "POST" and urlsplit(r.rel_path).path == "/tables"
        ]
        assert create_posts
        cols_by_name = {c["name"]: c for c in create_posts[-1]["columns"]}
        assert cols_by_name["dec_dict"]["type_name"] == "DECIMAL"
        assert cols_by_name["dec_dict"]["type_precision"] == 10
        assert cols_by_name["dec_dict"]["type_scale"] == 2
        assert cols_by_name["dur_dict"]["type_interval_type"] == "DayTime"
        # Servers with Delta REST API (uc-0.7.0) encode Arrow variant as VARIANT; legacy (uc-0.4.0) uses STRUCT.
        expected_variant_type = "VARIANT" if unity_uses_delta_api else "STRUCT"
        assert cols_by_name["raw_variant"]["type_name"] == expected_variant_type
        b_json = json.loads(cols_by_name["b"]["type_json"])
        assert b_json["metadata"].get("custom_k") == "custom_v"
        nested_json = json.loads(cols_by_name["nested"]["type_json"])
        assert nested_json["metadata"] == {}  # nested field metadata does not bleed onto parent column!

        # SQL YearMonth and DayTime intervals map to UC INTERVAL columns directly.
        iv_loc = (unity_storage_root / database / "ext_intervals").as_uri()
        spark.sql(
            f"""
            CREATE TABLE {database}.ext_intervals (iv_ym INTERVAL YEAR TO MONTH, iv_dt INTERVAL DAY TO SECOND)
            USING parquet
            LOCATION '{iv_loc}'
            """
        )
        iv_posts = [
            json.loads(r.body.decode("utf-8"))
            for r in unity_fault_proxy.records("main")
            if r.method == "POST" and urlsplit(r.rel_path).path == "/tables"
        ]
        iv_cols = {c["name"]: c for c in iv_posts[-1]["columns"]}
        assert iv_cols["iv_ym"]["type_name"] == "INTERVAL"
        assert iv_cols["iv_ym"]["type_interval_type"] == "YearMonth"
        assert iv_cols["iv_dt"]["type_name"] == "INTERVAL"
        assert iv_cols["iv_dt"]["type_interval_type"] == "DayTime"

        # Unsupported non-microsecond Timestamp(Second) inside a struct is rejected cleanly.
        bad_ts_struct = pa.struct([pa.field("ts_s", pa.timestamp("s"))])
        bad_ts_tbl = pa.table(
            {"s": pa.array([{"ts_s": datetime.datetime(2025, 1, 1)}], type=bad_ts_struct)},  # noqa: DTZ001
            schema=pa.schema([pa.field("s", bad_ts_struct)]),
        )
        bad_ts_dir = _write_arrow_file(tmp_path / "bad_ts_s", bad_ts_tbl)
        with pytest.raises(Exception, match=r"(?i)Timestamp\(Second.*not supported"):
            spark.read.format("arrow").load(str(bad_ts_dir)).write.format("parquet").option(
                "path", (unity_storage_root / database / "bad_ts_s").as_uri()
            ).saveAsTable(f"{database}.bad_ts_s")

        # Invalid SPARK::metadata::json (malformed JSON) is rejected cleanly.
        bad_meta_tbl = pa.table(
            {"x": pa.array([1], type=pa.int32())},
            schema=pa.schema([pa.field("x", pa.int32(), metadata={b"SPARK::metadata::json": b"{not-json"})]),
        )
        bad_dir = _write_arrow_file(tmp_path / "bad_meta", bad_meta_tbl)
        with pytest.raises(Exception, match=r"(?i)metadata|json|invalid"):
            spark.read.format("arrow").load(str(bad_dir)).write.format("parquet").option(
                "path", (unity_storage_root / database / "bad_meta_pq").as_uri()
            ).saveAsTable(f"{database}.bad_meta_pq")

        # Decimal precision >38 rejected on write.
        bad_dec_tbl = pa.table({"d": pa.array([Decimal("1.0")], type=pa.decimal256(40, 2))})
        bad_dec_dir = _write_arrow_file(tmp_path / "bad_dec", bad_dec_tbl)
        with pytest.raises(Exception, match=r"(?i)decimal|precision|unsupported"):
            spark.read.format("arrow").load(str(bad_dec_dir)).write.format("parquet").option(
                "path", (unity_storage_root / database / "bad_dec_pq").as_uri()
            ).saveAsTable(f"{database}.bad_dec_pq")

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
    finally:
        unity_fault_proxy.reset()


def test_all_17_delta_wire_types_and_alter_actions_on_delta_rest_api(
    spark: SparkSession,
    unity_fault_proxy: UnityFaultProxy,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    """All 17 Delta wire types serialize accurately on POST /delta/v1/.../tables and ALTER sends
    set-properties, remove-properties, and set-columns on POST /delta/v1/.../tables/{table}."""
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
    finally:
        unity_fault_proxy.reset()
