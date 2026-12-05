# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S105, S608

"""Docker-free default-PR-CI HTTP integration tests for Unity Catalog REST, OIDC,
Delta REST (`/delta/v1`) capability detection, legacy `/delta/preview/commits` fallback,
Arrow/Delta wire types, error/retry matrices, staging recovery, and Iceberg SigV4 redaction.
"""

from __future__ import annotations

import concurrent.futures
import datetime
import json
import time
import uuid
from decimal import Decimal
from email.utils import formatdate
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pytest
from pyarrow import ipc
from pyspark.sql import Row

from pysail.testing._dev.cloud_http_harness import CloudHttpHarness
from pysail.testing._dev.http_catalog_harness import (
    DEFAULT_UC_REQUIRED_PROPERTIES,
    DEFAULT_UC_REQUIRED_PROTOCOL,
    CatalogFaultRule,
    IcebergRestHttpHarness,
    UnityCatalogHttpHarness,
    uc_s3_credential,
)
from pysail.testing._dev.isolated_server import isolated_spark_connect_server
from pysail.testing.spark.session import spark_session_factory
from pysail.tests._dev.spark.catalog.unity_http._helpers import (
    future_ms,
    seed_s3_delta_v0,
    seed_s3_staged_commit,
)

if TYPE_CHECKING:
    from collections.abc import Generator
    from pathlib import Path

    from pyspark.sql import SparkSession

_AK = "ASIA-PROTO-UC"
_SK = "proto-uc-secret"
_TOK = "proto-uc-token"
_BEARER_SECRET = "SUPER-SECRET-UC-BEARER-TOKEN-999"


def _write_arrow_file(directory: Path, table: pa.Table, filename: str = "part0.arrow") -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / filename
    with pa.OSFile(str(target), "wb") as sink, ipc.new_file(sink, table.schema) as writer:
        writer.write_table(table)
    return directory


@pytest.fixture(scope="module")
def protocol_env() -> Generator[
    tuple[CloudHttpHarness, UnityCatalogHttpHarness, UnityCatalogHttpHarness, IcebergRestHttpHarness, str],
    None,
    None,
]:
    with CloudHttpHarness(strict_auth=False) as cloud:

        def _cred_resolver(
            _cat: str, _schema: str, _table: str, location: str, operation: str, _staging_id: str | None
        ) -> list[dict[str, Any]]:
            return [
                uc_s3_credential(
                    location,
                    _AK,
                    _SK,
                    session_token=_TOK,
                    endpoint=cloud.endpoint,
                    operation=operation,
                    expiration_time_ms=future_ms(),
                )
            ]

        with (
            UnityCatalogHttpHarness(
                warehouse="s3://uc-proto-bucket/v1",
                default_catalog="main",
                legacy_mode=False,
                credential_resolver=_cred_resolver,
            ) as uc_v1,
            UnityCatalogHttpHarness(
                warehouse="s3://uc-proto-bucket/legacy",
                default_catalog="legcat",
                legacy_mode=True,
                credential_resolver=_cred_resolver,
            ) as uc_legacy,
            IcebergRestHttpHarness(
                cloud,
                warehouse="s3://uc-proto-bucket/ice",
                prefix="sigv4",
            ) as ice_sigv4,
        ):
            catalog_list = (
                f'[{{name="sail", type="unity", uri="{uc_v1.api_uri}", default_catalog="main", '
                f'token="{_BEARER_SECRET}"}},'
                f'{{name="legacy", type="unity", uri="{uc_legacy.api_uri}", default_catalog="legcat"}},'
                f'{{name="sigv4_ice", type="iceberg-rest", uri="{ice_sigv4.uri}", '
                f'sigv4_enabled=true, signing_region="us-east-1", signing_name="execute-api"}}]'
            )
            with isolated_spark_connect_server(
                mode="local",
                envs={
                    "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                    "SAIL_CATALOG__LIST": catalog_list,
                    "UNITY_ALLOW_HTTP_URL": "true",
                    "AWS_ENDPOINT_URL": cloud.endpoint,
                    "AWS_ALLOW_HTTP": "true",
                    "AWS_REGION": "us-east-1",
                    "AWS_ACCESS_KEY_ID": _AK,
                    "AWS_SECRET_ACCESS_KEY": _SK,
                },
            ) as server:
                yield cloud, uc_v1, uc_legacy, ice_sigv4, server.remote


@pytest.fixture
def clean_proto(
    protocol_env: tuple[
        CloudHttpHarness, UnityCatalogHttpHarness, UnityCatalogHttpHarness, IcebergRestHttpHarness, str
    ],
) -> Generator[
    tuple[CloudHttpHarness, UnityCatalogHttpHarness, UnityCatalogHttpHarness, IcebergRestHttpHarness, SparkSession],
    None,
    None,
]:
    cloud, uc_v1, uc_legacy, ice_sigv4, remote = protocol_env
    cloud.reset(clear_objects=True)
    uc_v1.reset_state(keep_mode=True)
    uc_legacy.reset_state(keep_mode=True)
    ice_sigv4.reset_state(keep_config=True)
    with spark_session_factory(remote) as sessions:
        yield cloud, uc_v1, uc_legacy, ice_sigv4, sessions.create()


# ---------------------------------------------------------------------------
# 1. Arrow 31 types, Dictionary Decimal/Interval, Variant, Metadata & Wire Types
# ---------------------------------------------------------------------------


def test_arrow_types_and_dictionary_decimal_interval_to_unity_catalog(
    clean_proto: tuple[
        CloudHttpHarness, UnityCatalogHttpHarness, UnityCatalogHttpHarness, IcebergRestHttpHarness, SparkSession
    ],
    tmp_path: Path,
) -> None:
    """All supported Arrow data types (including non-Spark unsigned/large/view/fixed/decimal/duration/interval,
    Dictionary-wrapped Decimal & Interval, raw ARROW:extension:name variant, and SPARK::metadata::json)
    convert cleanly to Unity Catalog ColumnInfo and Delta wire types, while invalid metadata & out-of-range
    decimals are rejected."""
    _, uc_v1, uc_legacy, _, spark = clean_proto
    uc_v1.put_schema("arrow_db")
    uc_legacy.put_schema("arrow_db", catalog="legcat")

    # 1a. Supported Arrow types + Dictionary-wrapped Decimal/Interval + raw ARROW:extension:name variant +
    # top-level vs nested SPARK::metadata::json written via Parquet external UC table (exercises POST /tables).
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
    # Build minimal valid Arrow table with all Arrow types supported by Parquet + UC conversion.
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
    out_loc = "s3://uc-proto-bucket/v1/ext_arrow_pq"
    spark.read.format("arrow").load(str(src_dir)).write.format("parquet").option("path", out_loc).saveAsTable(
        "arrow_db.ext_arrow_pq"
    )
    reqs = uc_v1.legacy_create_requests()
    assert reqs
    cols_by_name = {c["name"]: c for c in reqs[-1]["columns"]}
    assert cols_by_name["dec_dict"]["type_name"] == "DECIMAL"
    assert cols_by_name["dec_dict"]["type_precision"] == 10
    assert cols_by_name["dec_dict"]["type_scale"] == 2
    assert cols_by_name["dur_dict"]["type_interval_type"] == "DayTime"
    assert cols_by_name["raw_variant"]["type_name"] == "VARIANT"
    b_json = json.loads(cols_by_name["b"]["type_json"])
    assert b_json["metadata"].get("custom_k") == "custom_v"
    nested_json = json.loads(cols_by_name["nested"]["type_json"])
    assert nested_json["metadata"] == {}  # nested field metadata does not bleed onto parent column!

    # Verify YearMonth and DayTime SQL intervals map to UC INTERVAL columns directly,
    # and unsupported non-microsecond Timestamp(Second) inside a struct is rejected cleanly!
    spark.sql(
        """
        CREATE TABLE arrow_db.ext_intervals (iv_ym INTERVAL YEAR TO MONTH, iv_dt INTERVAL DAY TO SECOND)
        USING parquet
        LOCATION 's3://uc-proto-bucket/v1/ext_intervals'
        """
    )
    iv_cols = {c["name"]: c for c in uc_v1.legacy_create_requests()[-1]["columns"]}
    assert iv_cols["iv_ym"]["type_name"] == "INTERVAL"
    assert iv_cols["iv_ym"]["type_interval_type"] == "YearMonth"
    assert iv_cols["iv_dt"]["type_name"] == "INTERVAL"
    assert iv_cols["iv_dt"]["type_interval_type"] == "DayTime"

    bad_ts_struct = pa.struct([pa.field("ts_s", pa.timestamp("s"))])
    bad_ts_tbl = pa.table(
        {"s": pa.array([{"ts_s": datetime.datetime(2025, 1, 1)}], type=bad_ts_struct)},  # noqa: DTZ001
        schema=pa.schema([pa.field("s", bad_ts_struct)]),
    )
    bad_ts_dir = _write_arrow_file(tmp_path / "bad_ts_s", bad_ts_tbl)
    with pytest.raises(Exception, match=r"(?i)Timestamp\(Second.*not supported"):
        spark.read.format("arrow").load(str(bad_ts_dir)).write.format("parquet").option(
            "path", "s3://uc-proto-bucket/v1/bad_ts_s"
        ).saveAsTable("arrow_db.bad_ts_s")

    # 1b. Same Arrow VARIANT written on legacy server (no /delta/v1) encodes variant as STRUCT, not VARIANT.
    spark.read.format("arrow").load(str(src_dir)).select("i32", "raw_variant").write.format("parquet").option(
        "path", "s3://uc-proto-bucket/legacy/ext_var_legacy"
    ).saveAsTable("legacy.arrow_db.ext_var_legacy")
    leg_cols = {c["name"]: c for c in uc_legacy.legacy_create_requests()[-1]["columns"]}
    assert leg_cols["raw_variant"]["type_name"] == "STRUCT"

    # 1c. Invalid SPARK::metadata::json (malformed JSON / non-object) rejected on both UC & Delta REST!
    bad_meta_tbl = pa.table(
        {"x": pa.array([1], type=pa.int32())},
        schema=pa.schema([pa.field("x", pa.int32(), metadata={b"SPARK::metadata::json": b"{not-json"})]),
    )
    bad_dir = _write_arrow_file(tmp_path / "bad_meta", bad_meta_tbl)
    with pytest.raises(Exception, match=r"(?i)metadata|json|invalid"):
        spark.read.format("arrow").load(str(bad_dir)).write.format("parquet").option(
            "path", "s3://uc-proto-bucket/v1/bad_meta_pq"
        ).saveAsTable("arrow_db.bad_meta_pq")

    # 1d. Decimal bounds validation on read & write (precision > 38 rejected).
    bad_dec_tbl = pa.table({"d": pa.array([Decimal("1.0")], type=pa.decimal256(40, 2))})
    bad_dec_dir = _write_arrow_file(tmp_path / "bad_dec", bad_dec_tbl)
    with pytest.raises(Exception, match=r"(?i)decimal|precision|unsupported"):
        spark.read.format("arrow").load(str(bad_dec_dir)).write.format("parquet").option(
            "path", "s3://uc-proto-bucket/v1/bad_dec_pq"
        ).saveAsTable("arrow_db.bad_dec_pq")

    uc_v1.put_table(
        "arrow_db",
        "bad_dec_read",
        table_type="EXTERNAL",
        data_source_format="PARQUET",
        storage_location="s3://uc-proto-bucket/v1/bad_dec_read",
        columns=[
            {
                "name": "d",
                "type_name": "DECIMAL",
                "type_text": "decimal(40,2)",
                "type_precision": 40,
                "type_scale": 2,
                "type_json": '{"name":"d","type":"decimal(40,2)","nullable":true,"metadata":{}}',
                "position": 0,
                "nullable": True,
            }
        ],
    )
    with pytest.raises(Exception, match=r"(?i)decimal|precision"):
        spark.sql("SELECT * FROM arrow_db.bad_dec_read").collect()

    # 1e. All 17 Delta wire types verified on POST /delta/v1/.../tables AND schema-change POST /tables/{t}!
    spark.sql(
        """
        CREATE TABLE arrow_db.all_delta_types (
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
    create_req = next(r for r in uc_v1.delta_create_requests() if r["name"] == "all_delta_types")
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

    # ALTER TABLE triggers POST /delta/v1/.../tables/{t} with set-columns, set-properties, remove-properties,
    # set-table-comment!
    spark.sql("ALTER TABLE arrow_db.all_delta_types SET TBLPROPERTIES ('custom.p' = 'v1')")
    spark.sql("ALTER TABLE arrow_db.all_delta_types UNSET TBLPROPERTIES ('custom.p')")
    spark.sql("ALTER TABLE arrow_db.all_delta_types ADD COLUMNS (c_extra INT COMMENT 'added')")
    upd_actions = [u["action"] for req in uc_v1.delta_update_requests() for u in req.get("updates", [])]
    assert "set-properties" in upd_actions
    assert "remove-properties" in upd_actions
    assert "set-columns" in upd_actions


# ---------------------------------------------------------------------------
# 2. Delta REST `/delta/v1` Probing, Single-Flight Coalescing, TCP Drops & Legacy
# ---------------------------------------------------------------------------


def test_delta_v1_single_flight_config_and_probe_behaviors(
    clean_proto: tuple[
        CloudHttpHarness, UnityCatalogHttpHarness, UnityCatalogHttpHarness, IcebergRestHttpHarness, SparkSession
    ],
) -> None:
    """Single-flight `/delta/v1/config` coalescing, missing catalog non-caching, refused config
    with `load_table` reuse, pre-header & mid-body TCP drop retries, and fallback probe retries."""
    cloud, uc_v1, _, _, spark = clean_proto

    # 2a. Single-flight coalescing: 8 concurrent queries on a brand-new catalog with 50ms-delayed /config -> 1 hit!
    sf_cat = f"sfcat_{uuid.uuid4().hex[:6]}"
    sf_loc = f"s3://uc-proto-bucket/v1/{sf_cat}/t1"
    tid = str(uuid.uuid4())
    seed_s3_delta_v0(
        cloud,
        sf_loc,
        catalog_managed=True,
        table_id=tid,
        initial_rows={"id": [1], "val": ["ok"]},
        data_schema=pa.schema([("id", pa.int32()), ("val", pa.string())]),
    )
    uc_v1.put_table(
        "db",
        "t1",
        catalog=sf_cat,
        table_id=tid,
        table_type="MANAGED",
        data_source_format="DELTA",
        storage_location=sf_loc,
        properties={"delta.feature.catalogManaged": "supported", "delta.enableInCommitTimestamps": "true"},
        latest_table_version=0,
    )
    uc_v1.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.path.endswith("/delta/v1/config") and sf_cat in r.query,
            delay_seconds=0.08,
            continue_normal=True,
            remaining=None,
        )
    )
    uc_v1.clear_requests()

    def _run_one() -> list[Row]:
        return spark.sql(f"SELECT id, val FROM {sf_cat}.db.t1").collect()

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(lambda _: _run_one(), range(8)))
    assert all(r == [Row(id=1, val="ok")] for r in results)
    config_hits = [r for r in uc_v1.requests() if r.path.endswith("/delta/v1/config") and sf_cat in r.query]
    assert len(config_hits) == 1, f"expected single-flight /delta/v1/config hit == 1, got {len(config_hits)}"

    # 2b. Missing catalog 404 NoSuchCatalogException is NOT cached; adding catalog afterward succeeds.
    missing_cat = f"misscat_{uuid.uuid4().hex[:6]}"
    uc_v1.put_table(
        "db",
        "t1",
        catalog=missing_cat,
        table_type="MANAGED",
        data_source_format="DELTA",
        storage_location=f"s3://uc-proto-bucket/v1/{missing_cat}/t1",
        properties={"delta.feature.catalogManaged": "supported"},
    )
    uc_v1.remove_catalog(missing_cat)
    with pytest.raises(Exception, match=r"(?i)not found|catalog"):
        spark.sql(f"SELECT * FROM {missing_cat}.db.t1").collect()
    # Now add the catalog & seed storage -> succeeds on next query (proves 404 wasn't cached as Preview!).
    uc_v1.add_catalog(missing_cat)
    seed_s3_delta_v0(
        cloud,
        f"s3://uc-proto-bucket/v1/{missing_cat}/t1",
        catalog_managed=True,
        table_id=uc_v1.get_table_entry("db", "t1", catalog=missing_cat).table_id,  # type: ignore[union-attr]
        initial_rows={"id": [2], "val": ["found"]},
        data_schema=pa.schema([("id", pa.int32()), ("val", pa.string())]),
    )
    assert spark.sql(f"SELECT id, val FROM {missing_cat}.db.t1").collect() == [Row(id=2, val="found")]

    # 2c. Refused /delta/v1/config (403) + 200 load_table reuses probed response (1 load_table hit) & caches V1.
    refuse_cat = f"refcat_{uuid.uuid4().hex[:6]}"
    refuse_loc = f"s3://uc-proto-bucket/v1/{refuse_cat}/t1"
    rtid = str(uuid.uuid4())
    seed_s3_delta_v0(
        cloud,
        refuse_loc,
        catalog_managed=True,
        table_id=rtid,
        initial_rows={"id": [3], "val": ["reused"]},
        data_schema=pa.schema([("id", pa.int32()), ("val", pa.string())]),
    )
    uc_v1.put_table(
        "db",
        "t1",
        catalog=refuse_cat,
        table_id=rtid,
        table_type="MANAGED",
        data_source_format="DELTA",
        storage_location=refuse_loc,
        properties={"delta.feature.catalogManaged": "supported", "delta.enableInCommitTimestamps": "true"},
        latest_table_version=0,
    )
    uc_v1.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.path.endswith("/delta/v1/config") and refuse_cat in r.query,
            status=403,
            body={"error": {"type": "ForbiddenException", "message": "config denied"}},
            remaining=1,
        )
    )
    # Also inject 1 transient 503 on fallback load_table probe to prove fallback probe retries 503!
    uc_v1.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.method == "GET" and f"/delta/v1/catalogs/{refuse_cat}/schemas/db/tables/t1" in r.path,
            status=503,
            body={"error": {"type": "ServiceUnavailableException", "message": "transient"}},
            remaining=1,
        )
    )
    uc_v1.clear_requests()
    assert spark.sql(f"SELECT id, val FROM {refuse_cat}.db.t1").collect() == [Row(id=3, val="reused")]
    load_reqs = [
        r
        for r in uc_v1.requests()
        if r.method == "GET" and f"/delta/v1/catalogs/{refuse_cat}/schemas/db/tables/t1" in r.path
    ]
    # Fallback probe retried the transient 503 -> 200 and cached V1.
    assert load_reqs[0].status == 503
    assert load_reqs[1].status == 200
    # Second query uses cached V1 (0 /delta/v1/config requests!).
    uc_v1.clear_requests()
    assert spark.sql(f"SELECT count(*) AS c FROM {refuse_cat}.db.t1").collect() == [Row(c=1)]
    assert not [r for r in uc_v1.requests() if r.path.endswith("/delta/v1/config") and refuse_cat in r.query]

    # When resolve_delta_catalog_state probes load_table directly (no prior credentials call, e.g. ALTER ADD CONSTRAINT),
    # the probed 200 response is reused with ZERO duplicate load_table requests (`[503, 200]`)!
    reuse_cat = f"reusecat_{uuid.uuid4().hex[:6]}"
    uc_v1.put_table(
        "db",
        "t1",
        catalog=reuse_cat,
        table_type="MANAGED",
        data_source_format="DELTA",
        storage_location=f"s3://uc-proto-bucket/v1/{reuse_cat}/t1",
        properties={"delta.feature.catalogManaged": "supported", "delta.enableInCommitTimestamps": "true"},
        latest_table_version=0,
    )
    uc_v1.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.path.endswith("/delta/v1/config") and reuse_cat in r.query,
            status=403,
            body={"error": {"type": "ForbiddenException", "message": "config denied"}},
            remaining=1,
        )
    )
    uc_v1.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.method == "GET" and f"/delta/v1/catalogs/{reuse_cat}/schemas/db/tables/t1" in r.path,
            status=503,
            body={"error": {"type": "ServiceUnavailableException", "message": "transient"}},
            remaining=1,
        )
    )
    uc_v1.clear_requests()
    with pytest.raises(Exception, match=r"(?i)catalog-managed|constraint|not supported"):
        spark.sql(f"ALTER TABLE {reuse_cat}.db.t1 ADD CONSTRAINT pos CHECK (id > 0)")
    reuse_load_reqs = [
        r
        for r in uc_v1.requests()
        if r.method == "GET" and f"/delta/v1/catalogs/{reuse_cat}/schemas/db/tables/t1" in r.path
    ]
    assert [r.status for r in reuse_load_reqs] == [503, 200]

    # 2d. Pre-header TCP drop AND mid-body TCP drop on load_table are retried transparently!
    uc_v1.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.method == "GET" and f"/delta/v1/catalogs/{refuse_cat}/schemas/db/tables/t1" in r.path,
            close_connection=True,
            remaining=1,
        )
    )
    uc_v1.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.method == "GET" and f"/delta/v1/catalogs/{refuse_cat}/schemas/db/tables/t1" in r.path,
            status=200,
            partial_body=b'{"metadata":{"table-uuid":"trun',
            declared_content_length=512,
            remaining=1,
        )
    )
    assert spark.sql(f"SELECT id, val FROM {refuse_cat}.db.t1").collect() == [Row(id=3, val="reused")]

    # 2e. Any 200 /delta/v1/config body (even minimal empty JSON `{}`) enables V1.
    any200_cat = f"any200_{uuid.uuid4().hex[:6]}"
    any200_loc = f"s3://uc-proto-bucket/v1/{any200_cat}/t1"
    atid = str(uuid.uuid4())
    seed_s3_delta_v0(
        cloud,
        any200_loc,
        catalog_managed=True,
        table_id=atid,
        initial_rows={"id": [4], "val": ["any200"]},
        data_schema=pa.schema([("id", pa.int32()), ("val", pa.string())]),
    )
    uc_v1.put_table(
        "db",
        "t1",
        catalog=any200_cat,
        table_id=atid,
        table_type="MANAGED",
        data_source_format="DELTA",
        storage_location=any200_loc,
        properties={"delta.feature.catalogManaged": "supported", "delta.enableInCommitTimestamps": "true"},
        latest_table_version=0,
    )
    uc_v1.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.path.endswith("/delta/v1/config") and any200_cat in r.query,
            status=200,
            body={"unexpected_field": True},
            remaining=1,
        )
    )
    assert spark.sql(f"SELECT id, val FROM {any200_cat}.db.t1").collect() == [Row(id=4, val="any200")]

    # 2f. Confirmed V1 surfaces 400/404/501 on load_table, while 400 UnsupportedTableFormatException falls back!
    uc_v1.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.method == "GET" and f"/delta/v1/catalogs/{any200_cat}/schemas/db/tables/t1" in r.path,
            status=501,
            body={"error": {"type": "NotImplementedException", "message": "not impl"}},
            remaining=1,
        )
    )
    with pytest.raises(Exception, match=r"(?i)501|not impl|load Delta table"):
        spark.sql(f"SELECT * FROM {any200_cat}.db.t1").collect()

    uc_v1.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.method == "GET" and f"/delta/v1/catalogs/{any200_cat}/schemas/db/tables/t1" in r.path,
            status=400,
            body={"error": {"type": "UnsupportedTableFormatException", "message": "not delta api"}},
            remaining=1,
        )
    )
    assert spark.sql(f"SELECT id, val FROM {any200_cat}.db.t1").collect() == [Row(id=4, val="any200")]


def test_legacy_preview_api_fallback_payloads_and_retries(
    clean_proto: tuple[
        CloudHttpHarness, UnityCatalogHttpHarness, UnityCatalogHttpHarness, IcebergRestHttpHarness, SparkSession
    ],
) -> None:
    """Legacy servers (404 on /delta/v1/config & load_table) cache Preview API, retry transient 503
    on GET /delta/preview/commits, serialize full legacy commit metadata payloads, and reject VARIANT
    commits cleanly."""
    _, _, uc_legacy, _, spark = clean_proto
    uc_legacy.put_schema("legdb", catalog="legcat")

    # 1. Create a managed Delta table with primitives, decimal, nested struct/array/map, comment,
    # partition, and property on the legacy catalog -> uses legacy /staging-tables + /tables + /delta/preview/commits.
    spark.sql(
        """
        CREATE TABLE legacy.legdb.leg_tbl (
            id INT COMMENT 'pk',
            amt DECIMAL(10, 2),
            nested STRUCT<k: STRING, arr: ARRAY<INT>, mp: MAP<STRING, BIGINT>>,
            p STRING
        )
        USING delta
        PARTITIONED BY (p)
        COMMENT 'legacy table comment'
        TBLPROPERTIES ('custom.leg' = 'yes')
        """
    )
    spark.sql(
        """
        INSERT INTO legacy.legdb.leg_tbl
        SELECT 1, CAST(12.34 AS DECIMAL(10, 2)), named_struct('k', 'a', 'arr', array(1, 2), 'mp', map('m', 9L)), 'p1'
        """
    )
    # Trigger metadata change on legacy commit so POST /delta/preview/commits includes `metadata` payload!
    spark.sql("ALTER TABLE legacy.legdb.leg_tbl SET TBLPROPERTIES ('custom.leg2' = 'v2')")
    commits = uc_legacy.legacy_commit_requests()
    assert commits, "expected POST /delta/preview/commits requests"
    meta_commits = [c for c in commits if c.get("metadata") is not None]
    assert meta_commits, f"expected metadata in legacy commit payload: {commits}"
    meta_payload = meta_commits[-1]["metadata"]
    assert meta_payload["properties"]["properties"].get("custom.leg2") == "v2"

    # 2. Transient 503 on GET /delta/preview/commits is retried transparently!
    uc_legacy.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.method == "GET" and r.path.endswith("/delta/preview/commits"),
            status=503,
            body={"error_code": "TEMPORARILY_UNAVAILABLE", "message": "retry me"},
            remaining=1,
        )
    )
    rows = spark.sql("SELECT id, CAST(amt AS STRING) AS a, nested.k AS k, p FROM legacy.legdb.leg_tbl").collect()
    assert rows == [Row(id=1, a="12.34", k="a", p="p1")]

    # 3. Legacy Preview API is cached (no repeat /delta/v1/config calls on subsequent queries).
    uc_legacy.clear_requests()
    assert spark.sql("SELECT count(*) AS c FROM legacy.legdb.leg_tbl").collect() == [Row(c=1)]
    assert not [r for r in uc_legacy.requests() if "/delta/v1/" in r.path]

    # 4. VARIANT / ARRAY<VARIANT> metadata commit on legacy Preview API is rejected cleanly by legacy_commit_metadata.
    spark.sql("CREATE TABLE legacy.legdb.leg_var (id INT) USING delta")
    with pytest.raises(Exception, match=r"(?i)variant|not supported|metadata"):
        spark.sql("CREATE OR REPLACE TABLE legacy.legdb.leg_var (id INT, v VARIANT) USING delta")
    with pytest.raises(Exception, match=r"(?i)variant|not supported|metadata"):
        spark.sql("CREATE OR REPLACE TABLE legacy.legdb.leg_var (id INT, va ARRAY<VARIANT>) USING delta")

    # 5. Legacy CREATE TABLE IF NOT EXISTS concurrent AlreadyExists race on /staging-tables recovers cleanly!
    race_loc = "s3://uc-proto-bucket/legacy/race_tbl"
    cloud, _, _, _, _ = clean_proto

    def _seed_race_tbl(_srv: Any, _req: Any) -> None:
        seed_s3_delta_v0(
            cloud,
            race_loc,
            catalog_managed=True,
            fields=[{"name": "id", "type": "integer", "nullable": True, "metadata": {}}],
        )
        uc_legacy.put_table(
            "legdb",
            "race_tbl",
            catalog="legcat",
            table_type="MANAGED",
            data_source_format="DELTA",
            storage_location=race_loc,
            properties={"delta.feature.catalogManaged": "supported", "delta.enableInCommitTimestamps": "true"},
            columns=[
                {
                    "name": "id",
                    "type_name": "INT",
                    "type_text": "int",
                    "type_json": '{"name":"id","type":"integer","nullable":true,"metadata":{}}',
                    "position": 0,
                    "nullable": True,
                }
            ],
        )

    uc_legacy.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.method == "POST" and r.path.endswith("/staging-tables"),
            status=409,
            body={"error_code": "TABLE_ALREADY_EXISTS", "message": "created concurrently"},
            remaining=1,
            on_match=_seed_race_tbl,
        )
    )
    spark.sql("CREATE TABLE IF NOT EXISTS legacy.legdb.race_tbl (id INT) USING delta")


# ---------------------------------------------------------------------------
# 3. Pagination Loop Guard, >4096B Error & Secret Redaction, Commit Errors, Staging Recovery
# ---------------------------------------------------------------------------


def test_pagination_loop_guard_large_404_bearer_redaction_and_commit_errors(
    clean_proto: tuple[
        CloudHttpHarness, UnityCatalogHttpHarness, UnityCatalogHttpHarness, IcebergRestHttpHarness, SparkSession
    ],
) -> None:
    """Repeated page tokens stop with error; >4096B 404 body never leaks bearer token;
    table-uuid mismatch / invalid latest-table-version / missing latest-table-version handled;
    commit error matrix (400/401/403/404/429 Retry-After delta-seconds & HTTP-date/501) verified."""
    cloud, uc_v1, _, _, spark = clean_proto
    uc_v1.put_schema("errdb")

    # 3a. Repeated next_page_token fails cleanly instead of looping infinitely.
    uc_v1.set_schema_pages(
        "main",
        [
            ([{"name": "errdb", "catalog_name": "main"}], "p1"),
            ([{"name": "errdb2", "catalog_name": "main"}], "p1"),  # repeated token!
        ],
    )
    with pytest.raises(Exception, match=r"(?i)page token again|failed to list schemas"):
        spark.sql("SHOW SCHEMAS").collect()
    uc_v1.set_schema_pages("main", [])

    uc_v1.set_table_pages(
        "main",
        "errdb",
        [
            ([], "p1"),
            ([], "p1"),
        ],
    )
    with pytest.raises(Exception, match=r"(?i)page token again|failed to list tables"):
        spark.sql("SHOW TABLES IN errdb").collect()
    uc_v1.set_table_pages("main", "errdb", [])

    # 3b. >4096B 404 error body does not fail unexpectedly and never leaks bearer token!
    big_body = "x" * 6000
    uc_v1.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.method == "GET" and "/tables/main.errdb.big404" in r.path,
            status=404,
            body={"error_code": "TABLE_DOES_NOT_EXIST", "message": big_body},
            remaining=1,
        )
    )
    with pytest.raises(Exception, match=r"(?i)not found|404|big404") as exc_404:
        spark.sql("SELECT * FROM errdb.big404").collect()
    assert _BEARER_SECRET not in str(exc_404.value)

    # 3c. table-uuid mismatch, invalid latest-table-version (-2), and omitted latest-table-version.
    loc_bad = "s3://uc-proto-bucket/v1/errdb/bad_meta"
    tid_bad = str(uuid.uuid4())
    seed_s3_delta_v0(
        cloud,
        loc_bad,
        catalog_managed=True,
        table_id=tid_bad,
        initial_rows={"id": [1], "val": ["ok"]},
        data_schema=pa.schema([("id", pa.int32()), ("val", pa.string())]),
    )
    uc_v1.put_table(
        "errdb",
        "uuid_mismatch",
        table_id=tid_bad,
        storage_location=loc_bad,
        properties={"delta.feature.catalogManaged": "supported", "delta.enableInCommitTimestamps": "true"},
        delta_table_uuid_override=str(uuid.uuid4()),
    )
    with pytest.raises(Exception, match=r"(?i)table id mismatch"):
        spark.sql("SELECT * FROM errdb.uuid_mismatch").collect()

    uc_v1.put_table(
        "errdb",
        "invalid_ver",
        table_id=tid_bad,
        storage_location=loc_bad,
        properties={"delta.feature.catalogManaged": "supported", "delta.enableInCommitTimestamps": "true"},
        latest_table_version=-2,
    )
    with pytest.raises(Exception, match=r"(?i)invalid latest table version"):
        spark.sql("SELECT * FROM errdb.invalid_ver").collect()

    # Omitted latest-table-version defaults to max commit version when commits exist!
    f1, s1, t1, _ = seed_s3_staged_commit(
        cloud,
        loc_bad,
        1,
        rows={"id": [2], "val": ["v1"]},
        data_schema=pa.schema([("id", pa.int32()), ("val", pa.string())]),
    )
    uc_v1.put_table(
        "errdb",
        "omit_ver",
        table_id=tid_bad,
        storage_location=loc_bad,
        properties={"delta.feature.catalogManaged": "supported", "delta.enableInCommitTimestamps": "true"},
        omit_latest_table_version=True,
    )
    uc_v1.add_ratified_commit("errdb", "omit_ver", version=1, file_name=f1, file_size=s1, timestamp=t1)
    assert spark.sql("SELECT id, val FROM errdb.omit_ver ORDER BY id").collect() == [
        Row(id=1, val="ok"),
        Row(id=2, val="v1"),
    ]

    # 3d. Commit error matrix (400, 401, 403, 404, 501) + 429 Retry-After (delta-seconds & HTTP-date)!
    spark.sql("CREATE TABLE errdb.commit_err (id INT) USING delta")
    for status, err_type in [
        (400, "BadRequestException"),
        (401, "UnauthorizedException"),
        (403, "ForbiddenException"),
        (404, "NoSuchTableException"),
        (501, "NotImplementedException"),
    ]:
        uc_v1.add_fault(
            CatalogFaultRule(
                predicate=lambda r: r.method == "POST" and r.path.endswith("/tables/commit_err"),
                status=status,
                body={"error": {"type": err_type, "message": f"commit failed {status}"}},
                remaining=1,
            )
        )
        with pytest.raises(
            Exception, match=r"(?i)commit failed|unauthorized|forbidden|not found|not supported|error"
        ) as exc:
            spark.sql("INSERT INTO errdb.commit_err VALUES (1)")
        assert _BEARER_SECRET not in str(exc.value)

    # 429 with delta-seconds Retry-After: 1 -> sleeps ~1s and retries successfully!
    uc_v1.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.method == "POST" and r.path.endswith("/tables/commit_err"),
            status=429,
            headers={"Retry-After": "1"},
            body={"error": {"type": "TooManyRequestsException", "message": "slow down"}},
            remaining=1,
        )
    )
    t0 = time.monotonic()
    spark.sql("INSERT INTO errdb.commit_err VALUES (10)")
    assert time.monotonic() - t0 >= 0.75

    # 429 with HTTP-date Retry-After (~1s ahead) -> parses HTTP-date and retries cleanly!
    http_date = formatdate(time.time() + 1.0, usegmt=True)
    uc_v1.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.method == "POST" and r.path.endswith("/tables/commit_err"),
            status=429,
            headers={"Retry-After": http_date},
            body={"error": {"type": "TooManyRequestsException", "message": "slow down date"}},
            remaining=1,
        )
    )
    spark.sql("INSERT INTO errdb.commit_err VALUES (20)")
    assert spark.sql("SELECT id FROM errdb.commit_err ORDER BY id").collect() == [Row(id=10), Row(id=20)]


def test_staging_errors_redaction_recovery_required_protocol_and_non_cm_replace(
    clean_proto: tuple[
        CloudHttpHarness, UnityCatalogHttpHarness, UnityCatalogHttpHarness, IcebergRestHttpHarness, SparkSession
    ],
) -> None:
    """Staging secret redaction, CREATE TABLE 500 recovery (with transient 503 on load_table),
    IF NOT EXISTS skipping preemptive GET, invalid/unsupported required-protocol rejection,
    required-properties enforcement, and non-catalog-managed managed UC table REPLACE."""
    cloud, uc_v1, _, _, spark = clean_proto
    uc_v1.put_schema("stgdb")

    # 4a. Malformed 200 staging response containing secret canary MUST NOT leak the canary!
    canary = "STAGING-CRED-CANARY-SECRET-XYZ"
    uc_v1.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.method == "POST" and r.path.endswith("/staging-tables"),
            status=200,
            body=f'{{"not_valid_staging": "{canary}"}}'.encode(),
            remaining=1,
        )
    )
    with pytest.raises(Exception, match=r"(?i)invalid|staging|response|error") as exc_stg:
        spark.sql("CREATE TABLE stgdb.bad_stg (id INT) USING delta")
    assert canary not in str(exc_stg.value)

    # 4b. CREATE TABLE POST /delta/v1/.../tables returns 500 AFTER server created the table,
    # AND first recovery GET load_table returns transient 503 -> Sail retries load_table, matches table-uuid, succeeds!
    uc_v1.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.method == "POST" and r.path.endswith("/schemas/stgdb/tables"),
            status=500,
            body={"error": {"type": "InternalError", "message": "transient after create"}},
            route_then_fault=True,
            remaining=1,
        )
    )
    uc_v1.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.method == "GET" and r.path.endswith("/schemas/stgdb/tables/rec_tbl"),
            status=503,
            body={"error": {"type": "ServiceUnavailable", "message": "retry load"}},
            remaining=1,
        )
    )
    spark.sql("CREATE TABLE stgdb.rec_tbl (id INT) USING delta")
    spark.sql("INSERT INTO stgdb.rec_tbl VALUES (7)")
    assert spark.sql("SELECT id FROM stgdb.rec_tbl").collect() == [Row(id=7)]

    # 4c. CREATE TABLE IF NOT EXISTS on V1 does not issue any extra GET /tables after POST /staging-tables
    # (and when POST /delta/v1/.../tables races with 409 AlreadyExistsException, falls back to GET /tables)!
    uc_v1.clear_requests()
    spark.sql("CREATE TABLE IF NOT EXISTS stgdb.no_preempt (id INT) USING delta")
    reqs = uc_v1.requests()
    post_stage_idx = next(i for i, r in enumerate(reqs) if r.method == "POST" and r.path.endswith("/staging-tables"))
    post_stage_gets = [
        r for r in reqs[post_stage_idx:] if r.method == "GET" and "/tables/main.stgdb.no_preempt" in r.path
    ]
    assert not post_stage_gets, f"unexpected redundant GET /tables after staging: {post_stage_gets}"

    uc_v1.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.method == "POST"
            and r.path.endswith("/schemas/stgdb/tables")
            and (r.json_body or {}).get("name") == "v1_race",
            status=409,
            body={"error": {"type": "AlreadyExistsException", "message": "created concurrently"}},
            remaining=1,
            on_match=lambda _srv, _req: uc_v1.put_table(
                "stgdb",
                "v1_race",
                table_type="MANAGED",
                data_source_format="DELTA",
                storage_location="s3://uc-proto-bucket/v1/stgdb/v1_race",
                properties={"delta.feature.catalogManaged": "supported"},
            ),
        )
    )
    uc_v1.clear_requests()
    spark.sql("CREATE TABLE IF NOT EXISTS stgdb.v1_race (id INT) USING delta")
    race_reqs = uc_v1.requests()
    post_create_idx = next(
        i for i, r in enumerate(race_reqs) if r.method == "POST" and r.path.endswith("/schemas/stgdb/tables")
    )
    assert any(
        r.method == "GET" and "/tables/main.stgdb.v1_race" in r.path for r in race_reqs[post_create_idx + 1 :]
    ), f"expected fallback GET /tables after 409 race, got {race_reqs}"

    # 4d. Invalid required-protocol and unsupported required-features are rejected cleanly!
    try:
        uc_v1.required_protocol = {"min-reader-version": 99, "min-writer-version": 99}
        with pytest.raises(Exception, match=r"(?i)protocol|version|unsupported|invalid"):
            spark.sql("CREATE TABLE stgdb.bad_proto (id INT) USING delta")

        uc_v1.required_protocol = {
            "min-reader-version": 3,
            "min-writer-version": 7,
            "reader-features": ["unsupportedFutureReaderFeature"],
            "writer-features": ["unsupportedFutureWriterFeature"],
        }
        with pytest.raises(Exception, match=r"(?i)unsupportedFuture|feature|unsupported"):
            spark.sql("CREATE TABLE stgdb.bad_feat (id INT) USING delta")

        # Required properties conflict rejected when caller tries to override server-required value!
        uc_v1.required_protocol = dict(DEFAULT_UC_REQUIRED_PROTOCOL)
        uc_v1.required_properties = {**DEFAULT_UC_REQUIRED_PROPERTIES, "delta.appendOnly": "true"}
        with pytest.raises(Exception, match=r"(?i)required|appendOnly|conflict"):
            spark.sql(
                "CREATE TABLE stgdb.bad_req_prop (id INT) USING delta TBLPROPERTIES ('delta.appendOnly' = 'false')"
            )
    finally:
        uc_v1.required_protocol = dict(DEFAULT_UC_REQUIRED_PROTOCOL)
        uc_v1.required_properties = dict(DEFAULT_UC_REQUIRED_PROPERTIES)

    # 4e. Non-catalog-managed managed UC table REPLACE (delta.feature.catalogManaged absent on V1 load_table):
    # preserves managed lifecycle, allows compatible schema/partition replace, rejects schema/partition drift,
    # and handles GEOGRAPHY columns gracefully via log schema!
    ncm_loc = "s3://uc-proto-bucket/v1/stgdb/ncm_tbl"
    ncm_tid = str(uuid.uuid4())
    seed_s3_delta_v0(
        cloud,
        ncm_loc,
        catalog_managed=False,
        table_id=ncm_tid,
        fields=[
            {"name": "id", "type": "integer", "nullable": True, "metadata": {}},
            {"name": "p", "type": "string", "nullable": True, "metadata": {}},
        ],
        partition_columns=["p"],
        initial_rows={"id": [1], "p": ["a"]},
        data_schema=pa.schema([("id", pa.int32()), ("p", pa.string())]),
    )
    uc_v1.put_table(
        "stgdb",
        "ncm_tbl",
        table_id=ncm_tid,
        table_type="MANAGED",
        data_source_format="DELTA",
        storage_location=ncm_loc,
        partition_columns=["p"],
        properties={},  # No delta.feature.catalogManaged -> DeltaCatalogManaged::No!
        columns=[
            {
                "name": "id",
                "type_name": "INT",
                "type_text": "int",
                "type_json": '{"name":"id","type":"integer","nullable":true,"metadata":{}}',
                "position": 0,
                "nullable": True,
            },
            {
                "name": "p",
                "type_name": "STRING",
                "type_text": "string",
                "type_json": '{"name":"p","type":"string","nullable":true,"metadata":{}}',
                "position": 1,
                "nullable": True,
                "partition_index": 0,
            },
        ],
    )
    # Schema drift on non-CM managed UC table is rejected (cannot change UC metadata without ratified commits).
    with pytest.raises(Exception, match=r"(?i)schema|replace|not supported|catalog-managed"):
        spark.sql("CREATE OR REPLACE TABLE stgdb.ncm_tbl (id INT, extra STRING) USING delta PARTITIONED BY (p)")
    # Partition drift on non-CM managed UC table is rejected.
    with pytest.raises(Exception, match=r"(?i)partition|replace|not supported"):
        spark.sql("CREATE OR REPLACE TABLE stgdb.ncm_tbl (id INT, p STRING) USING delta")
    # Compatible schema + partition REPLACE succeeds and preserves managed table lifecycle!
    spark.sql(
        """
        CREATE OR REPLACE TABLE stgdb.ncm_tbl
        USING delta
        PARTITIONED BY (p)
        AS SELECT 99 AS id, 'b' AS p
        """
    )
    assert spark.sql("SELECT id, p FROM stgdb.ncm_tbl").collect() == [Row(id=99, p="b")]
    assert uc_v1.get_table_entry("stgdb", "ncm_tbl").table_type == "MANAGED"  # type: ignore[union-attr]

    # Non-CM managed UC table with GEOGRAPHY column in UC metadata still succeeds compatible replace via Delta log!
    geo_loc = "s3://uc-proto-bucket/v1/stgdb/ncm_geo"
    seed_s3_delta_v0(
        cloud,
        geo_loc,
        catalog_managed=False,
        fields=[{"name": "id", "type": "integer", "nullable": True, "metadata": {}}],
        initial_rows={"id": [1]},
        data_schema=pa.schema([("id", pa.int32())]),
    )
    uc_v1.put_table(
        "stgdb",
        "ncm_geo",
        table_type="MANAGED",
        data_source_format="DELTA",
        storage_location=geo_loc,
        properties={},
        columns=[
            {
                "name": "id",
                "type_name": "INT",
                "type_text": "int",
                "type_json": '{"name":"id","type":"integer","nullable":true,"metadata":{}}',
                "position": 0,
                "nullable": True,
            },
            {
                "name": "g",
                "type_name": "GEOGRAPHY",
                "type_text": "geography(4326)",
                "type_json": '{"name":"g","type":"geography(4326)","nullable":true,"metadata":{}}',
                "position": 1,
                "nullable": True,
            },
        ],
    )
    spark.sql("CREATE OR REPLACE TABLE stgdb.ncm_geo USING delta AS SELECT 5 AS id")
    assert spark.sql("SELECT id FROM stgdb.ncm_geo").collect() == [Row(id=5)]


def test_iceberg_sigv4_invalid_response_body_redacts_secret(
    clean_proto: tuple[
        CloudHttpHarness, UnityCatalogHttpHarness, UnityCatalogHttpHarness, IcebergRestHttpHarness, SparkSession
    ],
) -> None:
    """Iceberg REST SigV4 client redacts invalid 200 response bodies (never echoes secret payload)."""
    _, _, _, ice_sigv4, spark = clean_proto
    ice_sigv4.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.method == "GET" and r.path == "/v1/config",
            status=200,
            body={"overrides": "echoed-secret", "defaults": {}},
            remaining=1,
        )
    )
    with pytest.raises(Exception, match=r"(?i)invalid response body") as exc:
        spark.sql("SHOW NAMESPACES IN sigv4_ice").collect()
    assert "echoed-secret" not in str(exc.value)


# ---------------------------------------------------------------------------
# 4. OAuth `/oidc/v1/token`, `DATABRICKS_HOST` Precedence & `User-Agent` Hint
# ---------------------------------------------------------------------------


def test_unity_oauth_workspace_token_cache_refresh_and_no_redirect() -> None:
    """Workspace OAuth (`DATABRICKS_HOST` + `DATABRICKS_CLIENT_ID`/`SECRET`) posts to `/oidc/v1/token`
    at workspace origin with default User-Agent, caches tokens while remaining TTL > 300s, refreshes once
    within the 300s early-refresh window, and refuses 307 redirects without following them."""
    with UnityCatalogHttpHarness(warehouse="s3://uc-oauth/w", default_catalog="main") as uc:
        uc.put_schema("oauth_db")
        # TokenCache keeps tokens while remaining TTL > 300s: expires_in=302s stays cached for ~2s, then refreshes!
        uc.enqueue_oauth_tokens([("oauth-tok-1", 302), ("oauth-tok-2", 3600)])
        catalog_list = '[{name="sail", type="unity", uri="http://unused-config-host.invalid/api/2.1/unity-catalog", default_catalog="main"}]'
        with (
            isolated_spark_connect_server(
                mode="local",
                envs={
                    "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                    "SAIL_CATALOG__LIST": catalog_list,
                    "DATABRICKS_HOST": uc.uri,  # Must override explicit `uri` and append /api/2.1/unity-catalog!
                    "DATABRICKS_CLIENT_ID": "cid-123",
                    "DATABRICKS_CLIENT_SECRET": "csec-secret-456",
                    "UNITY_ALLOW_HTTP_URL": "true",
                },
            ) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()
            # Query 1 & Query 2 share cached token 1.
            assert [r.name for r in spark.sql("SHOW SCHEMAS").collect()] == ["main.oauth_db"]
            assert [r.name for r in spark.sql("SHOW SCHEMAS").collect()] == ["main.oauth_db"]
            assert len(uc.oauth_requests()) == 1
            first_oauth = uc.oauth_requests()[0]
            assert first_oauth["form"]["client_id"] == "cid-123"
            assert first_oauth["form"]["grant_type"] == "client_credentials"
            assert "Sail/" in first_oauth["headers"].get("user-agent", "")
            assert "Delta Spark" in first_oauth["headers"].get("user-agent", "")
            schema_reqs = [r for r in uc.requests() if "/schemas" in r.path]
            assert all(r.headers.get("authorization") == "Bearer oauth-tok-1" for r in schema_reqs)

            # Wait past the 300s early-refresh threshold (~2.3s for expires_in=302s) -> refreshes to oauth-tok-2!
            time.sleep(2.3)
            uc.clear_requests()
            assert [r.name for r in spark.sql("SHOW SCHEMAS").collect()] == ["main.oauth_db"]
            assert len(uc.oauth_requests()) == 2
            schema_reqs2 = [r for r in uc.requests() if "/schemas" in r.path]
            assert all(r.headers.get("authorization") == "Bearer oauth-tok-2" for r in schema_reqs2)

    # Separate tiny server verifying OAuth client does NOT follow 307 redirect!
    with UnityCatalogHttpHarness(warehouse="s3://uc-oauth/w", default_catalog="main") as uc_redir:
        uc_redir.add_fault(
            CatalogFaultRule(
                predicate=lambda r: r.path == "/oidc/v1/token",
                status=307,
                headers={"Location": f"{uc_redir.uri}/redirected-token-sink"},
                body={},
                remaining=None,
            )
        )
        with (
            isolated_spark_connect_server(
                mode="local",
                envs={
                    "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                    "SAIL_CATALOG__LIST": f'[{{name="sail", type="unity", uri="{uc_redir.api_uri}", default_catalog="main"}}]',
                    "DATABRICKS_CLIENT_ID": "cid-redir",
                    "DATABRICKS_CLIENT_SECRET": "csec-redir",
                    "UNITY_ALLOW_HTTP_URL": "true",
                },
            ) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()
            with pytest.raises(Exception, match=r"(?i)credential|token|invalid"):
                spark.sql("SHOW SCHEMAS").collect()
        assert not [r for r in uc_redir.requests() if r.path == "/redirected-token-sink"]


def test_unity_user_agent_env_precedence_and_refused_hint() -> None:
    """UNITY_USER_AGENT env var overrides catalog user_agent option on every request; 400 User-Agent
    refusal mentions `user_agent` without dead doc URLs, while unrelated 400 does not mention it."""
    with (
        CloudHttpHarness(strict_auth=True) as cloud,
        UnityCatalogHttpHarness(warehouse="s3://uc-ua/w", default_catalog="main") as uc,
    ):
        uc.put_schema("uadb")
        uc.put_table(
            "uadb",
            "t1",
            table_type="MANAGED",
            data_source_format="DELTA",
            storage_location="s3://uc-ua/w/uadb/t1",
            properties={"delta.feature.catalogManaged": "supported", "delta.enableInCommitTimestamps": "true"},
        )
        catalog_list = (
            f'[{{name="sail", type="unity", uri="{uc.api_uri}", default_catalog="main", user_agent="ConfigAgent/1.0"}}]'
        )
        with (
            isolated_spark_connect_server(
                mode="local",
                envs={
                    "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                    "SAIL_CATALOG__LIST": catalog_list,
                    "UNITY_ALLOW_HTTP_URL": "true",
                    "UNITY_USER_AGENT": "EnvOverrideAgent/2.0",
                    "AWS_ENDPOINT_URL": cloud.endpoint,
                    "AWS_ALLOW_HTTP": "true",
                    "AWS_REGION": "us-east-1",
                },
            ) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()
            assert [r.name for r in spark.sql("SHOW SCHEMAS").collect()] == ["main.uadb"]
            assert all(r.headers.get("user-agent") == "EnvOverrideAgent/2.0" for r in uc.requests())

            # 400 User-Agent refusal on /credentials includes `user_agent` hint and NO dead `#user-agent` URL.
            uc.add_fault(
                CatalogFaultRule(
                    predicate=lambda r: r.path.endswith("/credentials"),
                    status=400,
                    body={
                        "error": {
                            "type": "BadRequestException",
                            "message": "The UC Delta API requires clients to identify the calling application "
                            "in the User-Agent header. The provided User-Agent 'EnvOverrideAgent/2.0' is insufficient.",
                        }
                    },
                    remaining=1,
                )
            )
            with pytest.raises(Exception, match=r"user_agent") as exc_ua:
                spark.sql("SELECT * FROM uadb.t1").collect()
            msg_ua = str(exc_ua.value)
            assert "user_agent" in msg_ua
            assert "#user-agent" not in msg_ua

            # Unrelated 400 on /credentials surfaces server message WITHOUT mentioning `user_agent`.
            uc.put_table(
                "uadb",
                "t2",
                table_type="MANAGED",
                data_source_format="DELTA",
                storage_location="s3://uc-ua/w/uadb/t2",
                properties={
                    "delta.feature.catalogManaged": "supported",
                    "delta.enableInCommitTimestamps": "true",
                },
            )
            uc.add_fault(
                CatalogFaultRule(
                    predicate=lambda r: "/tables/t2/credentials" in r.path,
                    status=400,
                    body={"error": {"type": "BadRequestException", "message": "Storage credential disabled"}},
                    remaining=1,
                )
            )
            with pytest.raises(Exception, match=r"Storage credential disabled") as exc_other:
                spark.sql("SELECT * FROM uadb.t2").collect()
            msg_other = str(exc_other.value)
            assert "Storage credential disabled" in msg_other
            assert "user_agent" not in msg_other
