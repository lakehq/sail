# SPDX-License-Identifier: Apache-2.0

"""End-to-end Arrow type coverage for `return_field_from_args` and `return_field`.

Reads raw Arrow IPC files containing non-Spark Arrow types (`UInt8`, `UInt16`, `UInt32`,
`UInt64`, `LargeUtf8`, nested `Utf8View`, `LargeList`, `FixedSizeList`, `Dictionary`, and
`FixedSizeBinary(16)` with `ARROW:extension:name = arrow.uuid`) plus non-type column
metadata (`comment`, `PARQUET:field_id`), runs Sail UDFs, UDAFs, and UDWFs, writes the
results to Arrow IPC files, and verifies exact Arrow schemas, nullability, and metadata.
"""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING

import pyarrow as pa
import pytest
from pyarrow import ipc
from pyspark.sql import Window
from pyspark.sql import functions as F  # noqa: N812

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.spark(skip_if_jvm=True, reason="Sail Arrow IPC reader/writer for non-Spark Arrow types")

STRIP_META = {b"comment": b"strip-me", b"PARQUET:field_id": b"99"}


def _write_arrow(directory: Path, table: pa.Table, name: str = "part0.arrow") -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / name
    with pa.OSFile(str(path), "wb") as sink, ipc.new_file(sink, table.schema) as writer:
        writer.write_table(table)
    return directory


def _read_arrow(directory: Path) -> pa.Table:
    files = sorted(f for f in directory.rglob("*.arrow") if f.is_file())
    assert files, f"No .arrow files written under {directory}"
    tables = []
    for file in files:
        with ipc.open_file(file) as reader:
            tables.append(reader.read_all())
    return pa.concat_tables(tables)


def test_unsigned_integer_arrow_types_and_metadata_stripping(spark, tmp_path: Path) -> None:
    schema = pa.schema(
        [
            pa.field("id", pa.int32(), nullable=False),
            pa.field("u8", pa.uint8(), nullable=False, metadata=STRIP_META),
            pa.field("u16", pa.uint16(), nullable=False, metadata=STRIP_META),
            pa.field("u32", pa.uint32(), nullable=False, metadata=STRIP_META),
            pa.field("u64", pa.uint64(), nullable=True, metadata=STRIP_META),
        ]
    )
    table = pa.table(
        {
            "id": pa.array([1, 2], type=pa.int32()),
            "u8": pa.array([5, 200], type=pa.uint8()),
            "u16": pa.array([10, 40000], type=pa.uint16()),
            "u32": pa.array([100, 3_000_000_000], type=pa.uint32()),
            "u64": pa.array([1000, None], type=pa.uint64()),
        },
        schema=schema,
    )
    src = _write_arrow(tmp_path / "src_uint", table)
    dst_scalar = tmp_path / "dst_uint_scalar"
    dst_agg = tmp_path / "dst_uint_agg"

    # Note: spark.read.format("arrow") intentionally widens scanned columns to nullable = True
    # via nullable_query_schema.
    df = spark.read.format("arrow").load(str(src))
    w = Window.orderBy("id")
    df.select(
        F.coalesce("u8", "u8").alias("c_u8"),
        F.coalesce("u16", "u16").alias("c_u16"),
        F.coalesce("u32", "u32").alias("c_u32"),
        F.coalesce("u64", "u64").alias("c_u64"),
        F.abs("u8").alias("abs_u8"),
        F.coalesce(F.col("u8"), F.lit(0).cast("smallint")).alias("nn_u8"),
        F.monotonically_increasing_id().alias("mono_id"),
        F.first_value("u16").over(w).alias("fv_u16"),
    ).write.format("arrow").save(str(dst_scalar))

    out_scalar = _read_arrow(dst_scalar)
    assert out_scalar.schema.field("c_u8").type == pa.uint8()
    assert out_scalar.schema.field("c_u8").nullable is True
    assert out_scalar.schema.field("c_u16").type == pa.uint16()
    assert out_scalar.schema.field("c_u16").nullable is True
    assert out_scalar.schema.field("c_u32").type == pa.uint32()
    assert out_scalar.schema.field("c_u32").nullable is True
    assert out_scalar.schema.field("c_u64").type == pa.uint64()
    assert out_scalar.schema.field("c_u64").nullable is True
    assert out_scalar.schema.field("abs_u8").type == pa.uint8()
    assert out_scalar.schema.field("abs_u8").nullable is True
    assert out_scalar.schema.field("nn_u8").nullable is False
    assert out_scalar.schema.field("mono_id").type == pa.int64()
    assert out_scalar.schema.field("mono_id").nullable is False
    assert out_scalar.schema.field("fv_u16").type == pa.uint16()
    assert out_scalar.schema.field("fv_u16").nullable is True
    for field in out_scalar.schema:
        assert not field.metadata

    df.select(
        F.min("u8").alias("min_u8"),
        F.max("u32").alias("max_u32"),
        F.first("u16").alias("first_u16"),
        F.last("u64").alias("last_u64"),
        F.collect_list("u8").alias("cl_u8"),
    ).write.format("arrow").save(str(dst_agg))

    out_agg = _read_arrow(dst_agg)
    assert out_agg.schema.field("min_u8").type == pa.uint8()
    assert out_agg.schema.field("max_u32").type == pa.uint32()
    assert out_agg.schema.field("first_u16").type == pa.uint16()
    assert out_agg.schema.field("last_u64").type == pa.uint64()
    for col_name in ("min_u8", "max_u32", "first_u16", "last_u64"):
        assert out_agg.schema.field(col_name).nullable is True
        assert not out_agg.schema.field(col_name).metadata
    cl_u8_field = out_agg.schema.field("cl_u8")
    assert pa.types.is_list(cl_u8_field.type)
    assert cl_u8_field.type.value_type == pa.uint8()
    assert cl_u8_field.nullable is False
    assert not cl_u8_field.metadata
    assert not cl_u8_field.type.value_field.metadata


def test_large_utf8_and_nested_utf8_view_arrow_types(spark, tmp_path: Path) -> None:
    view_struct_type = pa.struct([pa.field("v", pa.string_view(), nullable=False, metadata=STRIP_META)])
    schema = pa.schema(
        [
            pa.field("id", pa.int32(), nullable=False),
            pa.field("ls", pa.large_string(), nullable=False, metadata=STRIP_META),
            pa.field("ls_nl", pa.large_string(), nullable=True, metadata=STRIP_META),
            pa.field("sv_struct", view_struct_type, nullable=False, metadata=STRIP_META),
        ]
    )
    table = pa.table(
        {
            "id": pa.array([1, 2], type=pa.int32()),
            "ls": pa.array(["Hello", "World"], type=pa.large_string()),
            "ls_nl": pa.array(["abc", None], type=pa.large_string()),
            "sv_struct": pa.StructArray.from_arrays(
                [pa.array(["Alpha", "Beta"], type=pa.string_view())],
                fields=[pa.field("v", pa.string_view(), nullable=False, metadata=STRIP_META)],
            ),
        },
        schema=schema,
    )
    src = _write_arrow(tmp_path / "src_str", table)
    dst = tmp_path / "dst_str"
    dst_nn = tmp_path / "dst_str_nn"

    df = spark.read.format("arrow").load(str(src))
    df.select(
        F.lower("ls").alias("low_ls"),
        F.upper("ls_nl").alias("up_ls_nl"),
        F.reverse("ls").alias("rev_ls"),
        F.base64("ls").alias("b64_ls"),
        F.soundex("ls").alias("sdx_ls"),
        F.coalesce("ls", "ls").alias("coal_ls"),
        F.lower(F.col("sv_struct.v")).alias("low_sv"),
        F.base64(F.col("sv_struct.v")).alias("b64_sv"),
    ).write.format("arrow").save(str(dst))

    out = _read_arrow(dst)
    assert out.schema.field("low_ls").type == pa.large_string()
    assert out.schema.field("low_ls").nullable is True
    assert out.schema.field("up_ls_nl").type == pa.large_string()
    assert out.schema.field("up_ls_nl").nullable is True
    assert out.schema.field("rev_ls").type == pa.large_string()
    assert out.schema.field("rev_ls").nullable is True
    assert out.schema.field("b64_ls").type == pa.large_string()
    assert out.schema.field("b64_ls").nullable is True
    assert out.schema.field("sdx_ls").type == pa.large_string()
    assert out.schema.field("sdx_ls").nullable is True
    assert out.schema.field("coal_ls").type == pa.large_string()
    assert out.schema.field("coal_ls").nullable is True
    assert out.schema.field("low_sv").nullable is True
    assert out.schema.field("b64_sv").nullable is True
    for field in out.schema:
        assert not field.metadata

    # Separate select so upstream DataFusion 56 CSE does not split the shared `ls IS NOT NULL`
    # guard across `coalesce(ls, ls)` and `coalesce(ls, 'fallback')`, which drops non-nullability.
    df.select(
        F.coalesce("ls", F.lit("fallback")).alias("coal_ls_nn"),
        F.lower(F.coalesce("ls", F.lit("fallback"))).alias("low_ls_nn"),
    ).write.format("arrow").save(str(dst_nn))

    out_nn = _read_arrow(dst_nn)
    assert out_nn.schema.field("coal_ls_nn").nullable is False
    assert out_nn.schema.field("low_ls_nn").nullable is False
    for field in out_nn.schema:
        assert not field.metadata


def test_large_list_and_fixed_size_list_arrow_types(spark, tmp_path: Path) -> None:
    ll_type = pa.large_list(pa.field("item", pa.int32(), nullable=True, metadata=STRIP_META))
    fsl_type = pa.list_(pa.field("item", pa.int32(), nullable=False, metadata=STRIP_META), 2)
    schema = pa.schema(
        [
            pa.field("id", pa.int32(), nullable=False),
            pa.field("ll", ll_type, nullable=False, metadata=STRIP_META),
            pa.field("fsl", fsl_type, nullable=False, metadata=STRIP_META),
        ]
    )
    table = pa.table(
        {
            "id": pa.array([1, 2], type=pa.int32()),
            "ll": pa.array([[1, None, 2], [3, 4]], type=ll_type),
            "fsl": pa.array([[10, 20], [30, 40]], type=fsl_type),
        },
        schema=schema,
    )
    src = _write_arrow(tmp_path / "src_list", table)
    dst = tmp_path / "dst_list"

    df = spark.read.format("arrow").load(str(src))
    w = Window.orderBy("id")
    df.select(
        F.array_compact("ll").alias("compact_ll"),
        F.reverse("ll").alias("rev_ll"),
        F.shuffle("ll").alias("shuf_ll"),
        F.coalesce("fsl", "fsl").alias("coal_fsl"),
        F.array("fsl").alias("arr_fsl"),
        F.first_value("fsl").over(w).alias("fv_fsl"),
    ).write.format("arrow").save(str(dst))

    out = _read_arrow(dst)
    compact_field = out.schema.field("compact_ll")
    assert pa.types.is_large_list(compact_field.type)
    assert compact_field.nullable is True
    assert compact_field.type.value_field.nullable is False
    assert not compact_field.metadata
    assert not compact_field.type.value_field.metadata

    assert pa.types.is_large_list(out.schema.field("rev_ll").type)
    assert out.schema.field("rev_ll").nullable is True
    assert not out.schema.field("rev_ll").metadata

    assert pa.types.is_large_list(out.schema.field("shuf_ll").type)
    assert out.schema.field("shuf_ll").nullable is True
    assert not out.schema.field("shuf_ll").metadata

    assert pa.types.is_fixed_size_list(out.schema.field("coal_fsl").type)
    assert out.schema.field("coal_fsl").nullable is True
    assert not out.schema.field("coal_fsl").metadata

    arr_fsl_field = out.schema.field("arr_fsl")
    assert pa.types.is_list(arr_fsl_field.type)
    assert arr_fsl_field.nullable is False
    assert pa.types.is_fixed_size_list(arr_fsl_field.type.value_type)
    assert not arr_fsl_field.metadata

    assert pa.types.is_fixed_size_list(out.schema.field("fv_fsl").type)
    assert out.schema.field("fv_fsl").nullable is True
    assert not out.schema.field("fv_fsl").metadata


def _assert_uuid_field_and_stripped_meta(field: pa.Field, label: str) -> None:
    meta = field.metadata or {}
    is_pa_uuid_ext = isinstance(field.type, pa.BaseExtensionType) and field.type.extension_name == "arrow.uuid"
    has_raw_uuid_meta = meta.get(b"ARROW:extension:name") == b"arrow.uuid"
    assert is_pa_uuid_ext or has_raw_uuid_meta, f"{label}: expected arrow.uuid extension, got {field!r}"
    assert b"comment" not in meta, label
    assert b"PARQUET:field_id" not in meta, label


def test_uuid_extension_metadata_preserved_while_column_metadata_stripped(spark, tmp_path: Path) -> None:
    u1 = uuid.UUID("11111111-2222-3333-4444-555555555555").bytes
    u2 = uuid.UUID("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee").bytes
    uuid_meta = {b"ARROW:extension:name": b"arrow.uuid", **STRIP_META}
    schema = pa.schema(
        [
            pa.field("id", pa.int32(), nullable=False),
            pa.field("u", pa.binary(16), nullable=False, metadata=uuid_meta),
        ]
    )
    table = pa.table(
        {
            "id": pa.array([1, 2], type=pa.int32()),
            "u": pa.array([u1, u2], type=pa.binary(16)),
        },
        schema=schema,
    )
    src = _write_arrow(tmp_path / "src_uuid", table)
    dst_scalar = tmp_path / "dst_uuid_scalar"
    dst_agg = tmp_path / "dst_uuid_agg"

    df = spark.read.format("arrow").load(str(src))
    w = Window.orderBy("id")
    df.select(
        F.coalesce("u", "u").alias("c_u"),
        F.first_value("u").over(w).alias("fv_u"),
        F.array_compact(F.array("u")).alias("ac_u"),
    ).write.format("arrow").save(str(dst_scalar))

    out_scalar = _read_arrow(dst_scalar)
    for col_name in ("c_u", "fv_u"):
        _assert_uuid_field_and_stripped_meta(out_scalar.schema.field(col_name), col_name)
    assert not out_scalar.schema.field("ac_u").metadata
    _assert_uuid_field_and_stripped_meta(out_scalar.schema.field("ac_u").type.value_field, "ac_u.element")

    df.select(
        F.min("u").alias("min_u"),
        F.max("u").alias("max_u"),
        F.first("u").alias("first_u"),
        F.last("u").alias("last_u"),
        F.collect_list("u").alias("cl_u"),
    ).write.format("arrow").save(str(dst_agg))

    out_agg = _read_arrow(dst_agg)
    for col_name in ("min_u", "max_u", "first_u", "last_u"):
        _assert_uuid_field_and_stripped_meta(out_agg.schema.field(col_name), col_name)
    assert not out_agg.schema.field("cl_u").metadata
    _assert_uuid_field_and_stripped_meta(out_agg.schema.field("cl_u").type.value_field, "cl_u.element")


def test_dictionary_arrow_type_through_udfs_and_udafs(spark, tmp_path: Path) -> None:
    dict_type = pa.dictionary(pa.int32(), pa.string())
    schema = pa.schema(
        [
            pa.field("id", pa.int32(), nullable=False),
            pa.field("d", dict_type, nullable=False, metadata=STRIP_META),
        ]
    )
    table = pa.table(
        {
            "id": pa.array([1, 2], type=pa.int32()),
            "d": pa.array(["alpha", "beta"], type=pa.string()).dictionary_encode(),
        },
        schema=schema,
    )
    src = _write_arrow(tmp_path / "src_dict", table)
    dst = tmp_path / "dst_dict"
    dst_nn = tmp_path / "dst_dict_nn"

    df = spark.read.format("arrow").load(str(src))
    w = Window.orderBy("id")
    df.select(
        F.coalesce("d", "d").alias("c_d"),
        F.first_value("d").over(w).alias("fv_d"),
        F.hash("d").alias("h_d"),
    ).write.format("arrow").save(str(dst))

    out = _read_arrow(dst)
    assert pa.types.is_dictionary(out.schema.field("c_d").type)
    assert out.schema.field("c_d").nullable is True
    assert not out.schema.field("c_d").metadata
    assert pa.types.is_dictionary(out.schema.field("fv_d").type)
    assert out.schema.field("fv_d").nullable is True
    assert not out.schema.field("fv_d").metadata
    assert out.schema.field("h_d").type == pa.int32()
    assert out.schema.field("h_d").nullable is False

    # Separate select so upstream DataFusion 56 CSE does not split the shared `d IS NOT NULL`
    # guard across `coalesce(d, d)` and `coalesce(d, 'fallback')`, which drops non-nullability.
    df.select(
        F.coalesce("d", F.lit("fallback")).alias("c_d_nn"),
    ).write.format("arrow").save(str(dst_nn))

    out_nn = _read_arrow(dst_nn)
    assert out_nn.schema.field("c_d_nn").nullable is False
    assert not out_nn.schema.field("c_d_nn").metadata


@pytest.mark.parametrize(
    "list_type",
    [
        pytest.param(pa.list_, id="list"),
        pytest.param(pa.large_list, id="large_list"),
        pytest.param(lambda item: pa.list_(item, 2), id="fixed_size_list"),
        pytest.param(pa.list_view, id="list_view"),
        pytest.param(pa.large_list_view, id="large_list_view"),
    ],
)
def test_legacy_integer_cast_of_arrow_list_types(spark, tmp_path: Path, list_type) -> None:
    table = pa.table(
        {
            "id": pa.array([1, 2, 3], type=pa.int32()),
            "d": pa.array([[3e9, None], None, [-3e9, 1.5]], type=list_type(pa.float64())),
            "n": pa.array([[[3e9], None], None, [[], [1.5]]], type=list_type(pa.large_list(pa.float64()))),
        }
    )
    src = _write_arrow(tmp_path / "src", table)
    df = spark.read.format("arrow").load(str(src)).orderBy("id")

    ansi = spark.conf.get("spark.sql.ansi.enabled")
    spark.conf.set("spark.sql.ansi.enabled", "false")
    try:
        rows = df.selectExpr("CAST(d AS ARRAY<INT>)", "CAST(n AS ARRAY<ARRAY<INT>>)").collect()
    finally:
        spark.conf.set("spark.sql.ansi.enabled", ansi)
    assert [tuple(row) for row in rows] == [
        ([2147483647, None], [[2147483647], None]),
        (None, None),
        ([-2147483648, 1], [[], [1]]),
    ]
