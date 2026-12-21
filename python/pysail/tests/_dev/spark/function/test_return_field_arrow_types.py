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


def _spliced_ree_ipc_stream(
    col_specs: list[tuple[str, pa.Array, pa.Field]],
    struct_to_ree_paths: set[tuple[str, ...]],
) -> bytes:
    """Builds an Arrow IPC stream preserving custom RunEndEncoded child names, nullability, and metadata."""
    import struct

    def split_schema(raw: bytes) -> tuple[bytes, bytes]:
        meta_len = struct.unpack_from("<I", raw, 4)[0]
        end = 8 + meta_len
        return raw[:end], raw[end:]

    real_schema = pa.schema(
        [
            pa.field(name, arr.type, nullable=fake_field.nullable, metadata=fake_field.metadata)
            for name, arr, fake_field in col_specs
        ]
    )
    sink_real = pa.BufferOutputStream()
    with ipc.new_stream(sink_real, real_schema) as writer:
        writer.write_batch(pa.RecordBatch.from_arrays([arr for _, arr, _ in col_specs], schema=real_schema))
    _, batch_and_eos = split_schema(sink_real.getvalue().to_pybytes())

    fake_schema = pa.schema([fake_field for _, _, fake_field in col_specs])
    sink_fake = pa.BufferOutputStream()
    with ipc.new_stream(sink_fake, fake_schema):
        pass
    schema_msg, _ = split_schema(sink_fake.getvalue().to_pybytes())

    buf = bytearray(schema_msg)
    msg_base = 8

    def field_pos(tbl: int, slot: int) -> int | None:
        vtable = tbl - struct.unpack_from("<i", buf, tbl)[0]
        vlen = struct.unpack_from("<H", buf, vtable)[0]
        voff = 4 + 2 * slot
        if voff >= vlen:
            return None
        off = struct.unpack_from("<H", buf, vtable + voff)[0]
        return None if off == 0 else tbl + off

    def read_str(tbl: int, slot: int) -> str:
        pos = field_pos(tbl, slot)
        if pos is None:
            return ""
        s = pos + struct.unpack_from("<I", buf, pos)[0]
        n = struct.unpack_from("<I", buf, s)[0]
        return buf[s + 4 : s + 4 + n].decode("utf-8")

    def read_vec(tbl: int, slot: int) -> list[int]:
        pos = field_pos(tbl, slot)
        if pos is None:
            return []
        vec = pos + struct.unpack_from("<I", buf, pos)[0]
        n = struct.unpack_from("<I", buf, vec)[0]
        return [vec + 4 + 4 * i + struct.unpack_from("<I", buf, vec + 4 + 4 * i)[0] for i in range(n)]

    msg_tbl = msg_base + struct.unpack_from("<I", buf, msg_base)[0]
    hdr_p = field_pos(msg_tbl, 2)
    assert hdr_p is not None
    schema_tbl = hdr_p + struct.unpack_from("<I", buf, hdr_p)[0]
    flipped: set[tuple[str, ...]] = set()

    def walk(fld: int, path: tuple[str, ...]) -> None:
        if path in struct_to_ree_paths:
            tt_p = field_pos(fld, 2)
            assert tt_p is not None
            assert buf[tt_p] == 13
            buf[tt_p] = 22
            flipped.add(path)
        for child in read_vec(fld, 5):
            walk(child, (*path, read_str(child, 0)))

    for fld in read_vec(schema_tbl, 1):
        walk(fld, (read_str(fld, 0),))

    assert flipped == struct_to_ree_paths
    return bytes(buf) + batch_and_eos


def _register_ipc_view(spark, name: str, ipc_bytes: bytes) -> None:
    from pyspark.sql.connect import proto
    from pyspark.sql.connect.dataframe import DataFrame as ConnectDataFrame
    from pyspark.sql.connect.plan import LogicalPlan

    class _RawLocalRelation(LogicalPlan):
        def __init__(self, raw_bytes: bytes) -> None:
            super().__init__(None)
            self._raw_bytes = raw_bytes

        def plan(self, _session):
            rel = proto.Relation()
            rel.local_relation.data = self._raw_bytes
            return rel

    rel = _RawLocalRelation(ipc_bytes)
    df = (
        ConnectDataFrame.withPlan(rel, session=spark)
        if hasattr(ConnectDataFrame, "withPlan")
        else ConnectDataFrame(rel, spark)
    )
    df.createOrReplaceTempView(name)


def _ree_placeholder_struct(
    value_type: pa.DataType,
    *,
    value_nullable: bool,
    value_meta: dict[str, str] | None = None,
    value_name: str = "values",
) -> pa.StructType:
    return pa.struct(
        [
            pa.field("run_ends", pa.int32(), nullable=False),
            pa.field(value_name, value_type, nullable=value_nullable, metadata=value_meta),
        ]
    )


def _read_ipc_footer_fields(directory: Path) -> list[dict[str, object]]:
    import struct

    files = sorted(f for f in directory.rglob("*.arrow") if f.is_file())
    assert files, f"No .arrow files written under {directory}"
    raw = files[0].read_bytes()
    footer_len = struct.unpack_from("<i", raw, len(raw) - 10)[0]
    fb = len(raw) - 10 - footer_len

    def get_slot(tbl: int, idx: int) -> int | None:
        vtable = tbl - struct.unpack_from("<i", raw, fb + tbl)[0]
        vlen = struct.unpack_from("<H", raw, fb + vtable)[0]
        slot = 4 + 2 * idx
        if slot >= vlen:
            return None
        off = struct.unpack_from("<H", raw, fb + vtable + slot)[0]
        return None if off == 0 else tbl + off

    def read_str(tbl: int, idx: int) -> str:
        pos = get_slot(tbl, idx)
        if pos is None:
            return ""
        s = pos + struct.unpack_from("<I", raw, fb + pos)[0]
        n = struct.unpack_from("<I", raw, fb + s)[0]
        return raw[fb + s + 4 : fb + s + 4 + n].decode("utf-8")

    def read_vec(tbl: int, idx: int) -> list[int]:
        pos = get_slot(tbl, idx)
        if pos is None:
            return []
        vec = pos + struct.unpack_from("<I", raw, fb + pos)[0]
        n = struct.unpack_from("<I", raw, fb + vec)[0]
        return [vec + 4 + 4 * i + struct.unpack_from("<I", raw, fb + vec + 4 + 4 * i)[0] for i in range(n)]

    def parse_field(ft: int) -> dict[str, object]:
        np = get_slot(ft, 1)
        ttp = get_slot(ft, 2)
        meta = {read_str(kv, 0): read_str(kv, 1) for kv in read_vec(ft, 6)}
        return {
            "name": read_str(ft, 0),
            "type_id": raw[fb + ttp] if ttp is not None else 0,
            "nullable": bool(raw[fb + np]) if np is not None else False,
            "meta": meta,
            "children": [parse_field(ch) for ch in read_vec(ft, 5)],
        }

    footer_tbl = struct.unpack_from("<I", raw, fb)[0]
    schema_p = get_slot(footer_tbl, 1)
    assert schema_p is not None
    schema_tbl = schema_p + struct.unpack_from("<I", raw, fb + schema_p)[0]
    return [parse_field(ft) for ft in read_vec(schema_tbl, 1)]


def test_nested_encoded_structs_single_arg_coalesce_and_ree_union_nullif(spark, tmp_path: Path) -> None:
    id3 = pa.array([0, 1, 2], type=pa.int32())
    x64 = pa.array([10, None, 30], type=pa.int64())
    x32 = pa.array([10, None, 30], type=pa.int32())
    dict_inner = pa.DictionaryArray.from_arrays(
        pa.array([0, 1, 2], type=pa.int32()), pa.StructArray.from_arrays([x64], names=["x"])
    )
    ree_inner = pa.RunEndEncodedArray.from_arrays(
        pa.array([1, 2, 3], type=pa.int32()), pa.StructArray.from_arrays([x32], names=["x"])
    )
    st_dict = pa.StructArray.from_arrays([dict_inner], names=["a"])
    st_ree = pa.StructArray.from_arrays([ree_inner], names=["a"])

    t6_nu = pa.array([3723_123_456_000, None, 14706_654_321_000], type=pa.time64("ns"))
    t6_nn = pa.array([3723_123_456_000, 7324_000_000_000, 14706_654_321_000], type=pa.time64("ns"))
    st_ree_t6_cust = pa.StructArray.from_arrays(
        [pa.RunEndEncodedArray.from_arrays(pa.array([1, 2, 3], type=pa.int32()), t6_nu)], names=["a"]
    )
    st_ree_t6_vnn = pa.StructArray.from_arrays(
        [pa.RunEndEncodedArray.from_arrays(pa.array([1, 2, 3], type=pa.int32()), t6_nn)], names=["a"]
    )

    su_a = pa.UnionArray.from_sparse(
        pa.array([0, 1, 0], type=pa.int8()),
        [pa.array([10, 20, 30], type=pa.int32()), pa.array(["a", "b", "c"], type=pa.string())],
        field_names=["i", "s"],
    )
    su_b = pa.UnionArray.from_sparse(
        pa.array([0, 0, 1], type=pa.int8()),
        [pa.array([10, 99, 30], type=pa.int32()), pa.array(["x", "y", "c"], type=pa.string())],
        field_names=["i", "s"],
    )
    ree_su_a = pa.RunEndEncodedArray.from_arrays(pa.array([1, 2, 3], type=pa.int32()), su_a)
    ree_su_b = pa.RunEndEncodedArray.from_arrays(pa.array([1, 2, 3], type=pa.int32()), su_b)

    x64_t = pa.struct([pa.field("x", pa.int64())])
    x32_t = pa.struct([pa.field("x", pa.int32())])
    st_dict_t = pa.struct([pa.field("a", pa.dictionary(pa.int32(), x64_t))])
    st_ree_t = pa.struct([pa.field("a", _ree_placeholder_struct(x32_t, value_nullable=True, value_name="custom_v"))])

    raw_ipc = _spliced_ree_ipc_stream(
        [
            ("id", id3, pa.field("id", pa.int32(), nullable=False)),
            (
                "dict_st_dict",
                pa.DictionaryArray.from_arrays(pa.array([0, 1, 2], type=pa.int32()), st_dict),
                pa.field("dict_st_dict", pa.dictionary(pa.int32(), st_dict_t)),
            ),
            (
                "ree_st_dict",
                pa.RunEndEncodedArray.from_arrays(pa.array([1, 2, 3], type=pa.int32()), st_dict),
                pa.field("ree_st_dict", _ree_placeholder_struct(st_dict_t, value_nullable=True)),
            ),
            (
                "dict_st_ree",
                pa.DictionaryArray.from_arrays(pa.array([0, 1, 2], type=pa.int32()), st_ree),
                pa.field("dict_st_ree", pa.dictionary(pa.int32(), st_ree_t)),
            ),
            (
                "ree_st_ree",
                pa.RunEndEncodedArray.from_arrays(pa.array([1, 2, 3], type=pa.int32()), st_ree),
                pa.field("ree_st_ree", _ree_placeholder_struct(st_ree_t, value_nullable=True)),
            ),
            (
                "st_ree_t6_cust",
                st_ree_t6_cust,
                pa.field(
                    "st_ree_t6_cust",
                    pa.struct(
                        [
                            pa.field(
                                "a",
                                _ree_placeholder_struct(
                                    pa.time64("ns"),
                                    value_nullable=True,
                                    value_meta={"sail:time_precision": "6"},
                                    value_name="custom_v",
                                ),
                            )
                        ]
                    ),
                ),
            ),
            (
                "st_ree_t6_vnn",
                st_ree_t6_vnn,
                pa.field(
                    "st_ree_t6_vnn",
                    pa.struct(
                        [
                            pa.field(
                                "a",
                                _ree_placeholder_struct(
                                    pa.time64("ns"),
                                    value_nullable=False,
                                    value_meta={"sail:time_precision": "6"},
                                ),
                            )
                        ]
                    ),
                ),
            ),
            ("ree_su_vnn", ree_su_a, pa.field("ree_su_vnn", _ree_placeholder_struct(su_a.type, value_nullable=False))),
            ("ree_su_vnu", ree_su_b, pa.field("ree_su_vnu", _ree_placeholder_struct(su_b.type, value_nullable=True))),
        ],
        {
            ("ree_st_dict",),
            ("dict_st_ree", "a"),
            ("ree_st_ree",),
            ("ree_st_ree", "values", "a"),
            ("st_ree_t6_cust", "a"),
            ("st_ree_t6_vnn", "a"),
            ("ree_su_vnn",),
            ("ree_su_vnu",),
        },
    )
    _register_ipc_view(spark, "t_nested_encoded_pf14", raw_ipc)
    try:
        # 1. Nested encoded structs under CAST, UNION ALL NULL, COALESCE, and NULLIF
        expected_x = [(0, 10), (1, None), (2, 30)]
        for col in ("dict_st_dict", "ree_st_dict", "dict_st_ree", "ree_st_ree"):
            cast_sql = (
                f"SELECT id, CAST({col} AS STRUCT<a: STRUCT<x: BIGINT>>) AS c "  # noqa: S608
                f"FROM t_nested_encoded_pf14 ORDER BY id"
            )
            assert [(r.id, r.c.a.x) for r in spark.sql(cast_sql).collect()] == expected_x

            union_sql = (
                f"SELECT id, {col} AS c FROM t_nested_encoded_pf14 "  # noqa: S608
                f"UNION ALL SELECT 99 AS id, NULL AS c ORDER BY id"
            )
            assert [(r.id, None if r.c is None else r.c.a.x) for r in spark.sql(union_sql).collect()] == [
                *expected_x,
                (99, None),
            ]

            coal_sql = f"SELECT id, COALESCE({col}, {col}) AS c FROM t_nested_encoded_pf14 ORDER BY id"  # noqa: S608
            assert [(r.id, r.c.a.x) for r in spark.sql(coal_sql).collect()] == expected_x

            nullif_sql = (
                f"SELECT id, NULLIF({col}, NULL) AS c_keep, NULLIF({col}, {col}) IS NULL AS eq_null "  # noqa: S608
                f"FROM t_nested_encoded_pf14 ORDER BY id"
            )
            assert [(r.id, r.c_keep.a.x, r.eq_null) for r in spark.sql(nullif_sql).collect()] == [
                (0, 10, True),
                (1, None, True),
                (2, 30, True),
            ]

        # 2. Single-arg, (x, NULL), and scalar-subquery COALESCE on Struct{a: REE(Time64 meta=6)}
        for idx, query in enumerate(
            [
                "SELECT id, COALESCE(st_ree_t6_cust) AS c FROM t_nested_encoded_pf14 ORDER BY id",
                "SELECT id, COALESCE(st_ree_t6_cust, NULL) AS c FROM t_nested_encoded_pf14 ORDER BY id",
                "SELECT COALESCE((SELECT st_ree_t6_cust FROM t_nested_encoded_pf14 WHERE id = 0 LIMIT 1)) AS c",
                "SELECT id, COALESCE(st_ree_t6_vnn) AS c FROM t_nested_encoded_pf14 ORDER BY id",
                "SELECT id, COALESCE(st_ree_t6_vnn, NULL) AS c FROM t_nested_encoded_pf14 ORDER BY id",
            ]
        ):
            dst = tmp_path / f"dst_coal_t6_{idx}"
            spark.sql(query).write.format("arrow").save(str(dst))
            fields = _read_ipc_footer_fields(dst)
            c_field = next(f for f in fields if f["name"] == "c")
            a_field = c_field["children"][0]  # type: ignore[index]
            assert a_field["meta"].get("sail:time_precision") == "6"

        # 3. NULLIF on REE(non-nullable Union): same-type, NULL, REE(nullable Union), and Int32 RHS
        for idx, rhs in enumerate(["ree_su_vnn", "NULL", "ree_su_vnu", "10"]):
            dst = tmp_path / f"dst_nullif_ree_union_{idx}"
            spark.sql(
                f"SELECT id, NULLIF(ree_su_vnn, {rhs}) AS c FROM t_nested_encoded_pf14 ORDER BY id"  # noqa: S608
            ).write.format("arrow").save(str(dst))
            fields = _read_ipc_footer_fields(dst)
            c_field = next(f for f in fields if f["name"] == "c")
            assert c_field["type_id"] == 22
            assert c_field["children"][1]["nullable"] is True  # type: ignore[index]
    finally:
        spark.catalog.dropTempView("t_nested_encoded_pf14")
