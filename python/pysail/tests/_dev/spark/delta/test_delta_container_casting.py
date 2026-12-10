# SPDX-License-Identifier: Apache-2.0

"""End-to-end Delta Lake container casting, non-Spark Arrow container types, UUID/TZ alignment, and Variant writes.

Covers:
- Positional Arrow MapArray adaptation with custom non-standard key/value/entries names
  on both write and read schema-evolution paths, plus shredded Variant values inside Map/List/Struct.
- All 5 Arrow List variants (List, LargeList, FixedSizeList incl. size=0 & null rows,
  ListView incl. out-of-order views, LargeListView), Dictionary (nested structs & all-null keys),
  RunEndEncoded (Int16/Int32/Int64 run ends over primitives & nested structs), 0-field Struct<>
  validity preservation, sliced/null-masked containers into NOT NULL targets, Arrow timestamp
  DST fall-back & Date -> Timestamp conversion, and Arrow UUID extension leaves across all containers.
"""

from __future__ import annotations

import uuid
from datetime import date, datetime, timezone
from typing import TYPE_CHECKING

import pyarrow as pa
import pytest
from pyspark.sql import Row

from pysail.testing.spark.utils.common import write_arrow_file
from pysail.testing.spark.utils.sql import escape_sql_string_literal

if TYPE_CHECKING:
    from pathlib import Path


def _uuid_arrow_type() -> pa.DataType:
    if hasattr(pa, "uuid"):
        return pa.uuid()
    return pa.binary(16)


def _uuid_arrow_field(name: str, *, nullable: bool = True) -> pa.Field:
    if hasattr(pa, "uuid"):
        return pa.field(name, pa.uuid(), nullable=nullable)
    return pa.field(
        name,
        pa.binary(16),
        nullable=nullable,
        metadata={b"ARROW:extension:name": b"arrow.uuid"},
    )


def _shredded_variant_field(name: str, typed_value_type: pa.DataType, *, nullable: bool = True) -> pa.Field:
    storage_type = pa.struct(
        [
            pa.field("metadata", pa.binary(), nullable=False, metadata={b"variant": b"true"}),
            pa.field("typed_value", typed_value_type, nullable=True),
        ]
    )
    return pa.field(
        name,
        storage_type,
        nullable=nullable,
        metadata={b"ARROW:extension:name": b"arrow.parquet.variant"},
    )


def _shredded_variant_array(typed_values: pa.Array) -> pa.Array:
    empty_meta = pa.array([b"\x01\x00\x00"] * len(typed_values), type=pa.binary())
    meta_field = pa.field("metadata", pa.binary(), nullable=False, metadata={b"variant": b"true"})
    typed_field = pa.field("typed_value", typed_values.type, nullable=True)
    return pa.StructArray.from_arrays([empty_meta, typed_values], fields=[meta_field, typed_field])


def _uuid_arrow_array(values: list[bytes | None]) -> pa.Array:
    raw = pa.array(values, type=pa.binary(16))
    if hasattr(pa, "uuid"):
        return raw.cast(pa.uuid())
    return raw


@pytest.mark.parametrize("column_mapping_mode", ["none", "name", "id"])
def test_custom_named_map_entries_and_case_insensitive_nested_structs(
    spark,
    tmp_path: Path,
    column_mapping_mode: str,
) -> None:
    """MapArray with custom key/value field names ('custom_k', 'custom_v') and reordered
    case-mismatched struct fields writes and reads back positionally without dropping entries."""
    tbl_dir = tmp_path / f"delta_custom_map_{column_mapping_mode}"
    tbl_loc = escape_sql_string_literal(str(tbl_dir))
    tbl_props = (
        f"TBLPROPERTIES ('delta.columnMapping.mode' = '{column_mapping_mode}', "
        "'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5')"
        if column_mapping_mode != "none"
        else ""
    )
    tbl_name = f"default.custom_map_{column_mapping_mode}_{uuid.uuid4().hex[:8]}"
    try:
        spark.sql(
            f"""
            CREATE TABLE {tbl_name} (
                id INT,
                payload MAP<BIGINT, STRUCT<alpha: STRING, beta: BIGINT, extra: INT>>
            )
            USING DELTA
            LOCATION '{tbl_loc}'
            {tbl_props}
            """
        )

        val_struct_type = pa.struct(
            [
                pa.field("BETA", pa.int32(), nullable=True),
                pa.field("ALPHA", pa.large_string(), nullable=True),
            ]
        )
        custom_map_type = pa.map_(
            pa.field("custom_k", pa.int32(), nullable=False),
            pa.field("custom_v", val_struct_type, nullable=True),
        )

        offsets = pa.array([0, 2, 2], type=pa.int32())
        keys = pa.array([10, 20], type=pa.int32())
        vals = pa.StructArray.from_arrays(
            [
                pa.array([100, 200], type=pa.int32()),
                pa.array(["ten", "twenty"], type=pa.large_string()),
            ],
            fields=list(val_struct_type),
        )
        map_arr = pa.MapArray.from_arrays(offsets, keys, vals, type=custom_map_type)
        arrow_tbl = pa.Table.from_arrays(
            [pa.array([1, 2], type=pa.int32()), map_arr],
            schema=pa.schema([pa.field("ID", pa.int32()), pa.field("PAYLOAD", custom_map_type)]),
        )
        arrow_src = write_arrow_file(tmp_path / f"arrow_map_{column_mapping_mode}", arrow_tbl)
        direct_rows = (
            spark.read.schema("ID INT, PAYLOAD MAP<BIGINT, STRUCT<alpha: STRING, beta: BIGINT>>")
            .format("arrow")
            .load(str(arrow_src))
            .selectExpr("ID", "PAYLOAD[10] AS p10", "PAYLOAD[20] AS p20")
            .orderBy("ID")
            .collect()
        )
        assert direct_rows == [
            Row(ID=1, p10=Row(alpha="ten", beta=100), p20=Row(alpha="twenty", beta=200)),
            Row(ID=2, p10=None, p20=None),
        ]
        spark.read.format("arrow").load(str(arrow_src)).write.format("delta").mode("append").save(str(tbl_dir))

        rows = spark.sql(f"SELECT id, payload[10], payload[20] FROM {tbl_name} ORDER BY id").collect()  # noqa: S608
        assert rows == [
            Row(
                id=1,
                **{
                    "payload[10]": Row(alpha="ten", beta=100, extra=None),
                    "payload[20]": Row(alpha="twenty", beta=200, extra=None),
                },
            ),
            Row(id=2, **{"payload[10]": None, "payload[20]": None}),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {tbl_name}")


@pytest.mark.parametrize("column_mapping_mode", ["none", "name", "id"])
def test_all_five_list_variants_dictionary_and_ree_write_into_existing_delta_table(
    spark,
    tmp_path: Path,
    column_mapping_mode: str,
) -> None:
    """All 5 Arrow List variants (including FixedSizeList size=0 & null rows and out-of-order
    ListView / LargeListView), DictionaryArray, and RunEndEncodedArray (Int16/Int32/Int64 over
    primitives & nested Structs) align cleanly when appended to an existing Delta table."""
    tbl_dir = tmp_path / f"delta_containers_{column_mapping_mode}"
    tbl_loc = escape_sql_string_literal(str(tbl_dir))
    tbl_props = (
        f"TBLPROPERTIES ('delta.columnMapping.mode' = '{column_mapping_mode}', "
        "'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5')"
        if column_mapping_mode != "none"
        else ""
    )
    tbl_name = f"default.containers_{column_mapping_mode}_{uuid.uuid4().hex[:8]}"
    try:
        spark.sql(
            f"""
            CREATE TABLE {tbl_name} (
                id INT,
                l_std ARRAY<STRUCT<a: BIGINT, b: STRING, pad: INT>>,
                l_large ARRAY<STRUCT<a: BIGINT, b: STRING>>,
                l_fixed ARRAY<STRUCT<a: BIGINT, b: STRING>>,
                l_fixed_zero ARRAY<BIGINT>,
                l_view ARRAY<STRUCT<a: BIGINT, b: STRING>>,
                l_large_view ARRAY<BIGINT>,
                dict_struct STRUCT<a: BIGINT, b: STRING, pad: INT>,
                dict_all_null STRUCT<a: BIGINT, b: STRING>,
                ree_i16 BIGINT,
                ree_i64 BIGINT,
                ree_struct STRUCT<a: BIGINT, b: STRING, pad: INT>
            )
            USING DELTA
            LOCATION '{tbl_loc}'
            {tbl_props}
            """
        )

        src_struct_type = pa.struct(
            [
                pa.field("B", pa.string_view(), nullable=True),
                pa.field("A", pa.int32(), nullable=True),
            ]
        )

        def _make_structs(pairs: list[tuple[str | None, int | None] | None]) -> pa.Array:
            b_vals = [p[0] if p is not None else None for p in pairs]
            a_vals = [p[1] if p is not None else None for p in pairs]
            mask = pa.array([p is None for p in pairs], type=pa.bool_())
            return pa.StructArray.from_arrays(
                [
                    pa.array(b_vals, type=pa.string_view()),
                    pa.array(a_vals, type=pa.int32()),
                ],
                fields=list(src_struct_type),
                mask=mask,
            )

        # 1. List
        l_std = pa.ListArray.from_arrays(
            pa.array([0, 1, 2, 2], type=pa.int32()),
            _make_structs([("x", 1), ("y", 2)]),
        )

        # 2. LargeList
        l_large = pa.LargeListArray.from_arrays(
            pa.array([0, 2, 2, 3], type=pa.int64()),
            _make_structs([("l1", 10), ("l2", 20), ("l3", 30)]),
        )

        # 3. FixedSizeList (size=2 with a null middle row) & FixedSizeList (size=0 preserving 3 rows)
        fsl_backing = _make_structs([("f1", 11), ("f2", 12), ("hidden", 99), ("hidden2", 98), ("f3", 13), ("f4", 14)])
        l_fixed = pa.FixedSizeListArray.from_arrays(
            fsl_backing,
            2,
            mask=pa.array([False, True, False], type=pa.bool_()),
        )
        # Bitmask 0b101 (0x05): rows 0 and 2 are valid empty 0-length lists; row 1 is null.
        l_fixed_zero = pa.Array.from_buffers(
            pa.list_(pa.int32(), 0),
            3,
            [pa.py_buffer(b"\x05")],
            children=[pa.array([], type=pa.int32())],
        )

        # 4. ListView (out-of-order / non-contiguous offsets + null row) & LargeListView
        lv_backing = _make_structs([("second", 200), ("unused", 999), ("first_a", 100), ("first_b", 101)])
        l_view = pa.ListViewArray.from_arrays(
            pa.array([2, 0, 0], type=pa.int32()),
            pa.array([2, 0, 1], type=pa.int32()),
            lv_backing,
            mask=pa.array([False, True, False], type=pa.bool_()),
        )
        l_large_view = pa.LargeListViewArray.from_arrays(
            pa.array([1, 0, 0], type=pa.int64()),
            pa.array([2, 0, 1], type=pa.int64()),
            pa.array([50, 60, 70], type=pa.int32()),
            mask=pa.array([False, True, False], type=pa.bool_()),
        )

        # 5. Dictionary wrapping nested struct + all-null dictionary keys
        dict_values = _make_structs([("d0", 7), ("d1", 8)])
        dict_struct = pa.DictionaryArray.from_arrays(
            pa.array([1, None, 0], type=pa.int16()),
            dict_values,
        )
        dict_all_null = pa.DictionaryArray.from_arrays(
            pa.array([None, None, None], type=pa.int8()),
            _make_structs([]),
        )

        # 6. RunEndEncoded (Int16 & Int64 over primitives, Int32 over nested Struct)
        ree_i16 = pa.RunEndEncodedArray.from_arrays(
            pa.array([2, 3], type=pa.int16()),
            pa.array([42, 99], type=pa.int32()),
        )
        ree_i64 = pa.RunEndEncodedArray.from_arrays(
            pa.array([1, 3], type=pa.int64()),
            pa.array([777, 888], type=pa.int64()),
        )
        ree_struct = pa.RunEndEncodedArray.from_arrays(
            pa.array([2, 3], type=pa.int32()),
            _make_structs([("run_a", 500), None]),
        )

        arrow_tbl = pa.Table.from_arrays(
            [
                pa.array([1, 2, 3], type=pa.int32()),
                l_std,
                l_large,
                l_fixed,
                l_fixed_zero,
                l_view,
                l_large_view,
                dict_struct,
                dict_all_null,
                ree_i16,
                ree_i64,
                ree_struct,
            ],
            names=[
                "id",
                "l_std",
                "l_large",
                "l_fixed",
                "l_fixed_zero",
                "l_view",
                "l_large_view",
                "dict_struct",
                "dict_all_null",
                "ree_i16",
                "ree_i64",
                "ree_struct",
            ],
        )
        arrow_src = write_arrow_file(tmp_path / f"arrow_containers_{column_mapping_mode}", arrow_tbl)
        spark.read.format("arrow").load(str(arrow_src)).write.format("delta").mode("append").save(str(tbl_dir))

        rows = spark.sql(f"SELECT * FROM {tbl_name} ORDER BY id").collect()  # noqa: S608
        assert len(rows) == 3

        assert rows[0].l_std == [Row(a=1, b="x", pad=None)]
        assert rows[1].l_std == [Row(a=2, b="y", pad=None)]
        assert rows[2].l_std == []

        assert rows[0].l_large == [Row(a=10, b="l1"), Row(a=20, b="l2")]
        assert rows[1].l_large == []
        assert rows[2].l_large == [Row(a=30, b="l3")]

        assert rows[0].l_fixed == [Row(a=11, b="f1"), Row(a=12, b="f2")]
        assert rows[1].l_fixed is None
        assert rows[2].l_fixed == [Row(a=13, b="f3"), Row(a=14, b="f4")]

        assert rows[0].l_fixed_zero == []
        assert rows[1].l_fixed_zero is None
        assert rows[2].l_fixed_zero == []

        assert rows[0].l_view == [Row(a=100, b="first_a"), Row(a=101, b="first_b")]
        assert rows[1].l_view is None
        assert rows[2].l_view == [Row(a=200, b="second")]

        assert rows[0].l_large_view == [60, 70]
        assert rows[1].l_large_view is None
        assert rows[2].l_large_view == [50]

        assert rows[0].dict_struct == Row(a=8, b="d1", pad=None)
        assert rows[1].dict_struct is None
        assert rows[2].dict_struct == Row(a=7, b="d0", pad=None)

        assert [r.dict_all_null for r in rows] == [None, None, None]
        assert [r.ree_i16 for r in rows] == [42, 42, 99]
        assert [r.ree_i64 for r in rows] == [777, 888, 888]
        assert rows[0].ree_struct == Row(a=500, b="run_a", pad=None)
        assert rows[1].ree_struct == Row(a=500, b="run_a", pad=None)
        assert rows[2].ree_struct is None
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {tbl_name}")


def test_uuid_leaves_across_all_containers_and_empty_struct_validity(
    spark,
    tmp_path: Path,
) -> None:
    """Arrow UUID extension leaves inside Struct/List/ListView/Dictionary/RunEndEncoded format to
    hyphenated STRING and cast cleanly to BINARY(16) (including 0-row filtered plans), and 0-field
    Arrow Struct<> preserves row count and per-row validity bitmaps when projected."""
    # 1. 0-field Struct<> row-count and validity preservation with `empty_s` projected (`0b101` = row 1 null).
    empty_struct = pa.Array.from_buffers(pa.struct([]), 3, [pa.py_buffer(b"\x05")])
    empty_tbl = pa.Table.from_arrays(
        [pa.array([10, 20, 30], type=pa.int32()), empty_struct],
        names=["id", "empty_s"],
    )
    empty_src = write_arrow_file(tmp_path / "arrow_empty_struct", empty_tbl)
    projected = (
        spark.read.schema("id INT, empty_s STRUCT<>")
        .format("arrow")
        .load(str(empty_src))
        .selectExpr("id", "empty_s IS NULL AS is_null")
        .orderBy("id")
        .collect()
    )
    assert projected == [
        Row(id=10, is_null=False),
        Row(id=20, is_null=True),
        Row(id=30, is_null=False),
    ]

    # 2. Arrow UUID extension leaves -> Delta STRING & BINARY across Struct, List, ListView, Dictionary, and REE
    u1 = uuid.UUID("12345678-1234-5678-1234-567812345678")
    u2 = uuid.UUID("abcdef01-2345-6789-abcd-ef0123456789")
    uuid_tbl_dir = tmp_path / "delta_uuid_containers"
    uuid_tbl_loc = escape_sql_string_literal(str(uuid_tbl_dir))
    uuid_tbl_name = f"default.uuid_containers_{uuid.uuid4().hex[:8]}"
    try:
        spark.sql(
            f"""
            CREATE TABLE {uuid_tbl_name} (
                id INT,
                s STRUCT<u_str: STRING, u_bin: BINARY>,
                arr ARRAY<STRING>,
                lv_arr ARRAY<STRING>,
                dict_u STRING,
                ree_u STRING
            )
            USING DELTA
            LOCATION '{uuid_tbl_loc}'
            """
        )
        s_type = pa.struct(
            [
                _uuid_arrow_field("u_str"),
                _uuid_arrow_field("u_bin"),
            ]
        )
        s_arr = pa.StructArray.from_arrays(
            [
                _uuid_arrow_array([u1.bytes, None]),
                _uuid_arrow_array([u2.bytes, None]),
            ],
            fields=list(s_type),
        )
        arr_col = pa.ListArray.from_arrays(
            pa.array([0, 2, 2], type=pa.int32()),
            _uuid_arrow_array([u1.bytes, u2.bytes]),
            type=pa.list_(_uuid_arrow_field("item")),
        )
        lv_type = pa.list_view(_uuid_arrow_field("item"))
        lv_col = pa.ListViewArray.from_arrays(
            pa.array([1, 0], type=pa.int32()),
            pa.array([1, 0], type=pa.int32()),
            _uuid_arrow_array([None, u2.bytes]),
            mask=pa.array([False, True], type=pa.bool_()),
            type=lv_type,
        )
        dict_col = pa.DictionaryArray.from_arrays(
            pa.array([0, None], type=pa.int8()),
            _uuid_arrow_array([u2.bytes]),
        )
        dict_field = (
            pa.field("dict_u", dict_col.type)
            if hasattr(pa, "uuid")
            else pa.field("dict_u", dict_col.type, metadata={b"ARROW:extension:name": b"arrow.uuid"})
        )
        ree_type = pa.run_end_encoded(pa.int32(), _uuid_arrow_type())
        ree_col = pa.RunEndEncodedArray.from_arrays(
            pa.array([2], type=pa.int32()),
            _uuid_arrow_array([u1.bytes]),
            type=ree_type,
        )
        ree_field = (
            pa.field("ree_u", ree_type)
            if hasattr(pa, "uuid")
            else pa.field("ree_u", ree_type, metadata={b"ARROW:extension:name": b"arrow.uuid"})
        )
        uuid_arrow = pa.Table.from_arrays(
            [pa.array([1, 2], type=pa.int32()), s_arr, arr_col, lv_col, dict_col, ree_col],
            schema=pa.schema(
                [
                    pa.field("id", pa.int32()),
                    pa.field("s", s_type),
                    pa.field("arr", pa.list_(_uuid_arrow_field("item"))),
                    pa.field("lv_arr", lv_type),
                    dict_field,
                    ree_field,
                ]
            ),
        )
        uuid_src = write_arrow_file(tmp_path / "arrow_uuid_src", uuid_arrow)
        # 0-row filtered write exercises 0-row `UuidCast` & `WriteContainerAlignUdf` short-circuits.
        spark.read.format("arrow").load(str(uuid_src)).where("id < 0").write.format("delta").mode("append").save(
            str(uuid_tbl_dir)
        )
        spark.read.format("arrow").load(str(uuid_src)).write.format("delta").mode("append").save(str(uuid_tbl_dir))

        rows = spark.sql(
            f"SELECT id, s, arr, lv_arr, dict_u, ree_u FROM {uuid_tbl_name} ORDER BY id"  # noqa: S608
        ).collect()
        assert rows == [
            Row(
                id=1,
                s=Row(u_str=str(u1), u_bin=bytearray(u2.bytes)),
                arr=[str(u1), str(u2)],
                lv_arr=[str(u2)],
                dict_u=str(u2),
                ree_u=str(u1),
            ),
            Row(
                id=2,
                s=Row(u_str=None, u_bin=None),
                arr=[],
                lv_arr=None,
                dict_u=None,
                ree_u=str(u1),
            ),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {uuid_tbl_name}")


def test_sliced_null_masked_containers_non_null_targets_and_arrow_timestamp_dst_fallback(
    spark,
    tmp_path: Path,
) -> None:
    """Null-masked and unreferenced backing slots in Struct, FixedSizeList, ListView, Map, and
    Dictionary do not fail non-nullable child or fallible string-to-int casts, 0-row scalar SQL
    container inserts succeed, and Arrow string/date/timestamp DST fall-back picks Spark's earlier instant."""
    nn_dir = tmp_path / "delta_non_null_masked_containers"
    nn_loc = escape_sql_string_literal(str(nn_dir))
    nn_tbl = f"default.nn_masked_{uuid.uuid4().hex[:8]}"
    try:
        spark.sql(
            f"""
            CREATE TABLE {nn_tbl} (
                id INT,
                s_slice STRUCT<x: INT NOT NULL>,
                s_top STRUCT<x: INT>,
                s_fsl ARRAY<STRUCT<x: INT NOT NULL>>,
                s_lv ARRAY<STRUCT<x: INT NOT NULL>>,
                s_map MAP<STRING, STRUCT<x: INT NOT NULL>>,
                s_dict STRUCT<x: INT>,
                s_dict_nn STRUCT<x: INT NOT NULL>
            )
            USING DELTA
            LOCATION '{nn_loc}'
            """
        )
        # 0-row `WHERE false` scalar `WriteContainerAlignUdf` short-circuit with NULL child literal.
        spark.sql(
            f"""
            INSERT INTO {nn_tbl}
            SELECT
                0,
                named_struct('x', CAST(NULL AS INT)),
                named_struct('x', CAST(NULL AS INT)),
                array(named_struct('x', CAST(NULL AS INT))),
                array(named_struct('x', CAST(NULL AS INT))),
                map('k', named_struct('x', CAST(NULL AS INT))),
                named_struct('x', CAST(NULL AS INT)),
                named_struct('x', CAST(NULL AS INT))
            WHERE false
            """
        )

        str_struct_type = pa.struct([pa.field("X", pa.string(), nullable=True)])
        # Sliced StructArray where sliced-off slot 0 holds `"unparseable"` and active rows hold `"10"`, `"11"`.
        s_slice_full = pa.StructArray.from_arrays(
            [pa.array(["unparseable", "10", "11"], type=pa.string())],
            fields=list(str_struct_type),
            mask=pa.array([True, False, False], type=pa.bool_()),
        )
        s_slice = s_slice_full.slice(1, 2)
        # Row 1 is a null outer struct whose underlying child buffer holds `"unparseable"`.
        s_top = pa.StructArray.from_arrays(
            [pa.array(["10", "unparseable"], type=pa.string())],
            fields=list(str_struct_type),
            mask=pa.array([False, True], type=pa.bool_()),
        )
        # FixedSizeList size=1 where row 1 is null and its backing slot holds `None`.
        s_fsl = pa.FixedSizeListArray.from_arrays(
            pa.StructArray.from_arrays([pa.array(["20", None], type=pa.string())], fields=list(str_struct_type)),
            1,
            mask=pa.array([False, True], type=pa.bool_()),
        )
        # ListView where backing slot 0 is unreferenced and holds `"dead_slot"`, row 0 views slot 1, row 1 is null.
        s_lv = pa.ListViewArray.from_arrays(
            pa.array([1, 0], type=pa.int32()),
            pa.array([1, 0], type=pa.int32()),
            pa.StructArray.from_arrays(
                [pa.array(["dead_slot", "30"], type=pa.string())],
                fields=list(str_struct_type),
            ),
            mask=pa.array([False, True], type=pa.bool_()),
        )
        # MapArray where row 1 is a null map (`0b01`) whose backing entry [1..2] holds `x = None`.
        map_type = pa.map_(pa.field("k", pa.string(), nullable=False), pa.field("v", str_struct_type, nullable=True))
        map_entries = pa.StructArray.from_arrays(
            [
                pa.array(["m1", "masked_m2"], type=pa.string()),
                pa.StructArray.from_arrays([pa.array(["40", None], type=pa.string())], fields=list(str_struct_type)),
            ],
            fields=[map_type.key_field, map_type.item_field],
        )
        s_map = pa.Array.from_buffers(
            map_type,
            2,
            [pa.py_buffer(b"\x01"), pa.array([0, 1, 2], type=pa.int32()).buffers()[1]],
            children=[map_entries],
        )
        # DictionaryArray where dictionary index 0 is unreferenced (`"unused_bad"`) and row 1 is null.
        dict_values = pa.StructArray.from_arrays(
            [pa.array(["unused_bad", "50"], type=pa.string())],
            fields=list(str_struct_type),
        )
        s_dict = pa.DictionaryArray.from_arrays(pa.array([1, None], type=pa.int8()), dict_values)
        # DictionaryArray into `STRUCT<x: INT NOT NULL>` where unreferenced slot 0 holds `"unused_bad"`.
        s_dict_nn = pa.DictionaryArray.from_arrays(pa.array([1, 1], type=pa.int8()), dict_values)
        nn_arrow = pa.Table.from_arrays(
            [pa.array([1, 2], type=pa.int32()), s_slice, s_top, s_fsl, s_lv, s_map, s_dict, s_dict_nn],
            names=["id", "s_slice", "s_top", "s_fsl", "s_lv", "s_map", "s_dict", "s_dict_nn"],
        )
        nn_src = write_arrow_file(tmp_path / "arrow_nn_masked_src", nn_arrow)
        nn_df = spark.read.format("arrow").load(str(nn_src))
        # Path-based `.save(path)` enforces `allowImplicitConversions = false` and rejects String -> Int leaves.
        with pytest.raises(Exception, match="Schema mismatch"):
            nn_df.write.format("delta").mode("append").save(str(nn_dir))
        nn_df.write.format("delta").mode("append").saveAsTable(nn_tbl)

        nn_rows = spark.sql(f"SELECT * FROM {nn_tbl} ORDER BY id").collect()  # noqa: S608
        assert nn_rows == [
            Row(
                id=1,
                s_slice=Row(x=10),
                s_top=Row(x=10),
                s_fsl=[Row(x=20)],
                s_lv=[Row(x=30)],
                s_map={"m1": Row(x=40)},
                s_dict=Row(x=50),
                s_dict_nn=Row(x=50),
            ),
            Row(
                id=2,
                s_slice=Row(x=11),
                s_top=None,
                s_fsl=None,
                s_lv=None,
                s_map=None,
                s_dict=None,
                s_dict_nn=Row(x=50),
            ),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {nn_tbl}")

    # Arrow nested string/date/non-us-timestamp -> Delta TIMESTAMP conversion including DST fall-back
    # (`2024-11-03 01:30:00` in `America/Los_Angeles` resolves to the earlier PDT `-07:00` instant = 1730622600).
    dst_dir = tmp_path / "delta_dst_fallback_containers"
    dst_loc = escape_sql_string_literal(str(dst_dir))
    dst_tbl = f"default.dst_containers_{uuid.uuid4().hex[:8]}"
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
        spark.sql(
            f"""
            CREATE TABLE {dst_tbl} (
                id INT,
                s STRUCT<
                    from_ntz: TIMESTAMP,
                    from_str: TIMESTAMP,
                    from_date: TIMESTAMP,
                    from_ms_utc: TIMESTAMP
                >,
                arr ARRAY<STRUCT<
                    from_ntz: TIMESTAMP,
                    from_str: TIMESTAMP,
                    from_date: TIMESTAMP,
                    from_ms_utc: TIMESTAMP
                >>
            )
            USING DELTA
            LOCATION '{dst_loc}'
            """
        )
        dst_struct = pa.StructArray.from_arrays(
            [
                pa.array([datetime(2024, 11, 3, 1, 30, 0)], type=pa.timestamp("us")),  # noqa: DTZ001
                pa.array(["2024-11-03 01:30:00"], type=pa.string_view()),
                pa.array([date(2024, 7, 15)], type=pa.date32()),
                pa.array([datetime(2024, 11, 3, 8, 30, 0, tzinfo=timezone.utc)], type=pa.timestamp("ms", tz="UTC")),
            ],
            names=["from_ntz", "from_str", "from_date", "from_ms_utc"],
        )
        dst_arr = pa.ListArray.from_arrays(pa.array([0, 1], type=pa.int32()), dst_struct)
        dst_arrow = pa.Table.from_arrays(
            [pa.array([1], type=pa.int32()), dst_struct, dst_arr],
            names=["id", "s", "arr"],
        )
        dst_src = write_arrow_file(tmp_path / "arrow_dst_src", dst_arrow)
        dst_df = spark.read.format("arrow").load(str(dst_src))
        with pytest.raises(Exception, match="Schema mismatch"):
            dst_df.write.format("delta").mode("append").save(str(dst_dir))
        dst_df.write.format("delta").mode("append").saveAsTable(dst_tbl)

        epoch_row = spark.sql(
            f"""
            SELECT
                unix_timestamp(s.from_ntz) AS ntz_ep,
                unix_timestamp(s.from_str) AS str_ep,
                unix_timestamp(s.from_date) AS date_ep,
                unix_timestamp(s.from_ms_utc) AS ms_ep,
                unix_timestamp(arr[0].from_ntz) AS arr_ntz_ep,
                unix_timestamp(arr[0].from_str) AS arr_str_ep,
                unix_timestamp(arr[0].from_date) AS arr_date_ep,
                unix_timestamp(arr[0].from_ms_utc) AS arr_ms_ep
            FROM {dst_tbl}
            """  # noqa: S608
        ).first()
        expected_epochs = (
            1730622600,
            1730622600,
            1721026800,
            1730622600,
        )
        assert (epoch_row.ntz_ep, epoch_row.str_ep, epoch_row.date_ep, epoch_row.ms_ep) == expected_epochs
        assert (
            epoch_row.arr_ntz_ep,
            epoch_row.arr_str_ep,
            epoch_row.arr_date_ep,
            epoch_row.arr_ms_ep,
        ) == expected_epochs
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)
        spark.sql(f"DROP TABLE IF EXISTS {dst_tbl}")


def test_shredded_variant_inside_map_list_and_struct_round_trips(
    spark,
    tmp_path: Path,
) -> None:
    """Shredded Variant inside Struct/Array/Map unshreds cleanly on write into unshredded
    target tables even with case-mismatched column and nested field names."""
    view_name = f"var_shred_src_{uuid.uuid4().hex[:8]}"
    dst_name = f"default.var_unshred_dst_{uuid.uuid4().hex[:8]}"
    dst_dir = tmp_path / "var_unshred_dst"
    dst_loc = escape_sql_string_literal(str(dst_dir))
    try:
        inner_v_field = _shredded_variant_field("inner_v", pa.string())
        s_arr = pa.StructArray.from_arrays(
            [_shredded_variant_array(pa.array(["ok"], type=pa.string()))],
            fields=[inner_v_field],
        )
        arr_elem_field = _shredded_variant_field("item", pa.int64())
        arr_col = pa.ListArray.from_arrays(
            pa.array([0, 2], type=pa.int32()),
            _shredded_variant_array(pa.array([10, 20], type=pa.int64())),
            type=pa.list_(arr_elem_field),
        )
        mp_type = pa.map_(
            pa.field("custom_k", pa.string(), nullable=False),
            _shredded_variant_field("custom_v", pa.bool_()),
        )
        mp_col = pa.MapArray.from_arrays(
            pa.array([0, 1], type=pa.int32()),
            pa.array(["m1"], type=pa.string()),
            _shredded_variant_array(pa.array([True], type=pa.bool_())),
            type=mp_type,
        )
        shredded_tbl = pa.Table.from_arrays(
            [
                pa.array([1], type=pa.int32()),
                _shredded_variant_array(pa.array([42], type=pa.int64())),
                s_arr,
                arr_col,
                mp_col,
            ],
            schema=pa.schema(
                [
                    pa.field("id", pa.int32()),
                    _shredded_variant_field("v", pa.int64()),
                    pa.field("s", pa.struct([inner_v_field])),
                    pa.field("arr", pa.list_(arr_elem_field)),
                    pa.field("mp", mp_type),
                ]
            ),
        )
        arrow_src = write_arrow_file(tmp_path / "arrow_shredded_variants", shredded_tbl)

        spark.sql(
            f"""
            CREATE TABLE {dst_name} (
                ID INT,
                V VARIANT,
                S STRUCT<INNER_V: VARIANT>,
                ARR ARRAY<VARIANT>,
                MP MAP<STRING, VARIANT>
            )
            USING DELTA
            LOCATION '{dst_loc}'
            """
        )
        shredded_df = spark.read.format("arrow").load(str(arrow_src))
        shredded_df.write.format("delta").mode("append").save(str(dst_dir))
        shredded_df.createOrReplaceTempView(view_name)
        spark.sql(f"INSERT INTO {dst_name} SELECT 2, v, s, arr, mp FROM {view_name}")  # noqa: S608

        out = spark.sql(
            f"""
            SELECT
                ID,
                to_json(V) AS v_json,
                to_json(S.INNER_V) AS s_json,
                to_json(ARR[0]) AS arr0_json,
                to_json(ARR[1]) AS arr1_json,
                to_json(MP['m1']) AS mp_json
            FROM {dst_name}
            ORDER BY ID
            """  # noqa: S608
        ).collect()
        assert out == [
            Row(ID=1, v_json="42", s_json='"ok"', arr0_json="10", arr1_json="20", mp_json="true"),
            Row(ID=2, v_json="42", s_json='"ok"', arr0_json="10", arr1_json="20", mp_json="true"),
        ]
    finally:
        spark.sql(f"DROP VIEW IF EXISTS {view_name}")
        spark.sql(f"DROP TABLE IF EXISTS {dst_name}")
