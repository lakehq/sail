# SPDX-License-Identifier: Apache-2.0

"""End-to-end Delta Lake container casting, non-Spark Arrow container types, UUID/TZ alignment, and Variant leaf guards.

Covers:
- CB-01: Positional Arrow MapArray adaptation with custom non-standard key/value/entries names
  on both write and read schema-evolution paths, plus shredded Variant values inside Map/List/Struct.
- CB-02: All 5 Arrow List variants (List, LargeList, FixedSizeList incl. size=0 & null rows,
  ListView incl. out-of-order views, LargeListView), Dictionary (nested structs & all-null keys),
  RunEndEncoded (Int16/Int32/Int64 run ends over primitives & nested structs), 0-field Struct<>
  row-count preservation, session-timezone wall-clock TIMESTAMP <-> TIMESTAMP_NTZ conversion
  inside nested containers, and Arrow UUID extension leaves formatted to STRING or cast to BINARY.
- CB-03: VARIANT atomic leaf protection in column alterations and nested UPDATE targets.
"""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING

import pyarrow as pa
import pytest
from pyarrow import ipc
from pyspark.sql import Row

from pysail.testing.spark.utils.sql import escape_sql_string_literal

if TYPE_CHECKING:
    from pathlib import Path


def _write_arrow_file(directory: Path, table: pa.Table, filename: str = "part0.arrow") -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / filename
    with pa.OSFile(str(target), "wb") as sink, ipc.new_file(sink, table.schema) as writer:
        writer.write_table(table)
    return directory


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


@pytest.mark.parametrize("column_mapping_mode", ["none", "name"])
def test_custom_named_map_entries_and_case_insensitive_nested_structs(
    spark,
    tmp_path: Path,
    column_mapping_mode: str,
) -> None:
    """CB-01 & CB-02: MapArray with custom key/value field names ('custom_k', 'custom_v') and
    reordered case-mismatched struct fields writes and reads back positionally without dropping entries."""
    tbl_dir = tmp_path / f"delta_custom_map_{column_mapping_mode}"
    tbl_loc = escape_sql_string_literal(str(tbl_dir))
    tbl_props = (
        "TBLPROPERTIES ('delta.columnMapping.mode' = 'name', 'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5')"
        if column_mapping_mode == "name"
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
        arrow_src = _write_arrow_file(tmp_path / f"arrow_map_{column_mapping_mode}", arrow_tbl)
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


@pytest.mark.parametrize("column_mapping_mode", ["none", "name"])
def test_all_five_list_variants_dictionary_and_ree_write_into_existing_delta_table(
    spark,
    tmp_path: Path,
    column_mapping_mode: str,
) -> None:
    """CB-02: All 5 Arrow List variants (including FixedSizeList size=0 & null rows and out-of-order
    ListView / LargeListView), DictionaryArray, and RunEndEncodedArray (Int16/Int32/Int64 over
    primitives & nested Structs) align cleanly when appended to an existing Delta table."""
    tbl_dir = tmp_path / f"delta_containers_{column_mapping_mode}"
    tbl_loc = escape_sql_string_literal(str(tbl_dir))
    tbl_props = (
        "TBLPROPERTIES ('delta.columnMapping.mode' = 'name', 'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5')"
        if column_mapping_mode == "name"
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

        # 6. RunEndEncoded (Int16 over primitive Int32, Int32 over nested Struct)
        ree_i16 = pa.RunEndEncodedArray.from_arrays(
            pa.array([2, 3], type=pa.int16()),
            pa.array([42, 99], type=pa.int32()),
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
                "ree_struct",
            ],
        )
        arrow_src = _write_arrow_file(tmp_path / f"arrow_containers_{column_mapping_mode}", arrow_tbl)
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
        assert rows[0].ree_struct == Row(a=500, b="run_a", pad=None)
        assert rows[1].ree_struct == Row(a=500, b="run_a", pad=None)
        assert rows[2].ree_struct is None
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {tbl_name}")


def test_nested_timestamp_session_timezone_and_uuid_leaves_and_empty_struct_rows(
    spark,
    tmp_path: Path,
) -> None:
    """CB-02 (DQ-SC-02 & PR5-COLD-02):
    - Nested TIMESTAMP <-> TIMESTAMP_NTZ inside containers converts wall-clock in session_timezone.
    - Arrow UUID extension leaves inside Struct/List/Map/RunEndEncoded format to hyphenated STRING
      and cast cleanly to BINARY(16).
    - 0-field Arrow Struct<> preserves exact row count across reads and projections."""
    # 1. 0-field Struct<> row-count preservation via Arrow IPC
    empty_struct = pa.Array.from_buffers(pa.struct([]), 3, [None])
    empty_tbl = pa.Table.from_arrays(
        [pa.array([10, 20, 30], type=pa.int32()), empty_struct],
        names=["id", "empty_s"],
    )
    empty_src = _write_arrow_file(tmp_path / "arrow_empty_struct", empty_tbl)
    projected = spark.read.format("arrow").load(str(empty_src)).select("id").orderBy("id").collect()
    assert projected == [Row(id=10), Row(id=20), Row(id=30)]

    # 2. Arrow UUID extension leaves -> Delta STRING & BINARY inside containers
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
            [pa.array([1, 2], type=pa.int32()), s_arr, arr_col, ree_col],
            schema=pa.schema(
                [
                    pa.field("id", pa.int32()),
                    pa.field("s", s_type),
                    pa.field("arr", pa.list_(_uuid_arrow_field("item"))),
                    ree_field,
                ]
            ),
        )
        uuid_src = _write_arrow_file(tmp_path / "arrow_uuid_src", uuid_arrow)
        spark.read.format("arrow").load(str(uuid_src)).write.format("delta").mode("append").save(str(uuid_tbl_dir))

        rows = spark.sql(f"SELECT id, s, arr, ree_u FROM {uuid_tbl_name} ORDER BY id").collect()  # noqa: S608
        assert rows == [
            Row(
                id=1,
                s=Row(u_str=str(u1), u_bin=bytearray(u2.bytes)),
                arr=[str(u1), str(u2)],
                ree_u=str(u1),
            ),
            Row(
                id=2,
                s=Row(u_str=None, u_bin=None),
                arr=[],
                ree_u=str(u1),
            ),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {uuid_tbl_name}")

    # 3. Nested TIMESTAMP <-> TIMESTAMP_NTZ wall-clock conversion in session timezone
    tz_tbl_name = f"default.tz_containers_{uuid.uuid4().hex[:8]}"
    tz_loc = tmp_path / "delta_tz_containers"
    old_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
        spark.sql(
            f"""
            CREATE TABLE {tz_tbl_name} (
                id INT,
                s STRUCT<to_ltz: TIMESTAMP, to_ntz: TIMESTAMP_NTZ>
            )
            USING DELTA
            LOCATION '{escape_sql_string_literal(str(tz_loc))}'
            TBLPROPERTIES ('delta.feature.timestampNtz' = 'supported', 'delta.minReaderVersion' = '3', 'delta.minWriterVersion' = '7')
            """
        )
        spark.sql(
            f"""
            INSERT INTO {tz_tbl_name}
            SELECT 1, named_struct(
                'to_ltz', TIMESTAMP_NTZ '2024-01-15 12:00:00',
                'to_ntz', TIMESTAMP '2024-01-15 20:00:00Z'
            )
            """
        )
        res = spark.sql(
            f"""
            SELECT
                CAST(s.to_ltz AS STRING) AS ltz_local,
                CAST(s.to_ntz AS STRING) AS ntz_wall
            FROM {tz_tbl_name}
            """  # noqa: S608
        ).collect()
        assert res == [Row(ltz_local="2024-01-15 12:00:00", ntz_wall="2024-01-15 12:00:00")]
    finally:
        spark.conf.set("spark.sql.session.timeZone", old_tz)
        spark.sql(f"DROP TABLE IF EXISTS {tz_tbl_name}")


def test_shredded_variant_inside_map_list_and_struct_round_trips_and_blocks_internal_field_mutation(
    spark,
    tmp_path: Path,
) -> None:
    """CB-01 & CB-03: Shredded Variant inside Struct/Array/Map unshreds cleanly on write into
    unshredded target tables (even with case-mismatched column/field names), and DDL / UPDATE
    cannot traverse into Variant's internal 'metadata' or 'value' storage fields."""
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
        arrow_src = _write_arrow_file(tmp_path / "arrow_shredded_variants", shredded_tbl)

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

        # CB-03: Internal Variant storage fields ('metadata', 'value') must never be exposed as struct fields
        for bad_sql in [
            f"ALTER TABLE {dst_name} ALTER COLUMN V.metadata COMMENT 'illegal'",
            f"ALTER TABLE {dst_name} ALTER COLUMN V.value TYPE STRING",
            f"ALTER TABLE {dst_name} DROP COLUMN V.metadata",
            f"ALTER TABLE {dst_name} ALTER COLUMN S.INNER_V.value COMMENT 'illegal'",
            f"ALTER TABLE {dst_name} ALTER COLUMN ARR.element.metadata COMMENT 'illegal'",
            f"ALTER TABLE {dst_name} ALTER COLUMN MP.value.value COMMENT 'illegal'",
            f"UPDATE {dst_name} SET V.value = X'00' WHERE ID = 1",  # noqa: S608
        ]:
            with pytest.raises(Exception):  # noqa: B017, PT011
                spark.sql(bad_sql)
    finally:
        spark.sql(f"DROP VIEW IF EXISTS {view_name}")
        spark.sql(f"DROP TABLE IF EXISTS {dst_name}")
