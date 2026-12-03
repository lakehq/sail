# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import base64
import decimal
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq

if TYPE_CHECKING:
    from pathlib import Path

NARROW_KEYS = {
    "int8": pa.int8(),
    "uint8": pa.uint8(),
    "int16": pa.int16(),
    "uint16": pa.uint16(),
}

_BATCH_COUNT = 3
_BATCH_ROWS = 100
_TOTAL_ROWS = _BATCH_COUNT * _BATCH_ROWS
_TRUE_FLAG_ROWS = _TOTAL_ROWS // 2
_SAMPLE_ROW_ID = 250
_LAST_ROW_ID = _TOTAL_ROWS - 1
_LIST_WIDTH = 2
_FSB_WIDTH = 4
_DEC_PRECISION = 10
_DEC_SCALE = 2
_I64_SCALE = 10
_U32_OFFSET = 10
_U32_MAX = 2**32 - 1
_DECIMAL_DIVISOR = 100
_TIMESTAMP_BASE_US = 1_700_000_000_000_000
_MICROS_PER_SEC = 1_000_000


def encode_arrow_schema(schema: pa.Schema) -> str:
    return base64.b64encode(schema.serialize().to_pybytes()).decode()


def write_narrow_and_special_dictionary_parquet(path: Path, key_type: pa.DataType, *, include_u32: bool = False) -> int:
    """Writes a 300-row Parquet file across 3 batches (> UInt8 max 256) with narrow
    and non-byte-array dictionary columns across scalar and nested containers.
    """
    batches = []
    for batch_idx in range(_BATCH_COUNT):
        base = batch_idx * _BATCH_ROWS
        keys = pa.array(range(_BATCH_ROWS), type=key_type)
        bool_keys = pa.array([i % _LIST_WIDTH for i in range(_BATCH_ROWS)], type=key_type)
        list_keys = pa.array([i % _BATCH_ROWS for i in range(_LIST_WIDTH * _BATCH_ROWS)], type=key_type)
        offsets = pa.array(range(0, _LIST_WIDTH * _BATCH_ROWS + 1, _LIST_WIDTH), type=pa.int32())
        large_offsets = pa.array(range(0, _LIST_WIDTH * _BATCH_ROWS + 1, _LIST_WIDTH), type=pa.int64())
        map_offsets = pa.array(range(_BATCH_ROWS + 1), type=pa.int32())

        str_dict = pa.DictionaryArray.from_arrays(
            keys, pa.array([f"s_{base + i}" for i in range(_BATCH_ROWS)], pa.string())
        )
        lstr_dict = pa.DictionaryArray.from_arrays(
            keys, pa.array([f"ls_{base + i}" for i in range(_BATCH_ROWS)], pa.large_string())
        )
        bin_dict = pa.DictionaryArray.from_arrays(
            keys, pa.array([f"b_{base + i}".encode() for i in range(_BATCH_ROWS)], pa.binary())
        )
        fsb_dict = pa.DictionaryArray.from_arrays(
            keys, pa.array([(base + i).to_bytes(_FSB_WIDTH, "big") for i in range(_BATCH_ROWS)], pa.binary(_FSB_WIDTH))
        )
        bool_dict = pa.DictionaryArray.from_arrays(bool_keys, pa.array([False, True], pa.bool_()))
        i64_dict = pa.DictionaryArray.from_arrays(
            keys, pa.array([(base + i) * _I64_SCALE for i in range(_BATCH_ROWS)], pa.int64())
        )
        dec_dict = pa.DictionaryArray.from_arrays(
            keys,
            pa.array(
                [decimal.Decimal(base + i) / _DECIMAL_DIVISOR for i in range(_BATCH_ROWS)],
                pa.decimal128(_DEC_PRECISION, _DEC_SCALE),
            ),
        )
        ts_dict = pa.DictionaryArray.from_arrays(
            keys,
            pa.array(
                [_TIMESTAMP_BASE_US + (base + i) * _MICROS_PER_SEC for i in range(_BATCH_ROWS)],
                pa.timestamp("us", "UTC"),
            ),
        )
        list_str_dict = pa.DictionaryArray.from_arrays(
            list_keys, pa.array([f"item_{base + i}" for i in range(_BATCH_ROWS)], pa.string())
        )
        map_key_dict = pa.DictionaryArray.from_arrays(
            keys, pa.array([f"k_{base + i}" for i in range(_BATCH_ROWS)], pa.string())
        )
        map_val_dict = pa.DictionaryArray.from_arrays(
            keys, pa.array([base + i for i in range(_BATCH_ROWS)], pa.int64())
        )

        columns = {
            "id": pa.array(range(base, base + _BATCH_ROWS), pa.int64()),
            "s": str_dict,
            "ls": lstr_dict,
            "b": bin_dict,
            "fsb": fsb_dict,
            "flag": bool_dict,
            "i64": i64_dict,
            "dec": dec_dict,
            "ts": ts_dict,
            "st": pa.StructArray.from_arrays([str_dict, bool_dict], names=["x", "y"]),
            "lst": pa.ListArray.from_arrays(offsets, list_str_dict),
            "llst": pa.LargeListArray.from_arrays(large_offsets, list_str_dict),
            "fsl": pa.FixedSizeListArray.from_arrays(list_str_dict, _LIST_WIDTH),
            "mp": pa.MapArray.from_arrays(map_offsets, map_key_dict, map_val_dict),
        }
        if include_u32:
            u32_vals = [
                _U32_MAX if (batch_idx == _BATCH_COUNT - 1 and i == _BATCH_ROWS - 1) else _U32_OFFSET + base + i
                for i in range(_BATCH_ROWS)
            ]
            columns["u32"] = pa.DictionaryArray.from_arrays(keys, pa.array(u32_vals, pa.uint32()))

        batches.append(pa.RecordBatch.from_pydict(columns))

    with pq.ParquetWriter(path, batches[0].schema) as writer:
        for batch in batches:
            writer.write_batch(batch, row_group_size=_TOTAL_ROWS)
    return _TOTAL_ROWS


def assert_narrow_and_special_dictionary_scan(df) -> None:
    expected_i64_sum = sum(i * _I64_SCALE for i in range(_TOTAL_ROWS))
    row = df.selectExpr(
        "count(*)",
        "count(distinct s)",
        "count(distinct ls)",
        "sum(i64)",
        "sum(CASE WHEN flag THEN 1 ELSE 0 END)",
        "max(dec)",
        f"max(mp['k_{_LAST_ROW_ID}'])",
    ).collect()[0]
    assert tuple(row) == (
        _TOTAL_ROWS,
        _TOTAL_ROWS,
        _TOTAL_ROWS,
        expected_i64_sum,
        _TRUE_FLAG_ROWS,
        decimal.Decimal("2.99"),
        _LAST_ROW_ID,
    )
    assert df.where(f"id = {_SAMPLE_ROW_ID}").selectExpr("s", "st.x", "lst[0]", "llst[1]", "fsl[0]").collect() == [
        ("s_250", "s_250", "item_200", "item_201", "item_200")
    ]


def write_hinted_view_dictionary_parquet(path: Path) -> int:
    """Writes a 300-row Parquet file whose ARROW:schema embeds Utf8View, BinaryView,
    ListView, LargeListView, and RunEndEncoded wrapping narrow dictionaries.
    """
    physical = pa.table(
        {
            "id": pa.array(range(_TOTAL_ROWS), pa.int64()),
            "sv": pa.array([f"sv_{i}" for i in range(_TOTAL_ROWS)], pa.string()),
            "bv": pa.array([f"bv_{i}".encode() for i in range(_TOTAL_ROWS)], pa.binary()),
            "lv": pa.array([[f"lv_{i}"] for i in range(_TOTAL_ROWS)], pa.list_(pa.string())),
            "llv": pa.array([[f"llv_{i}"] for i in range(_TOTAL_ROWS)], pa.large_list(pa.string())),
            "ree": pa.array([f"ree_{i}" for i in range(_TOTAL_ROWS)], pa.string()),
        }
    )
    dict_i8_str = pa.dictionary(pa.int8(), pa.string())
    hint = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("sv", pa.dictionary(pa.int8(), pa.string_view())),
            pa.field("bv", pa.dictionary(pa.uint8(), pa.binary_view())),
            pa.field("lv", pa.list_view(dict_i8_str)),
            pa.field("llv", pa.large_list_view(dict_i8_str)),
            pa.field("ree", pa.run_end_encoded(pa.int16(), dict_i8_str)),
        ]
    )
    with pq.ParquetWriter(path, physical.schema, store_schema=False) as writer:
        writer.add_key_value_metadata({"ARROW:schema": encode_arrow_schema(hint)})
        writer.write_table(physical, row_group_size=_TOTAL_ROWS)
    return _TOTAL_ROWS


def assert_hinted_view_dictionary_scan(df) -> None:
    assert df.selectExpr("count(*)", "count(distinct sv)", "count(distinct ree)").collect() == [
        (_TOTAL_ROWS, _TOTAL_ROWS, _TOTAL_ROWS)
    ]
    assert df.where(f"id = {_LAST_ROW_ID}").selectExpr(
        "sv", "decode(bv, 'UTF-8')", "lv[0]", "llv[0]", "ree"
    ).collect() == [("sv_299", "bv_299", "lv_299", "llv_299", "ree_299")]


def write_field_id_narrow_dictionary_parquet(
    path: Path,
    *,
    id_name: str,
    str_name: str,
    struct_name: str,
    inner_str_name: str,
    inner_bool_name: str,
    prefix: str,
) -> int:
    """Writes a 300-row narrow-Int8 dictionary Parquet file with PARQUET:field_id metadata
    on scalar and nested struct dictionary fields (field IDs 1..5).
    """
    struct_type = pa.struct(
        [
            pa.field(inner_str_name, pa.dictionary(pa.int8(), pa.string()), metadata={b"PARQUET:field_id": b"4"}),
            pa.field(inner_bool_name, pa.dictionary(pa.int8(), pa.bool_()), metadata={b"PARQUET:field_id": b"5"}),
        ]
    )
    arrow_schema = pa.schema(
        [
            pa.field(id_name, pa.int64(), metadata={b"PARQUET:field_id": b"1"}),
            pa.field(str_name, pa.dictionary(pa.int8(), pa.string()), metadata={b"PARQUET:field_id": b"2"}),
            pa.field(struct_name, struct_type, metadata={b"PARQUET:field_id": b"3"}),
        ]
    )
    batches = []
    for batch_idx in range(_BATCH_COUNT):
        base = batch_idx * _BATCH_ROWS
        keys = pa.array(range(_BATCH_ROWS), type=pa.int8())
        bool_keys = pa.array([i % _LIST_WIDTH for i in range(_BATCH_ROWS)], type=pa.int8())
        s_dict = pa.DictionaryArray.from_arrays(
            keys, pa.array([f"{prefix}_{base + i}" for i in range(_BATCH_ROWS)], pa.string())
        )
        y_dict = pa.DictionaryArray.from_arrays(bool_keys, pa.array([False, True], pa.bool_()))
        st_arr = pa.StructArray.from_arrays([s_dict, y_dict], fields=list(struct_type))
        batches.append(
            pa.RecordBatch.from_arrays(
                [pa.array(range(base, base + _BATCH_ROWS), pa.int64()), s_dict, st_arr],
                schema=arrow_schema,
            )
        )
    with pq.ParquetWriter(path, arrow_schema) as writer:
        for batch in batches:
            writer.write_batch(batch, row_group_size=_TOTAL_ROWS)
    return _TOTAL_ROWS
