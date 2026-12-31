# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import base64
import ctypes
import datetime
import os
import re
import struct
import sys
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyarrow as pa
import yaml

import pysail
from pysail.testing.spark.utils.plan import normalize_plan_text

PARQUET_MAGIC = b"PAR1"
FSCTL_SET_SPARSE = 0x000900C4
SPARSE_CHECK_MIN_LOGICAL_BYTES = 16 * 1024 * 1024
EPOCH_DATE = datetime.date(1970, 1, 1)

SPARSE_DATA_DIR = Path(__file__).resolve().parent / "data"


def sparse_metadata_yaml_path(benchmark: str, scale_factor: int) -> Path:
    return SPARSE_DATA_DIR / f"{benchmark}_sf{scale_factor}_metadata.yaml"


_FILE_GROUPS_RE = re.compile(r"file_groups=\{(\d+\s+groups?):\s*(\[.*?\])\}(?=,|\s|$)")
_PARQUET_SLICE_RE = re.compile(r"([^,\[\]\s/\\]+\.parquet)(:\d+\.\.\d+)?")
_DECIMAL_TYPE_RE = re.compile(r"^decimal128\(\s*(\d+)\s*,\s*(-?\d+)\s*\)$")

# Thrift Compact Protocol type markers (https://github.com/apache/parquet-format)
_FT_STOP = 0
_FT_BOOL_TRUE = 1
_FT_BOOL_FALSE = 2
_FT_I16 = 4
_FT_I32 = 5
_FT_I64 = 6
_FT_BINARY = 8
_FT_LIST = 9
_FT_STRUCT = 12

_ET_I32 = 5
_ET_BINARY = 8
_ET_STRUCT = 12

_VARINT_CONT_BIT = 0x80
_THRIFT_MAX_INLINE_DELTA = 15
_THRIFT_MAX_INLINE_LIST_LEN = 15
_MAX_INT32_DECIMAL_PRECISION = 9
_MAX_INT64_DECIMAL_PRECISION = 18
_MAX_I16_ORDINAL = 32767

# Parquet Thrift enum values
_PT_INT32 = 1
_PT_INT64 = 2
_PT_BYTE_ARRAY = 6

_CT_UTF8 = 0
_CT_DECIMAL = 5
_CT_DATE = 6

_REP_REQUIRED = 0
_REP_OPTIONAL = 1

_ENC_PLAIN = 0
_ENC_RLE = 3
_ENC_RLE_DICTIONARY = 8

_CODEC_MAP = {
    "UNCOMPRESSED": 0,
    "SNAPPY": 1,
    "GZIP": 2,
    "LZO": 3,
    "BROTLI": 4,
    "LZ4": 5,
    "ZSTD": 6,
    "LZ4_RAW": 7,
}


class SparseFileUnsupportedError(RuntimeError):
    """Raised when the target filesystem cannot materialize sparse files without zero-filling."""


@dataclass(frozen=True)
class SparseDataset:
    scale_factor: float
    directory: Path
    tables: tuple[str, ...]


@dataclass(frozen=True)
class _ParsedColumnSpec:
    name: str
    arrow_field: pa.Field
    physical_type: int
    nullable: bool
    field_id: int
    converted_type: int | None
    scale: int | None
    precision: int | None
    logical_type_bytes: bytes | None


@dataclass(frozen=True)
class _CompiledColumnTemplate:
    compressed_size: int
    uncompressed_size: int
    dict_bytes: int | None
    prefix_bytes: bytes
    suffix_bytes: bytes


@dataclass(frozen=True)
class _CompiledRowGroupTemplate:
    num_rows: int
    total_uncompressed_size: int
    total_compressed_size: int
    columns: tuple[_CompiledColumnTemplate, ...]


def _uvarint(n: int) -> bytes:
    if n < _VARINT_CONT_BIT:
        return bytes((n,))
    out = bytearray()
    while n >= _VARINT_CONT_BIT:
        out.append((n & 0x7F) | _VARINT_CONT_BIT)
        n >>= 7
    out.append(n)
    return bytes(out)


def _zigzag_varint(val: int) -> bytes:
    zz = (val << 1) ^ (-1 if val < 0 else 0)
    return _uvarint(zz)


def _field_header(field_type: int, field_id: int, last_field_id: int) -> bytes:
    delta = field_id - last_field_id
    if 1 <= delta <= _THRIFT_MAX_INLINE_DELTA:
        return bytes(((delta << 4) | field_type,))
    return bytes((field_type,)) + _zigzag_varint(field_id)


def _list_header(elem_type: int, size: int) -> bytes:
    if size < _THRIFT_MAX_INLINE_LIST_LEN:
        return bytes(((size << 4) | elem_type,))
    return bytes((0xF0 | elem_type,)) + _uvarint(size)


def _binary(data: bytes) -> bytes:
    return _uvarint(len(data)) + data


def _parse_column_spec(raw_col: dict[str, Any]) -> _ParsedColumnSpec:
    name = str(raw_col["name"])
    type_str = str(raw_col["type"]).strip()
    nullable = bool(raw_col["nullable"])
    field_id = int(raw_col["field_id"])
    field_meta = {"PARQUET:field_id": str(field_id)}

    if type_str == "int32":
        return _ParsedColumnSpec(
            name=name,
            arrow_field=pa.field(name, pa.int32(), nullable=nullable, metadata=field_meta),
            physical_type=_PT_INT32,
            nullable=nullable,
            field_id=field_id,
            converted_type=None,
            scale=None,
            precision=None,
            logical_type_bytes=None,
        )
    if type_str == "int64":
        return _ParsedColumnSpec(
            name=name,
            arrow_field=pa.field(name, pa.int64(), nullable=nullable, metadata=field_meta),
            physical_type=_PT_INT64,
            nullable=nullable,
            field_id=field_id,
            converted_type=None,
            scale=None,
            precision=None,
            logical_type_bytes=None,
        )
    if type_str == "date32":
        return _ParsedColumnSpec(
            name=name,
            arrow_field=pa.field(name, pa.date32(), nullable=nullable, metadata=field_meta),
            physical_type=_PT_INT32,
            nullable=nullable,
            field_id=field_id,
            converted_type=_CT_DATE,
            scale=None,
            precision=None,
            # LogicalType union field 6 (Date = empty struct) + union stop
            logical_type_bytes=b"\x6c\x00\x00",
        )
    if type_str in ("string_view", "utf8"):
        pa_type = pa.string_view() if type_str == "string_view" else pa.string()
        return _ParsedColumnSpec(
            name=name,
            arrow_field=pa.field(name, pa_type, nullable=nullable, metadata=field_meta),
            physical_type=_PT_BYTE_ARRAY,
            nullable=nullable,
            field_id=field_id,
            converted_type=_CT_UTF8,
            scale=None,
            precision=None,
            # LogicalType union field 1 (String = empty struct) + union stop
            logical_type_bytes=b"\x1c\x00\x00",
        )
    if (m := _DECIMAL_TYPE_RE.match(type_str)) is not None:
        precision = int(m.group(1))
        scale = int(m.group(2))
        if precision <= _MAX_INT32_DECIMAL_PRECISION:
            phys_type = _PT_INT32
        elif precision <= _MAX_INT64_DECIMAL_PRECISION:
            phys_type = _PT_INT64
        else:
            msg = f"Decimal precision > 18 not supported in compact INT64 representation: {type_str}"
            raise ValueError(msg)
        # LogicalType union field 5: DecimalType { 1: i32 scale, 2: i32 precision }
        decimal_logical = (
            b"\x5c"
            + _field_header(_FT_I32, 1, 0)
            + _zigzag_varint(scale)
            + _field_header(_FT_I32, 2, 1)
            + _zigzag_varint(precision)
            + b"\x00\x00"
        )
        return _ParsedColumnSpec(
            name=name,
            arrow_field=pa.field(name, pa.decimal128(precision, scale), nullable=nullable, metadata=field_meta),
            physical_type=phys_type,
            nullable=nullable,
            field_id=field_id,
            converted_type=_CT_DECIMAL,
            scale=scale,
            precision=precision,
            logical_type_bytes=decimal_logical,
        )

    msg = f"Unsupported column type in sparse metadata YAML: {type_str!r}"
    raise ValueError(msg)


def _encode_stat_value(col: _ParsedColumnSpec, raw_val: Any) -> bytes | None:
    if raw_val is None:
        return None
    if col.converted_type == _CT_DATE:
        days = (datetime.date.fromisoformat(str(raw_val)) - EPOCH_DATE).days
        return struct.pack("<i", days)
    if col.converted_type == _CT_DECIMAL:
        assert col.scale is not None
        scaled = int((Decimal(str(raw_val)) * (Decimal(10) ** col.scale)).to_integral_exact())
        fmt = "<i" if col.physical_type == _PT_INT32 else "<q"
        return struct.pack(fmt, scaled)
    if col.physical_type == _PT_INT32:
        return struct.pack("<i", int(raw_val))
    if col.physical_type == _PT_INT64:
        return struct.pack("<q", int(raw_val))
    if col.physical_type == _PT_BYTE_ARRAY:
        return str(raw_val).encode("utf-8")
    msg = f"Unsupported physical type for statistics: {col.physical_type}"
    raise ValueError(msg)


def _encode_schema_elements(columns: list[_ParsedColumnSpec]) -> bytes:
    buf = bytearray()
    buf.extend(_list_header(_ET_STRUCT, 1 + len(columns)))

    # Root SchemaElement: field 4 (name = "arrow_schema"), field 5 (num_children)
    buf.extend(_field_header(_FT_BINARY, 4, 0))
    buf.extend(_binary(b"arrow_schema"))
    buf.extend(_field_header(_FT_I32, 5, 4))
    buf.extend(_zigzag_varint(len(columns)))
    buf.append(_FT_STOP)

    for col in columns:
        last_id = 0
        buf.extend(_field_header(_FT_I32, 1, last_id))
        buf.extend(_zigzag_varint(col.physical_type))
        last_id = 1

        rep = _REP_OPTIONAL if col.nullable else _REP_REQUIRED
        buf.extend(_field_header(_FT_I32, 3, last_id))
        buf.extend(_zigzag_varint(rep))
        last_id = 3

        buf.extend(_field_header(_FT_BINARY, 4, last_id))
        buf.extend(_binary(col.name.encode("utf-8")))
        last_id = 4

        if col.converted_type is not None:
            buf.extend(_field_header(_FT_I32, 6, last_id))
            buf.extend(_zigzag_varint(col.converted_type))
            last_id = 6

        if col.scale is not None:
            buf.extend(_field_header(_FT_I32, 7, last_id))
            buf.extend(_zigzag_varint(col.scale))
            last_id = 7

        if col.precision is not None:
            buf.extend(_field_header(_FT_I32, 8, last_id))
            buf.extend(_zigzag_varint(col.precision))
            last_id = 8

        buf.extend(_field_header(_FT_I32, 9, last_id))
        buf.extend(_zigzag_varint(col.field_id))
        last_id = 9

        if col.logical_type_bytes is not None:
            buf.extend(_field_header(_FT_STRUCT, 10, last_id))
            buf.extend(col.logical_type_bytes)

        buf.append(_FT_STOP)

    return bytes(buf)


def _encode_statistics(
    col: _ParsedColumnSpec,
    *,
    nulls: int | None,
    distinct: int | None,
    min_bytes: bytes | None,
    max_bytes: bytes | None,
    min_exact: bool,
    max_exact: bool,
) -> bytes:
    buf = bytearray()
    last_id = 0

    # Legacy bounds use signed ordering. Only the integer physical types
    # (including our compact decimals) have the same ordering here.
    if max_bytes is not None and col.physical_type != _PT_BYTE_ARRAY:
        buf.extend(_field_header(_FT_BINARY, 1, last_id))
        buf.extend(_binary(max_bytes))
        last_id = 1
    if min_bytes is not None and col.physical_type != _PT_BYTE_ARRAY:
        buf.extend(_field_header(_FT_BINARY, 2, last_id))
        buf.extend(_binary(min_bytes))
        last_id = 2

    if nulls is not None:
        buf.extend(_field_header(_FT_I64, 3, last_id))
        buf.extend(_zigzag_varint(nulls))
        last_id = 3

    if distinct is not None:
        buf.extend(_field_header(_FT_I64, 4, last_id))
        buf.extend(_zigzag_varint(distinct))
        last_id = 4

    if max_bytes is not None:
        buf.extend(_field_header(_FT_BINARY, 5, last_id))
        buf.extend(_binary(max_bytes))
        last_id = 5

    if min_bytes is not None:
        buf.extend(_field_header(_FT_BINARY, 6, last_id))
        buf.extend(_binary(min_bytes))
        last_id = 6

    buf.extend(_field_header(_FT_BOOL_TRUE if max_exact else _FT_BOOL_FALSE, 7, last_id))
    last_id = 7
    buf.extend(_field_header(_FT_BOOL_TRUE if min_exact else _FT_BOOL_FALSE, 8, last_id))
    buf.append(_FT_STOP)
    return bytes(buf)


def _encode_size_statistics(col: _ParsedColumnSpec, rows: int, nulls: int | None, unencoded: int | None) -> bytes:
    """Encode ColumnMetaData.size_statistics (16) after statistics (12)."""
    # An empty payload and an unknown size have different planning semantics.
    if unencoded is None and (not col.nullable or nulls is None):
        return b""

    buf = bytearray(_field_header(_FT_STRUCT, 16, 12))
    last_id = 0
    if unencoded is not None:
        if col.physical_type != _PT_BYTE_ARRAY or unencoded < 0:
            msg = f"Invalid unencoded byte count for {col.name}"
            raise ValueError(msg)
        buf.extend(_field_header(_FT_I64, 1, last_id))
        buf.extend(_zigzag_varint(unencoded))
        last_id = 1
    # Flat optional columns have definition levels 0 (null) and 1 (present).
    if col.nullable and nulls is not None:
        buf.extend(_field_header(_FT_LIST, 3, last_id))
        buf.extend(_list_header(_FT_I64, 2))
        buf.extend(_zigzag_varint(nulls))
        buf.extend(_zigzag_varint(rows - nulls))
    buf.append(_FT_STOP)
    return bytes(buf)


def _compile_rg_template(
    raw_tpl: dict[str, Any],
    columns: list[_ParsedColumnSpec],
    codec_id: int,
    *,
    rle_for_required: bool,
) -> _CompiledRowGroupTemplate:
    rg_rows = int(raw_tpl["rows"])
    col_map = raw_tpl["columns"]
    compiled_cols: list[_CompiledColumnTemplate] = []

    for col in columns:
        st_entry = col_map[col.name]
        comp_sz = int(st_entry["compressed"])
        uncomp_sz = int(st_entry["uncompressed"])
        raw_dict = st_entry.get("dict_bytes")
        dict_bytes = int(raw_dict) if raw_dict is not None else None
        if comp_sz < 0 or uncomp_sz < 0 or (rg_rows > 0 and comp_sz == 0):
            msg = f"Invalid Parquet chunk sizes for {col.name}"
            raise ValueError(msg)
        if dict_bytes is not None and not 0 <= dict_bytes < comp_sz:
            msg = f"Invalid Parquet dictionary size for {col.name}"
            raise ValueError(msg)

        # Some writers list RLE for required fields even without definition levels.
        encodings = [_ENC_PLAIN, _ENC_RLE_DICTIONARY]
        if col.nullable or rle_for_required:
            encodings.insert(1, _ENC_RLE)

        # Pre-encode ColumnChunk header + ColumnMetaData fields 1..7 + field 9 header
        prefix = bytearray()
        # ColumnChunk field 2: file_offset = 0; field 3: meta_data struct
        prefix.extend(_field_header(_FT_I64, 2, 0))
        prefix.extend(_zigzag_varint(0))
        prefix.extend(_field_header(_FT_STRUCT, 3, 2))
        # ColumnMetaData field 1: type
        prefix.extend(_field_header(_FT_I32, 1, 0))
        prefix.extend(_zigzag_varint(col.physical_type))
        # ColumnMetaData field 2: encodings
        prefix.extend(_field_header(_FT_LIST, 2, 1))
        prefix.extend(_list_header(_ET_I32, len(encodings)))
        for enc in encodings:
            prefix.extend(_zigzag_varint(enc))
        # ColumnMetaData field 3: path_in_schema
        prefix.extend(_field_header(_FT_LIST, 3, 2))
        prefix.extend(_list_header(_ET_BINARY, 1))
        prefix.extend(_binary(col.name.encode("utf-8")))
        # ColumnMetaData field 4: codec
        prefix.extend(_field_header(_FT_I32, 4, 3))
        prefix.extend(_zigzag_varint(codec_id))
        # ColumnMetaData field 5: num_values
        prefix.extend(_field_header(_FT_I64, 5, 4))
        prefix.extend(_zigzag_varint(rg_rows))
        # ColumnMetaData field 6: total_uncompressed_size
        prefix.extend(_field_header(_FT_I64, 6, 5))
        prefix.extend(_zigzag_varint(uncomp_sz))
        # ColumnMetaData field 7: total_compressed_size
        prefix.extend(_field_header(_FT_I64, 7, 6))
        prefix.extend(_zigzag_varint(comp_sz))
        # ColumnMetaData field 9 header: data_page_offset (value appended per row group)
        prefix.extend(_field_header(_FT_I64, 9, 7))

        min_b = _encode_stat_value(col, st_entry.get("min"))
        max_b = _encode_stat_value(col, st_entry.get("max"))
        nulls = int(st_entry["nulls"]) if st_entry.get("nulls") is not None else None
        if nulls is not None and not 0 <= nulls <= rg_rows:
            msg = f"Invalid null count for {col.name}"
            raise ValueError(msg)
        distinct = int(st_entry["distinct"]) if st_entry.get("distinct") is not None else None
        stats_bytes = _encode_statistics(
            col,
            nulls=nulls,
            distinct=distinct,
            min_bytes=min_b,
            max_bytes=max_b,
            min_exact=min_b is not None and st_entry.get("min_exact", True),
            max_exact=max_b is not None and st_entry.get("max_exact", True),
        )

        last_before_stats = 11 if dict_bytes is not None else 9
        suffix = bytearray()
        suffix.extend(_field_header(_FT_STRUCT, 12, last_before_stats))
        suffix.extend(stats_bytes)
        suffix.extend(_encode_size_statistics(col, rg_rows, nulls, st_entry.get("unencoded_bytes")))
        # End ColumnMetaData + End ColumnChunk
        suffix.append(_FT_STOP)
        suffix.append(_FT_STOP)

        compiled_cols.append(
            _CompiledColumnTemplate(
                compressed_size=comp_sz,
                uncompressed_size=uncomp_sz,
                dict_bytes=dict_bytes,
                prefix_bytes=bytes(prefix),
                suffix_bytes=bytes(suffix),
            )
        )

    return _CompiledRowGroupTemplate(
        num_rows=rg_rows,
        total_uncompressed_size=sum(c.uncompressed_size for c in compiled_cols),
        total_compressed_size=sum(c.compressed_size for c in compiled_cols),
        columns=tuple(compiled_cols),
    )


def synthesize_parquet_footer(table_spec: dict[str, Any], *, compression: str = "ZSTD") -> tuple[int, bytes]:
    """Synthesize `(data_end_offset, footer_bytes)` from a human-readable table metadata spec."""
    codec_id = _CODEC_MAP[compression.upper()]
    columns = [_parse_column_spec(c) for c in table_spec["columns"]]
    num_row_groups = int(table_spec["row_groups"])
    expected_rows = int(table_spec["rows"])

    raw_templates = sorted(table_spec["templates"], key=lambda item: int(item["chunk_index"]))
    compiled_by_idx: dict[int, _CompiledRowGroupTemplate] = {}
    ordered_compiled: list[_CompiledRowGroupTemplate] = []
    for raw_tpl in raw_templates:
        index = int(raw_tpl["chunk_index"])
        if index in compiled_by_idx or not 0 <= index < num_row_groups:
            msg = f"Invalid or duplicate row-group template index {index}"
            raise ValueError(msg)
        compiled = _compile_rg_template(
            raw_tpl, columns, codec_id, rle_for_required=table_spec.get("rle_for_required", False)
        )
        compiled_by_idx[index] = compiled
        ordered_compiled.append(compiled)

    if num_row_groups and not ordered_compiled:
        msg = "Missing row-group templates"
        raise ValueError(msg)
    interior = ordered_compiled[:-1] if len(ordered_compiled) > 1 else ordered_compiled
    write_ordinal = num_row_groups <= _MAX_I16_ORDINAL
    col_list_hdr = _field_header(_FT_LIST, 1, 0) + _list_header(_ET_STRUCT, len(columns))
    dict_field_hdr = _field_header(_FT_I64, 11, 9)

    buf = bytearray()
    # FileMetaData field 1: version = 1
    buf.extend(_field_header(_FT_I32, 1, 0))
    buf.extend(_zigzag_varint(1))
    # FileMetaData field 2: schema
    buf.extend(_field_header(_FT_LIST, 2, 1))
    buf.extend(_encode_schema_elements(columns))
    # FileMetaData field 3: num_rows
    buf.extend(_field_header(_FT_I64, 3, 2))
    buf.extend(_zigzag_varint(expected_rows))
    # FileMetaData field 4: row_groups
    buf.extend(_field_header(_FT_LIST, 4, 3))
    buf.extend(_list_header(_ET_STRUCT, num_row_groups))

    byte_cursor = len(PARQUET_MAGIC)
    total_rows = 0
    for chunk_idx in range(num_row_groups):
        tpl = compiled_by_idx.get(chunk_idx) or interior[chunk_idx % len(interior)]
        rg_offset = byte_cursor
        total_rows += tpl.num_rows

        buf.extend(col_list_hdr)
        for col_tpl in tpl.columns:
            buf.extend(col_tpl.prefix_bytes)
            if col_tpl.dict_bytes is not None:
                dict_off = byte_cursor
                data_off = byte_cursor + col_tpl.dict_bytes
                buf.extend(_zigzag_varint(data_off))
                buf.extend(dict_field_hdr)
                buf.extend(_zigzag_varint(dict_off))
            else:
                buf.extend(_zigzag_varint(byte_cursor))
            buf.extend(col_tpl.suffix_bytes)
            byte_cursor += col_tpl.compressed_size

        # RowGroup fields: 2 (total_byte_size), 3 (num_rows), 5 (file_offset), 6 (total_compressed_size), 7 (ordinal)
        buf.extend(_field_header(_FT_I64, 2, 1))
        buf.extend(_zigzag_varint(tpl.total_uncompressed_size))
        buf.extend(_field_header(_FT_I64, 3, 2))
        buf.extend(_zigzag_varint(tpl.num_rows))
        buf.extend(_field_header(_FT_I64, 5, 3))
        buf.extend(_zigzag_varint(rg_offset))
        buf.extend(_field_header(_FT_I64, 6, 5))
        buf.extend(_zigzag_varint(tpl.total_compressed_size))
        if write_ordinal:
            buf.extend(_field_header(_FT_I16, 7, 6))
            buf.extend(_zigzag_varint(chunk_idx))
        buf.append(_FT_STOP)

    if total_rows != expected_rows:
        msg = f"Synthesized row count {total_rows} != expected {expected_rows}"
        raise ValueError(msg)

    # FileMetaData field 5: key_value_metadata = [KeyValue("ARROW:schema", base64_ipc)]
    arrow_schema = pa.schema([c.arrow_field for c in columns])
    arrow_b64 = base64.standard_b64encode(arrow_schema.serialize().to_pybytes())
    buf.extend(_field_header(_FT_LIST, 5, 4))
    buf.extend(_list_header(_ET_STRUCT, 1))
    buf.extend(_field_header(_FT_BINARY, 1, 0))
    buf.extend(_binary(b"ARROW:schema"))
    buf.extend(_field_header(_FT_BINARY, 2, 1))
    buf.extend(_binary(arrow_b64))
    buf.append(_FT_STOP)

    # FileMetaData field 6: created_by
    buf.extend(_field_header(_FT_BINARY, 6, 5))
    buf.extend(_binary(b"sail-tpc-sparse-synthesizer"))

    # FileMetaData field 7: column_orders (TypeDefinedOrder per leaf column)
    buf.extend(_field_header(_FT_LIST, 7, 6))
    buf.extend(_list_header(_ET_STRUCT, len(columns)))
    buf.extend(b"\x1c\x00\x00" * len(columns))

    # End FileMetaData + 4-byte footer length + PAR1 magic
    buf.append(_FT_STOP)
    metadata_len = len(buf)
    buf.extend(struct.pack("<I", metadata_len))
    buf.extend(PARQUET_MAGIC)
    return byte_cursor, bytes(buf)


def _mark_windows_handle_sparse(file_obj) -> None:
    import msvcrt  # noqa: PLC0415

    handle = msvcrt.get_osfhandle(file_obj.fileno())
    bytes_returned = ctypes.c_ulong(0)
    ok = ctypes.windll.kernel32.DeviceIoControl(  # type: ignore[attr-defined]
        ctypes.c_void_p(handle),
        FSCTL_SET_SPARSE,
        None,
        0,
        None,
        0,
        ctypes.byref(bytes_returned),
        None,
    )
    if not ok:
        msg = "Windows DeviceIoControl(FSCTL_SET_SPARSE) failed on temporary directory"
        raise SparseFileUnsupportedError(msg)


def _verify_sparse_parquet_stat(path: Path, *, logical_bytes: int) -> None:
    st = path.stat()
    if st.st_size != logical_bytes:
        msg = f"Sparse file {path} reported st_size={st.st_size}, expected {logical_bytes}"
        raise RuntimeError(msg)

    if hasattr(st, "st_blocks") and logical_bytes >= SPARSE_CHECK_MIN_LOGICAL_BYTES:
        allocated_bytes = st.st_blocks * 512
        if allocated_bytes >= logical_bytes:
            msg = (
                f"Filesystem materialized dense blocks for {path.name} "
                f"(allocated={allocated_bytes}, logical={logical_bytes})"
            )
            raise SparseFileUnsupportedError(msg)


def _write_sparse_parquet_file(path: Path, *, footer_offset: int, footer: bytes) -> None:
    footer_len = len(footer)
    logical_bytes = footer_offset + footer_len
    if footer_offset < len(PARQUET_MAGIC):
        msg = f"Invalid footer offset for {path.name}: {footer_offset}"
        raise ValueError(msg)
    if footer[-4:] != PARQUET_MAGIC:
        msg = f"Invalid Parquet footer magic for {path.name}"
        raise ValueError(msg)
    (metadata_len,) = struct.unpack("<I", footer[-8:-4])
    if metadata_len + 8 != footer_len:
        msg = f"Parquet footer length mismatch for {path.name}: {metadata_len + 8} != {footer_len}"
        raise ValueError(msg)

    try:
        with path.open("wb") as f:
            if sys.platform == "win32":
                _mark_windows_handle_sparse(f)
            f.write(PARQUET_MAGIC)
            f.seek(footer_offset)
            f.write(footer)

        _verify_sparse_parquet_stat(path, logical_bytes=logical_bytes)
    except BaseException:
        if path.exists():
            path.unlink(missing_ok=True)
        raise


def load_sparse_catalog(metadata_yaml_path: Path) -> dict[str, Any]:
    """Load the human-readable YAML metadata catalog using the fastest available SafeLoader."""
    loader_cls = getattr(yaml, "CSafeLoader", yaml.SafeLoader)
    with metadata_yaml_path.open("r", encoding="utf-8") as f:
        data = yaml.load(f, Loader=loader_cls)  # noqa: S506
    if not isinstance(data, dict) or "tables" not in data:
        msg = f"Invalid sparse TPC metadata catalog: {metadata_yaml_path}"
        raise ValueError(msg)
    return data


def _probe_sparse_file_support(output_dir: Path) -> None:
    """Verify sparse-file support with a small probe before materializing large files."""
    probe_path = output_dir / ".sparse_probe"
    try:
        with probe_path.open("wb") as f:
            if sys.platform == "win32":
                _mark_windows_handle_sparse(f)
            f.write(PARQUET_MAGIC)
            f.seek(SPARSE_CHECK_MIN_LOGICAL_BYTES)
            f.write(PARQUET_MAGIC)
        _verify_sparse_parquet_stat(probe_path, logical_bytes=SPARSE_CHECK_MIN_LOGICAL_BYTES + len(PARQUET_MAGIC))
    finally:
        probe_path.unlink(missing_ok=True)


def materialize_sparse_dataset(
    output_dir: Path,
    metadata_yaml_path: Path,
) -> SparseDataset:
    """Synthesize sparse footer-only TPC Parquet files from a human-readable YAML catalog."""
    output_dir.mkdir(parents=True, exist_ok=True)
    _probe_sparse_file_support(output_dir)
    catalog = load_sparse_catalog(metadata_yaml_path)
    compression = str(catalog.get("compression", "ZSTD"))

    table_names: list[str] = []
    for table_name, table_spec in catalog["tables"].items():
        footer_offset, footer_bytes = synthesize_parquet_footer(table_spec, compression=compression)
        out_file = output_dir / f"{table_name}.parquet"
        _write_sparse_parquet_file(out_file, footer_offset=footer_offset, footer=footer_bytes)
        table_names.append(str(table_name))

    return SparseDataset(
        scale_factor=float(catalog["scale_factor"]),
        directory=output_dir,
        tables=tuple(table_names),
    )


def read_tpc_sql_statements(benchmark: str, query: str) -> list[str]:
    """Read non-empty SQL statements for a TPC-H or TPC-DS query (e.g. 'q1')."""
    queries_dir = Path(pysail.__file__).resolve().parent / "data" / benchmark / "queries"
    sql_text = (queries_dir / f"{query}.sql").read_text(encoding="utf-8")
    statements: list[str] = []
    for raw_stmt in sql_text.split(";"):
        stmt = raw_stmt.strip()
        if not stmt:
            continue
        has_sql = any(line.strip() and not line.lstrip().startswith("--") for line in stmt.splitlines())
        if has_sql:
            if benchmark == "tpch":
                stmt = stmt.replace("create view", "create temp view")
            statements.append(stmt)
    return statements


def collapse_plan_file_groups(plan_text: str) -> str:
    """Collapse verbose Parquet byte-range file_groups lists into deterministic file summaries."""

    def _replace(match: re.Match[str]) -> str:
        group_label = match.group(1)
        body = match.group(2)
        if body == "[]":
            return f"file_groups={{{group_label}: []}}"

        slices = _PARQUET_SLICE_RE.findall(body)
        if not slices:
            return match.group(0)

        filenames = sorted({os.path.basename(name) for name, _ in slices})
        return f"file_groups={{{group_label}: [{', '.join(filenames)}]}}"

    return _FILE_GROUPS_RE.sub(_replace, plan_text)


def format_sparse_plan_snapshot(plan_text: str) -> str:
    """Normalize a physical plan from sparse Parquet tables."""
    return normalize_plan_text(collapse_plan_file_groups(plan_text))
