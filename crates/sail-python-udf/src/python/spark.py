# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import ctypes
import decimal
import itertools
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Sequence

import pandas as pd
import pyarrow as pa
import pyspark
from pyspark.sql.pandas.types import from_arrow_type
from pyspark.sql.types import ArrayType, DataType, MapType, Row, StructField, StructType

try:
    from pyspark.sql.types import TimeType as _SparkTimeType
except ImportError:
    _SparkTimeType = None

try:
    from pyspark.sql.pandas.types import from_arrow_metadata as _from_arrow_metadata
except ImportError:
    _from_arrow_metadata = None

_SPARK_TIME_PRECISION_METADATA_KEY = b"SPARK::time::precision"
_MAX_TIME_PRECISION = 9
_TIME_UNIT_DEFAULT_PRECISION = {"s": 0, "ms": 3, "us": 6, "ns": 9}

_PYARROW_HAS_VIEW_TYPES = all(hasattr(pa, x) for x in ("list_view", "large_list_view", "string_view", "binary_view"))

if _PYARROW_HAS_VIEW_TYPES:
    _PYARROW_LIST_TYPES = (pa.ListType, pa.LargeListType, pa.FixedSizeListType, pa.ListViewType, pa.LargeListViewType)
    _PYARROW_LIST_ARRAY_TYPES = (
        pa.ListArray,
        pa.LargeListArray,
        pa.FixedSizeListArray,
        pa.ListViewArray,
        pa.LargeListViewArray,
    )
    _PyArrowListType = pa.ListType | pa.LargeListType | pa.FixedSizeListType | pa.ListViewType | pa.LargeListViewType

    def _pyarrow_is_string(t: pa.DataType) -> bool:
        return pa.types.is_string(t) or pa.types.is_large_string(t) or pa.types.is_string_view(t)

    def _pyarrow_is_binary(t: pa.DataType) -> bool:
        return pa.types.is_binary(t) or pa.types.is_large_binary(t) or pa.types.is_binary_view(t)
else:
    _PYARROW_LIST_TYPES = (pa.ListType, pa.LargeListType, pa.FixedSizeListType)
    _PYARROW_LIST_ARRAY_TYPES = (pa.ListArray, pa.LargeListArray, pa.FixedSizeListArray)
    _PyArrowListType = pa.ListType | pa.LargeListType | pa.FixedSizeListType

    def _pyarrow_is_string(t: pa.DataType) -> bool:
        return pa.types.is_string(t) or pa.types.is_large_string(t)

    def _pyarrow_is_binary(t: pa.DataType) -> bool:
        return pa.types.is_binary(t) or pa.types.is_large_binary(t)


try:
    from itertools import batched
except ImportError:

    def batched(iterable, n):
        it = iter(iterable)
        while chunk := tuple(itertools.islice(it, n)):
            yield chunk


try:
    from pyspark.sql.conversion import (
        ArrowTableToRowsConversion as _ArrowTableToRowsConversion,
    )
    from pyspark.sql.conversion import (
        LocalDataToArrowConversion as _LocalDataToArrowConversion,
    )
except ImportError:
    _ArrowTableToRowsConversion = None
    _LocalDataToArrowConversion = None


PYSPARK_VERSION: tuple[int, ...] = tuple(int(part) for part in pyspark.__version__.split("."))

# Spark 4.3 performs pandas conversion inside its worker functions and removes
# these serializers. Older workers still require conversion in our adapters.
if PYSPARK_VERSION < (4, 3):
    from pyspark.sql.pandas.serializers import ArrowStreamPandasUDFSerializer, ArrowStreamPandasUDTFSerializer


def _pandas_serializer_kwargs(config) -> dict[str, bool]:
    if PYSPARK_VERSION >= (4, 2):
        return {"prefer_int_ext_dtype": config.python_udf_pandas_prefer_int_extension_dtype}
    return {}


class Converter:
    """
    A converter that converts between PySpark data and Arrow data.
    When matching PySpark data to the Arrow data type, invalid data is converted to null.
    This is the similar behavior in the Scala implementation of PySpark UDF [1].

    * [1] `org.apache.spark.sql.execution.python.EvaluatePython#makeFromJava`
    """

    def __init__(self, data_type: pa.DataType):
        self._data_type = data_type

    def to_pyspark(self, data: pa.Array) -> Sequence[Any]:
        raise NotImplementedError

    def from_pyspark(self, data: Sequence[Any]) -> pa.Array:
        raise NotImplementedError


def _get_converter(t: pa.DataType) -> Converter:
    if pa.types.is_null(t):
        return NullConverter(t)
    if pa.types.is_boolean(t):
        return BooleanConverter(t)
    if pa.types.is_int8(t):
        return IntegerConverter(t, ctypes.c_int8)
    if pa.types.is_int16(t):
        return IntegerConverter(t, ctypes.c_int16)
    if pa.types.is_int32(t):
        return IntegerConverter(t, ctypes.c_int32)
    if pa.types.is_int64(t):
        return IntegerConverter(t, ctypes.c_int64)
    if pa.types.is_uint8(t):
        return IntegerConverter(t, ctypes.c_uint8)
    if pa.types.is_uint16(t):
        return IntegerConverter(t, ctypes.c_uint16)
    if pa.types.is_uint32(t):
        return IntegerConverter(t, ctypes.c_uint32)
    if pa.types.is_uint64(t):
        return IntegerConverter(t, ctypes.c_uint64)
    if pa.types.is_floating(t):
        return FloatConverter(t)
    if pa.types.is_decimal(t):
        return DecimalConverter(t)
    if pa.types.is_time(t) or pa.types.is_timestamp(t) or pa.types.is_date(t) or pa.types.is_duration(t):
        return DateTimeConverter(t)
    if _pyarrow_is_string(t):
        return StringConverter(t)
    if _pyarrow_is_binary(t):
        return BinaryConverter(t)
    if isinstance(t, _PYARROW_LIST_TYPES):
        return ArrayConverter(t)
    if isinstance(t, pa.MapType):
        return MapConverter(t)
    if isinstance(t, pa.StructType):
        if _is_variant_struct_type(t):
            return VariantConverter(t)
        return StructConverter(t)
    msg = f"unsupported data type: {t}"
    raise ValueError(msg)


def _raise_for_row(data: Any):
    if isinstance(data, Row):
        # Simulate the exception when the JVM receives an invalid row for the data type.
        msg = "net.razorvine.pickle.PickleException: expected zero arguments for construction of ClassDict (for pyspark.sql.types._create_row)."
        raise TypeError(msg)


def _is_variant_struct_type(data_type: pa.DataType) -> bool:
    if not isinstance(data_type, pa.StructType):
        return False
    has_value = False
    has_variant_metadata = False
    for field in data_type:
        if field.name == "value":
            has_value = True
        elif field.name == "metadata" and field.metadata is not None and field.metadata.get(b"variant") == b"true":
            has_variant_metadata = True
    return has_value and has_variant_metadata


def _to_bytes_or_none(data: Any) -> bytes | None:
    if data is None:
        return None
    return bytes(data)


class ScalarConverter(Converter):
    def to_pyspark(self, data: pa.Array) -> Sequence[Any]:
        return [self._to_pyspark_value(x) for x in data.to_pylist()]

    def from_pyspark(self, data: Sequence[Any]) -> pa.Array:
        return pa.array([self._from_pyspark_value(x) for x in data], type=self._data_type)

    def _to_pyspark_value(self, data: Any) -> Any:
        raise NotImplementedError

    def _from_pyspark_value(self, data: Any) -> Any:
        raise NotImplementedError


class PrimitiveConverter(ScalarConverter):
    def __init__(self, data_type: pa.DataType):
        super().__init__(data_type)
        self._spark_data_type = from_arrow_type(data_type)

    def to_pyspark(self, data: pa.Array) -> Sequence[Any]:
        if self._spark_data_type.needConversion():
            return super().to_pyspark(data)
        return data.to_pylist()

    def _to_pyspark_value(self, data: Any) -> Any:
        # Reference: `pyspark.sql.types._create_row_inbound_converter`
        return self._spark_data_type.fromInternal(data)

    def _from_pyspark_value(self, data: Any) -> Any:
        return self._from_python_primitive(self._spark_data_type.toInternal(data))

    def _from_python_primitive(self, data: Any) -> Any:
        raise NotImplementedError


class NullConverter(PrimitiveConverter):
    def _from_python_primitive(self, data: Any) -> Any:
        _raise_for_row(data)
        return None


class BooleanConverter(PrimitiveConverter):
    def _from_python_primitive(self, data: Any) -> Any:
        _raise_for_row(data)
        if isinstance(data, bool):
            return data
        return None


class IntegerConverter(PrimitiveConverter):
    def __init__(self, data_type: pa.DataType, ctype: Any):
        super().__init__(data_type)
        self._ctype = ctype

    def _from_python_primitive(self, data: Any) -> Any:
        _raise_for_row(data)
        if isinstance(data, int):
            return self._ctype(data).value
        return None


class FloatConverter(PrimitiveConverter):
    def _from_python_primitive(self, data: Any) -> Any:
        _raise_for_row(data)
        if isinstance(data, float):
            return data
        return None


class DecimalConverter(PrimitiveConverter):
    def _from_python_primitive(self, data: Any) -> Any:
        _raise_for_row(data)
        if isinstance(data, decimal.Decimal):
            return data
        return None


class DateTimeConverter(ScalarConverter):
    # No conversion is performed for `datetime` objects since pyarrow handles them directly;
    # PySpark's `TimeType.toInternal` produces integer nanoseconds for batched Python UDFs.

    def __init__(self, data_type: pa.DataType):
        super().__init__(data_type)
        if pa.types.is_time(data_type):
            self._time_ns_divisor = {"s": 1_000_000_000, "ms": 1_000_000, "us": 1_000, "ns": 1}.get(data_type.unit, 1)
        else:
            self._time_ns_divisor = None

    def _to_pyspark_value(self, data: Any) -> Any:
        return data

    def _from_pyspark_value(self, data: Any) -> Any:
        if self._time_ns_divisor is not None and isinstance(data, int) and not isinstance(data, bool):
            return data // self._time_ns_divisor
        return data


def _to_string(data: Any) -> str | None:
    """Converts data to string where the behavior is similar to the Java `Object.toString()` method."""
    _raise_for_row(data)
    if data is None:
        return None
    if isinstance(data, str):
        return data
    if isinstance(data, bool):
        return "true" if data else "false"
    if isinstance(data, (list, tuple)):
        items = ", ".join(_to_string(x) for x in data)
        return f"[{items}]"
    if isinstance(data, dict):
        items = ", ".join(f"{_to_string(k)}={_to_string(v)}" for k, v in data.items())
        return f"{{{items}}}"
    return str(data)


class StringConverter(ScalarConverter):
    def _to_pyspark_value(self, data: Any) -> Any:
        return data

    def _from_pyspark_value(self, data: Any) -> Any:
        return _to_string(data)


def _to_bytes(data: Any) -> bytes | None:
    _raise_for_row(data)
    if data is None:
        return None
    if isinstance(data, str):
        return data.encode("utf-8")
    if isinstance(data, bytes):
        return data
    if isinstance(data, bytearray):
        return bytes(data)
    return None


class BinaryConverter(ScalarConverter):
    def _to_pyspark_value(self, data: Any) -> Any:
        return None if data is None else bytearray(data)

    def _from_pyspark_value(self, data: Any) -> Any:
        return _to_bytes(data)


class ArrayConverter(Converter):
    def __init__(self, data_type: _PyArrowListType):
        super().__init__(data_type)
        self._value_converter = _get_converter(data_type.value_type)

    def to_pyspark(self, array: pa.Array) -> Sequence[Any]:
        if not isinstance(array, _PYARROW_LIST_ARRAY_TYPES):
            msg = f"invalid data type for array: {type(array)}"
            raise TypeError(msg)
        values = self._value_converter.to_pyspark(array.flatten())
        offsets = array.offsets.to_pylist()
        valid = array.is_valid().to_pylist()
        result = []
        # Flattening removes the slice prefix and children of null lists.
        start = 0
        for i in range(len(array)):
            if not valid[i]:
                result.append(None)
            else:
                end = start + offsets[i + 1] - offsets[i]
                result.append(values[start:end])
                start = end
        return result

    def from_pyspark(self, data: Sequence[Any]) -> pa.Array:
        (values, offsets) = [], []
        end = 0
        for x in data:
            _raise_for_row(x)
            if x is None or not isinstance(x, (list, tuple)):
                offsets.append(None)
            else:
                offsets.append(end)
                values.extend(x)
                end += len(x)
        offsets.append(end)
        return pa.ListArray.from_arrays(
            pa.array(offsets, type=pa.int32()),
            self._value_converter.from_pyspark(values),
            type=self._data_type,
        )


class MapConverter(Converter):
    def __init__(self, data_type: pa.MapType):
        super().__init__(data_type)
        self._key_converter = _get_converter(data_type.key_type)
        self._value_converter = _get_converter(data_type.item_type)

    def to_pyspark(self, array: pa.Array) -> Sequence[Any]:
        if not isinstance(array, pa.MapArray):
            msg = f"invalid data type for map: {type(array)}"
            raise TypeError(msg)
        keys = self._key_converter.to_pyspark(array.keys)
        values = self._value_converter.to_pyspark(array.items)
        offsets = array.offsets.to_pylist()
        valid = array.is_valid().to_pylist()
        result = []
        for i in range(len(array)):
            if not valid[i]:
                result.append(None)
            else:
                (start, end) = (offsets[i], offsets[i + 1])
                result.append(dict(zip(keys[start:end], values[start:end], strict=True)))
        return result

    def from_pyspark(self, data: Sequence[Any]) -> pa.Array:
        (keys, values, offsets) = [], [], []
        end = 0
        for x in data:
            _raise_for_row(x)
            if x is None or not isinstance(x, dict):
                offsets.append(None)
            else:
                offsets.append(end)
                keys.extend(x.keys())
                values.extend(x.values())
                end += len(x)
        offsets.append(end)
        return pa.MapArray.from_arrays(
            pa.array(offsets, type=pa.int32()),
            self._key_converter.from_pyspark(keys),
            self._value_converter.from_pyspark(values),
            type=self._data_type,
        )


class VariantConverter(Converter):
    def __init__(self, data_type: pa.StructType):
        super().__init__(data_type)
        try:
            self._fields = data_type.fields
        except AttributeError:
            self._fields = [data_type.field(i) for i in range(data_type.num_fields)]
        self._spark_data_type = from_arrow_type(data_type)

    def to_pyspark(self, array: pa.Array) -> Sequence[Any]:
        if not isinstance(array, pa.StructArray):
            msg = f"invalid data type for variant: {type(array)}"
            raise TypeError(msg)
        values = array.field("value").to_pylist()
        metadata = array.field("metadata").to_pylist()
        valid = array.is_valid().to_pylist()
        return [
            None
            if not valid[i]
            else self._spark_data_type.fromInternal(
                {
                    "value": _to_bytes_or_none(values[i]),
                    "metadata": _to_bytes_or_none(metadata[i]),
                }
            )
            for i in range(len(array))
        ]

    def from_pyspark(self, data: Sequence[Any]) -> pa.Array:
        values = []
        metadata = []
        mask = []
        for x in data:
            if x is None:
                values.append(None)
                metadata.append(None)
                mask.append(True)
                continue
            mask.append(False)
            if isinstance(x, dict) and all(key in x for key in ["value", "metadata"]):
                internal = x
            else:
                internal = self._spark_data_type.toInternal(x)
            values.append(_to_bytes_or_none(internal["value"]))
            metadata.append(_to_bytes_or_none(internal["metadata"]))

        arrays = []
        for field in self._fields:
            if field.name == "value":
                arrays.append(pa.array(values, type=field.type))
            elif field.name == "metadata":
                arrays.append(pa.array(metadata, type=field.type))
            else:
                arrays.append(pa.nulls(len(data)).cast(field.type))
        return pa.StructArray.from_arrays(
            arrays,
            fields=self._fields,
            mask=pa.array(mask, type=pa.bool_()),
        )


class StructConverter(Converter):
    def __init__(self, data_type: pa.StructType):
        super().__init__(data_type)
        try:
            self._fields = data_type.fields
        except AttributeError:
            self._fields = [data_type.field(i) for i in range(data_type.num_fields)]
        self._field_converters = [_get_converter(f.type) for f in self._fields]
        self._spark_data_type = from_arrow_type(data_type)

    def to_pyspark(self, array: pa.Array) -> Sequence[Any]:
        if not isinstance(array, pa.StructArray):
            msg = f"invalid data type for struct: {type(array)}"
            raise TypeError(msg)
        columns = [c.to_pyspark(col) for col, c in zip(array.flatten(), self._field_converters, strict=True)]
        return [self._spark_data_type.fromInternal(x) for x in zip(*columns, strict=True)]

    def from_pyspark(self, data: Sequence[Any]) -> pa.Array:
        n = len(self._fields)
        columns = [[] for _ in range(n)]
        mask = []
        for x in data:
            if x is None:
                mask.append(True)
                for i in range(n):
                    columns[i].append(None)
            else:
                mask.append(False)
                for i, v in enumerate(self._field_values(x)):
                    columns[i].append(v)
        return pa.StructArray.from_arrays(
            [c.from_pyspark(col) for col, c in zip(columns, self._field_converters, strict=True)],
            fields=self._fields,
            mask=pa.array(mask, type=pa.bool_()),
        )

    def _field_values(self, data: Any) -> Sequence[Any]:
        if isinstance(data, dict):
            return [data.get(field.name) for field in self._fields]
        if isinstance(data, (tuple, list)):
            return data
        if hasattr(data, "__dict__"):
            values = data.__dict__
            return [values.get(field.name) for field in self._fields]
        return self._spark_data_type.toInternal(data)


def _pandas_binary_type(data_type: pa.DataType) -> pa.DataType:
    """Use variable-length binary for Spark and Arrow's Pandas converters."""
    if pa.types.is_fixed_size_binary(data_type):
        return pa.binary()
    if pa.types.is_struct(data_type):
        return pa.struct([field.with_type(_pandas_binary_type(field.type)) for field in data_type])
    if pa.types.is_list(data_type):
        return pa.list_(data_type.value_field.with_type(_pandas_binary_type(data_type.value_type)))
    if pa.types.is_map(data_type):
        return pa.map_(
            data_type.key_field.with_type(_pandas_binary_type(data_type.key_type)),
            data_type.item_field.with_type(_pandas_binary_type(data_type.item_type)),
            keys_sorted=data_type.keys_sorted,
        )
    if pa.types.is_dictionary(data_type):
        return pa.dictionary(data_type.index_type, _pandas_binary_type(data_type.value_type), ordered=data_type.ordered)
    return data_type


def _pandas_arrow_array(column: pa.Array) -> pa.Array:
    data_type = _pandas_binary_type(column.type)
    return column.cast(data_type) if data_type != column.type else column


def _pandas_record_batch(batch: pa.RecordBatch) -> pa.RecordBatch:
    schema = pa.schema(
        [field.with_type(_pandas_binary_type(field.type)) for field in batch.schema],
        metadata=batch.schema.metadata,
    )
    return batch.cast(schema) if schema != batch.schema else batch


if (3,) <= PYSPARK_VERSION < (4, 1):

    def _arrow_column_to_pandas(column: pa.Array, serializer: ArrowStreamPandasUDFSerializer):
        return serializer.arrow_to_pandas(_pandas_arrow_array(column))
elif (4, 1) <= PYSPARK_VERSION < (4, 2):

    def _arrow_column_to_pandas(column: pa.Array, serializer: ArrowStreamPandasUDFSerializer):
        return serializer.arrow_to_pandas(_pandas_arrow_array(column), 0)
else:

    def _arrow_column_to_pandas(column: pa.Array, serializer: ArrowStreamPandasUDFSerializer):
        from pyspark.sql.conversion import ArrowBatchTransformer

        column = _pandas_arrow_array(column)
        schema = StructType([StructField("_0", from_arrow_type(column.type), True)])
        batch = pa.RecordBatch.from_arrays([column], ["_0"])
        return ArrowBatchTransformer.to_pandas(
            batch,
            timezone=serializer._timezone,  # noqa: SLF001
            schema=schema,
            struct_in_pandas=serializer._struct_in_pandas,  # noqa: SLF001
            ndarray_as_list=serializer._ndarray_as_list,  # noqa: SLF001
            prefer_int_ext_dtype=serializer._prefer_int_ext_dtype,  # noqa: SLF001
            df_for_struct=serializer._df_for_struct,  # noqa: SLF001
        )[0]


if (3,) <= PYSPARK_VERSION < (4, 2):

    def _pandas_to_arrow_array(data, data_type: pa.DataType, serializer: ArrowStreamPandasUDFSerializer) -> pa.Array:
        if (
            serializer._struct_in_pandas == "dict"  # noqa: SLF001
            and pa.types.is_struct(data_type)
            and not _is_variant_struct_type(data_type)
        ):
            return serializer._create_struct_array(data, data_type)  # noqa: SLF001
        return serializer._create_array(data, data_type, arrow_cast=serializer._arrow_cast)  # noqa: SLF001
else:

    def _pandas_to_arrow_array(data, data_type: pa.DataType, serializer: ArrowStreamPandasUDFSerializer) -> pa.Array:
        from pyspark.sql.conversion import PandasToArrowConversion

        # Spark 4.2's worker wrappers return the Spark return type, whereas
        # prior versions return its PyArrow counterpart.
        spark_type = data_type if isinstance(data_type, DataType) else from_arrow_type(data_type)
        schema = StructType([StructField("_0", spark_type, True)])
        return PandasToArrowConversion.convert(
            [data],
            schema,
            timezone=serializer._timezone,  # noqa: SLF001
            safecheck=serializer._safecheck,  # noqa: SLF001
            arrow_cast=serializer._arrow_cast,  # noqa: SLF001
            prefers_large_types=serializer._prefers_large_types,  # noqa: SLF001
            assign_cols_by_name=serializer._assign_cols_by_name,  # noqa: SLF001
            int_to_decimal_coercion_enabled=serializer._int_to_decimal_coercion_enabled,  # noqa: SLF001
            ignore_unexpected_complex_type_values=serializer._ignore_unexpected_complex_type_values,  # noqa: SLF001
            is_legacy=serializer._is_legacy,  # noqa: SLF001
        ).column(0)


def _record_batch(
    args: Sequence[pa.Array], *, names: Sequence[str] | None = None, num_rows: int | None = None
) -> pa.RecordBatch:
    if args:
        return pa.RecordBatch.from_arrays(args, names if names is not None else [f"_{i}" for i in range(len(args))])
    # Older supported PyArrow releases do not expose a row-count argument on
    # RecordBatch.from_arrays. Select away a temporary column instead.
    return pa.RecordBatch.from_arrays([pa.nulls(num_rows or 0)], ["_"]).select([])


def _output_column(output: Iterator[pa.RecordBatch]) -> pa.Array:
    arrays = []
    for batch in output:
        if isinstance(batch, pa.Table):
            arrays.extend(part.column(0) for part in batch.to_batches())
        else:
            arrays.append(batch.column(0))
    if not arrays:
        return pa.array([])
    return arrays[0] if len(arrays) == 1 else pa.concat_arrays(arrays)


def _wrap_struct(batch: pa.RecordBatch) -> pa.RecordBatch:
    return pa.RecordBatch.from_arrays([batch.to_struct_array()], ["_0"])


def _flatten_struct(batch: pa.RecordBatch) -> pa.RecordBatch:
    col = batch.column(0)
    if pa.types.is_null(col.type):
        return _record_batch([], num_rows=batch.num_rows)
    return pa.RecordBatch.from_struct_array(col)


def _arrow_columns_to_python(args: list[pa.Array], *, binary_as_bytes: bool = True) -> tuple:
    """Convert Arrow arrays to Python lists with proper type conversion,
    matching PySpark's ArrowBatchUDFSerializer.load_stream.
    Uses ArrowTableToRowsConversion to convert Arrow-native representations
    to Python-native types (e.g. map arrays become dicts, not list-of-tuples)."""
    # `none_on_identity=True` returns None when no conversion is needed for the type,
    # so we can skip the per-element loop and pass the list directly.
    converters = [
        _ArrowTableToRowsConversion._create_converter(  # noqa: SLF001
            from_arrow_type(a.type),
            none_on_identity=True,
            binary_as_bytes=binary_as_bytes,
        )
        for a in args
    ]
    return tuple(
        [conv(v) for v in a.to_pylist()] if conv is not None else a.to_pylist()
        for a, conv in zip(args, converters, strict=False)
    )


def _python_values_to_arrow_array(
    data: list,
    arrow_type: pa.DataType,
    spark_type,
    *,
    int_to_decimal_coercion_enabled: bool = False,
    safecheck: bool = False,
) -> pa.Array:
    """Convert a Python list of values to an Arrow array, using
    PySpark's LocalDataToArrowConversion for proper type coercion
    (e.g. int -> Decimal)."""
    # `none_on_identity=True` returns None when no conversion is needed for the type,
    # so we can skip the per-element loop and pass the list directly to `pa.array()`.
    conv = _LocalDataToArrowConversion._create_converter(  # noqa: SLF001
        spark_type,
        none_on_identity=True,
        int_to_decimal_coercion_enabled=int_to_decimal_coercion_enabled,
    )
    converted = [conv(v) for v in data] if conv is not None else data
    try:
        return pa.array(converted, type=arrow_type)
    except pa.lib.ArrowInvalid:
        return pa.array(converted).cast(target_type=arrow_type, safe=safecheck)


def _arrow_array_to_output_type(data, data_type: pa.DataType) -> pa.Array:
    if not isinstance(data, list):
        data = list(data)
    if len(data) == 0:
        return pa.array([], type=data_type)

    struct_arrays = []

    for batch in data:
        if len(data_type.fields) != batch.num_columns:
            error = f"column number doesn't match: expected {len(data_type.fields)}, got {batch.num_columns}"
            raise ValueError(error)

        arrays = []
        names = []

        for i, target_field in enumerate(data_type.fields):
            target_name = target_field.name
            target_type = target_field.type

            source_array = batch[target_name] if target_name in batch.schema.names else batch.column(i)

            if source_array.type != target_type:
                source_array = source_array.cast(target_type)

            arrays.append(source_array)
            names.append(target_name)

        struct_arrays.append(pa.StructArray.from_arrays(arrays, names=names))

    return pa.concat_arrays(struct_arrays)


def _named_arrays_to_pandas(
    data: Sequence[pa.Array], names: Sequence[str], serializer: ArrowStreamPandasUDFSerializer
) -> Sequence[pd.Series]:
    inputs = [_arrow_column_to_pandas(x, serializer) for x in data]
    for x, name in zip(inputs, names, strict=True):
        x.name = name
    return inputs


class PySparkBatchUdf:
    def __init__(self, udf: Callable[..., Any], input_types: Sequence[pa.DataType], output_type: pa.DataType):
        self._udf = udf
        self._input_converters = [_get_converter(t) for t in input_types]
        self._output_converter = _get_converter(output_type)

    def __call__(self, args: list[pa.Array], num_rows: int) -> pa.Array:
        if len(args) > 0:
            inputs = [c.to_pyspark(a) for a, c in zip(args, self._input_converters, strict=True)]
            output = list(self._udf(None, zip(*inputs, strict=True)))
        else:
            output = list(self._udf(None, itertools.repeat((), num_rows)))
        return self._output_converter.from_pyspark(output)


class PySparkArrowBatchUdf:
    def __init__(self, udf: Callable[..., Any], config):
        self._udf = udf
        self._use_legacy = config.python_udf_pandas_conversion_enabled or (3,) <= PYSPARK_VERSION < (4, 1)
        if self._use_legacy:
            self._serializer = None
            if PYSPARK_VERSION < (4, 3):
                self._serializer = ArrowStreamPandasUDFSerializer(
                    timezone=config.session_timezone,
                    safecheck=config.arrow_convert_safely,
                    assign_cols_by_name=config.assign_columns_by_name,
                    df_for_struct=False,
                    struct_in_pandas="row",
                    ndarray_as_list=True,
                    arrow_cast=True,
                    **_pandas_serializer_kwargs(config),
                )
        else:
            self._binary_as_bytes = config.binary_as_bytes
            self._int_to_decimal_coercion_enabled = config.python_udf_pandas_int_to_decimal_coercion_enabled
            self._safecheck = config.arrow_convert_safely

    def __call__(self, args: list[pa.Array], num_rows: int) -> pa.Array:
        if PYSPARK_VERSION >= (4, 2):
            return _output_column(self._udf(None, iter([_record_batch(args, num_rows=num_rows)])))
        if self._use_legacy:
            return self._call_legacy(args, num_rows)
        return self._call_arrow(args, num_rows)

    def _call_legacy(self, args: list[pa.Array], num_rows: int) -> pa.Array:
        if len(args) == 0:
            inputs = tuple(pd.Series([pyspark._NoValue]).repeat(num_rows) for _ in range(1))  # noqa: SLF001
        else:
            inputs = tuple(_arrow_column_to_pandas(a, self._serializer) for a in args)
        [result] = list(self._udf(None, (inputs,)))
        output, output_type = result[0], result[1]
        return _pandas_to_arrow_array(output, output_type, self._serializer)

    def _call_arrow(self, args: list[pa.Array], num_rows: int) -> pa.Array:
        # Convert Arrow arrays to Python lists with proper type conversion,
        # matching PySpark's ArrowBatchUDFSerializer.load_stream which calls
        # .to_pylist() with ArrowTableToRowsConversion converters
        # (e.g. map arrays → dicts instead of list-of-tuples).
        inputs = (
            ([pyspark._NoValue] * num_rows,)  # noqa: SLF001
            if len(args) == 0
            else _arrow_columns_to_python(args, binary_as_bytes=self._binary_as_bytes)
        )
        [result] = list(self._udf(None, (inputs,)))
        output, output_type, spark_return_type = result[0], result[1], result[2]
        if isinstance(output, pa.ChunkedArray):
            output = output.combine_chunks()
        if not isinstance(output, pa.Array):
            output = _python_values_to_arrow_array(
                output,
                output_type,
                spark_return_type,
                int_to_decimal_coercion_enabled=self._int_to_decimal_coercion_enabled,
                safecheck=self._safecheck,
            )
        if output.type != output_type:
            output = output.cast(output_type)
        return output


def _call_scalar_pandas_udf(
    udf: Callable[..., Any],
    args: list[pa.Array],
    num_rows: int,
    serializer: ArrowStreamPandasUDFSerializer,
    max_records_per_batch: int,
) -> pa.Array:
    batch_size = max(1, min(num_rows, max_records_per_batch)) if max_records_per_batch > 0 else max(num_rows, 1)
    if PYSPARK_VERSION >= (4, 3):
        batch = _pandas_record_batch(_record_batch(args, num_rows=num_rows))
        return _output_column(
            udf(None, (batch.slice(start, batch_size) for start in range(0, max(num_rows, 1), batch_size)))
        )

    def batches():
        for start in range(0, max(num_rows, 1), batch_size):
            yield tuple(_arrow_column_to_pandas(arg.slice(start, batch_size), serializer) for arg in args)

    arrays = [_pandas_to_arrow_array(output, output_type, serializer) for output, output_type in udf(None, batches())]
    if len(arrays) == 1:
        return arrays[0]
    return pa.concat_arrays(arrays) if arrays else pa.array([])


class PySparkScalarPandasUdf:
    def __init__(
        self,
        udf: Callable[..., Any],
        config,
    ):
        self._udf = udf
        self._max_records_per_batch = config.arrow_max_records_per_batch
        self._serializer = None
        if PYSPARK_VERSION < (4, 3):
            self._serializer = ArrowStreamPandasUDFSerializer(
                timezone=config.session_timezone,
                safecheck=config.arrow_convert_safely,
                assign_cols_by_name=config.assign_columns_by_name,
                df_for_struct=True,
                struct_in_pandas="dict",
                ndarray_as_list=False,
                arrow_cast=False,
                **_pandas_serializer_kwargs(config),
            )

    def __call__(self, args: list[pa.Array], num_rows: int) -> pa.Array:
        return _call_scalar_pandas_udf(self._udf, args, num_rows, self._serializer, self._max_records_per_batch)


class PySparkScalarPandasIterUdf:
    def __init__(
        self,
        udf: Callable[..., Any],
        passthrough_columns: int,
        output_name: str,
        config,
        buffer,
    ):
        self._buffer = buffer
        self._udf = udf
        self._passthrough_columns = passthrough_columns
        self._output_name = output_name
        self._max_records_per_batch = config.arrow_max_records_per_batch
        self._serializer = None
        if PYSPARK_VERSION < (4, 3):
            self._serializer = ArrowStreamPandasUDFSerializer(
                timezone=config.session_timezone,
                safecheck=config.arrow_convert_safely,
                assign_cols_by_name=config.assign_columns_by_name,
                df_for_struct=True,
                struct_in_pandas="dict",
                ndarray_as_list=False,
                arrow_cast=False,
                **_pandas_serializer_kwargs(config),
            )

    def __call__(self, batches: Iterator[pa.RecordBatch]) -> Iterator[pa.RecordBatch]:
        def pandas_batches():
            for batch in batches:
                if self._passthrough_columns:
                    self._buffer.append(batch.select(range(self._passthrough_columns)))
                batch_size = max(batch.num_rows, 1)
                if self._max_records_per_batch > 0:
                    batch_size = min(batch_size, self._max_records_per_batch)
                for start in range(0, batch.num_rows, batch_size):
                    if PYSPARK_VERSION >= (4, 3):
                        yield _pandas_record_batch(
                            batch.select(range(self._passthrough_columns, batch.num_columns)).slice(start, batch_size)
                        )
                    else:
                        yield tuple(
                            _arrow_column_to_pandas(column.slice(start, batch_size), self._serializer)
                            for column in batch.columns[self._passthrough_columns :]
                        )

        passthrough = None
        passthrough_offset = 0
        try:
            for result in self._udf(None, pandas_batches()):
                if PYSPARK_VERSION >= (4, 3):
                    array = result.column(0)
                else:
                    output, output_type = result
                    array = _pandas_to_arrow_array(output, output_type, self._serializer)
                if not self._passthrough_columns:
                    yield pa.RecordBatch.from_arrays([array], names=[self._output_name])
                    continue
                output_offset = 0
                while output_offset < len(array):
                    if passthrough is None or passthrough_offset == passthrough.num_rows:
                        passthrough = self._buffer.popleft()
                        passthrough_offset = 0
                        if passthrough is None:
                            msg = "scalar iterator UDF returned more rows than its input"
                            raise ValueError(msg)
                    length = min(len(array) - output_offset, passthrough.num_rows - passthrough_offset)
                    columns = [column.slice(passthrough_offset, length) for column in passthrough.columns]
                    columns.append(array.slice(output_offset, length))
                    names = [*passthrough.schema.names, self._output_name]
                    yield pa.RecordBatch.from_arrays(columns, names=names)
                    output_offset += length
                    passthrough_offset += length
        finally:
            self._buffer.close()


class PySparkScalarArrowUdf:
    """Arrow-native scalar UDF (eval_type 250).

    The user function receives and returns pyarrow.Array directly.
    No Pandas conversion is performed.
    """

    def __init__(
        self,
        udf: Callable[..., Any],
        _config,
    ):
        self._udf = udf

    def __call__(self, args: list[pa.Array], num_rows: int) -> pa.Array:
        if PYSPARK_VERSION >= (4, 2):
            return _output_column(self._udf(None, iter([_record_batch(args, num_rows=num_rows)])))
        inputs = tuple(args)
        [(output, output_type)] = list(self._udf(None, (inputs,)))
        if isinstance(output, pa.ChunkedArray):
            output = output.combine_chunks()
        if not isinstance(output, pa.Array):
            msg = f"Arrow UDF (eval_type 250) must return a pyarrow.Array, got {type(output).__name__!r}"
            raise TypeError(msg)
        if output.type != output_type:
            output = output.cast(output_type)
        return output


class PySparkScalarArrowIterUdf:
    """Arrow-native scalar iterator UDF (eval_type 251).

    The user function receives and returns Iterator[pyarrow.Array] directly.
    No Pandas conversion is performed.
    """

    def __init__(
        self,
        udf: Callable[..., Any],
        _config,
    ):
        self._udf = udf

    def __call__(self, args: list[pa.Array], num_rows: int) -> pa.Array:
        if PYSPARK_VERSION >= (4, 2):
            return _output_column(self._udf(None, iter([_record_batch(args, num_rows=num_rows)])))
        inputs = tuple(args)
        [(output, output_type)] = list(self._udf(None, [inputs]))
        if isinstance(output, pa.ChunkedArray):
            output = output.combine_chunks()
        if not isinstance(output, pa.Array):
            msg = f"Arrow iterator UDF (eval_type 251) must return a pyarrow.Array, got {type(output).__name__!r}"
            raise TypeError(msg)
        if output.type != output_type:
            output = output.cast(output_type)
        return output


class PySparkGroupAggUdf:
    def __init__(
        self,
        udf: Callable[..., Any],
        input_names: Sequence[str],
        config,
    ):
        self._udf = udf
        self._input_names = input_names
        self._serializer = None
        if PYSPARK_VERSION < (4, 3):
            self._serializer = ArrowStreamPandasUDFSerializer(
                timezone=config.session_timezone,
                safecheck=config.arrow_convert_safely,
                assign_cols_by_name=config.assign_columns_by_name,
                df_for_struct=True,
                struct_in_pandas="dict",
                ndarray_as_list=False,
                arrow_cast=False,
                **_pandas_serializer_kwargs(config),
            )

    def __call__(self, args: list[pa.Array]) -> pa.Array:
        if PYSPARK_VERSION >= (4, 3):
            batch = _pandas_record_batch(_record_batch(args, names=self._input_names))
            return _output_column(self._udf(None, iter([iter([batch])])))
        if PYSPARK_VERSION >= (4, 2):
            inputs = _named_arrays_to_pandas(args, self._input_names, self._serializer)
            [(output, output_type)] = list(self._udf(None, ([inputs],)))
            return _pandas_to_arrow_array(output, output_type, self._serializer)
        inputs = _named_arrays_to_pandas(args, self._input_names, self._serializer)
        [(output, output_type)] = list(self._udf(None, (inputs,)))
        return _pandas_to_arrow_array(output, output_type, self._serializer)


class PySparkGroupAggArrowUdf:
    """Arrow-native grouped aggregate UDF (eval_type 252).

    The user function receives pyarrow.Array columns directly and returns
    a scalar. No Pandas conversion is performed.
    """

    def __init__(
        self,
        udf: Callable[..., Any],
        _config,
    ):
        self._udf = udf

    def __call__(self, args: list[pa.Array]) -> pa.Array:
        if PYSPARK_VERSION >= (4, 2):
            batch = _record_batch(args)
            return _output_column(self._udf(None, iter([iter([batch])])))
        [(output, output_type)] = list(self._udf(None, (args,)))
        if isinstance(output, pa.ChunkedArray):
            output = output.combine_chunks()
        if not isinstance(output, pa.Array):
            msg = (
                f"Arrow grouped aggregate UDF (eval_type 252) must return a pyarrow.Array, "
                f"got {type(output).__name__!r}"
            )
            raise TypeError(msg)
        if output.type != output_type:
            output = output.cast(output_type)
        return output


class PySparkGroupMapUdf:
    def __init__(
        self,
        udf: Callable[..., Any],
        input_names: Sequence[str],
        is_pandas: bool,  # noqa: FBT001
        is_iter: bool,  # noqa: FBT001
        config,
    ):
        self._udf = udf
        self._input_names = input_names
        self.is_pandas = is_pandas
        self.is_iter = is_iter
        self._max_records_per_batch = config.arrow_max_records_per_batch
        self._serializer = None
        if PYSPARK_VERSION < (4, 3):
            self._serializer = ArrowStreamPandasUDFSerializer(
                timezone=config.session_timezone,
                safecheck=config.arrow_convert_safely,
                assign_cols_by_name=config.assign_columns_by_name,
                df_for_struct=False,
                struct_in_pandas="dict",
                ndarray_as_list=False,
                arrow_cast=False,
                **_pandas_serializer_kwargs(config),
            )

    def __call__(self, args: list[pa.Array]) -> pa.Array:
        if PYSPARK_VERSION >= (4, 2):
            batch = pa.RecordBatch.from_arrays(args, self._input_names)
            if self.is_pandas:
                if self.is_iter and PYSPARK_VERSION < (4, 3):
                    result = self._udf(None, iter([iter([batch])]))
                    arrays = [
                        _pandas_to_arrow_array(output, output_type, self._serializer)
                        for group_outputs in result
                        for outputs in group_outputs
                        for output, output_type in outputs
                    ]
                    return pa.array([]) if not arrays else pa.concat_arrays(arrays)
                return _output_column(self._udf(None, iter([iter([batch])])))
            return _output_column(self._udf(None, iter([iter([_wrap_struct(batch)])])))
        m = self._max_records_per_batch
        if self.is_pandas:
            inputs = _named_arrays_to_pandas(args, self._input_names, self._serializer)
            if self.is_iter:
                # For iter pandas (eval_type 216), split inputs into multiple batches
                # of at most max_records_per_batch rows, providing them as an iterator.
                # Each batch is a list of Series (one per column).
                n = len(inputs[0]) if inputs else 0

                def pandas_batch_iter():
                    if n == 0:
                        yield [s.iloc[0:0] for s in inputs]
                    else:
                        for start in range(0, n, m):
                            yield [s.iloc[start : start + m] for s in inputs]

                [(output, output_type)] = list(self._udf(None, (pandas_batch_iter(),)))
                # output is a generator of pandas DataFrames - convert each and concatenate
                struct_arrays = [_pandas_to_arrow_array(df, output_type, self._serializer) for df in output]
                if not struct_arrays:
                    return pa.array([], type=output_type)
                return pa.concat_arrays(struct_arrays)
            [[(output, output_type)]] = list(self._udf(None, (inputs,)))
            return _pandas_to_arrow_array(output, output_type, self._serializer)

        # Arrow paths (eval_type 209 non-iter and 215 iter)
        rb = pa.RecordBatch.from_arrays(args, self._input_names)
        if self.is_iter:
            # For iter arrow (eval_type 215), split RecordBatch into multiple batches
            # of at most max_records_per_batch rows.
            n = len(rb)
            batches = [rb] if n == 0 else [rb.slice(i, min(m, n - i)) for i in range(0, n, m)]
        else:
            batches = [rb]
        [(output, output_type)] = list(self._udf(None, (batches,)))
        return _arrow_array_to_output_type(output, output_type)


class PySparkCoGroupMapUdf:
    def __init__(
        self,
        udf: Callable[..., Any],
        left_names: Sequence[str],
        right_names: Sequence[str],
        is_pandas: bool,  # noqa: FBT001
        config,
    ):
        self._udf = udf
        self._left_names = left_names
        self._right_names = right_names
        self.is_pandas = is_pandas
        self._serializer = None
        if PYSPARK_VERSION < (4, 3):
            self._serializer = ArrowStreamPandasUDFSerializer(
                timezone=config.session_timezone,
                safecheck=config.arrow_convert_safely,
                assign_cols_by_name=config.assign_columns_by_name,
                df_for_struct=True,
                struct_in_pandas="dict",
                ndarray_as_list=False,
                arrow_cast=False,
                **_pandas_serializer_kwargs(config),
            )

    def __call__(self, left: list[pa.Array], right: list[pa.Array]) -> pa.Array:
        if PYSPARK_VERSION >= (4, 3):
            if self.is_pandas:
                left = [_pandas_arrow_array(column) for column in left]
                right = [_pandas_arrow_array(column) for column in right]
            inputs = (
                [pa.RecordBatch.from_arrays(left, self._left_names)],
                [pa.RecordBatch.from_arrays(right, self._right_names)],
            )
            return _output_column(self._udf(None, iter([inputs])))
        if self.is_pandas:
            inputs = [
                _named_arrays_to_pandas(left, self._left_names, self._serializer),
                _named_arrays_to_pandas(right, self._right_names, self._serializer),
            ]
            [[(output, output_type)]] = list(self._udf(None, (inputs,)))
            return _pandas_to_arrow_array(output, output_type, self._serializer)

        inputs = [
            [pa.RecordBatch.from_arrays(left, self._left_names)],
            [pa.RecordBatch.from_arrays(right, self._right_names)],
        ]
        [(output, output_type)] = list(self._udf(None, (inputs,)))
        return _arrow_array_to_output_type(output, output_type)


class PySparkMapPandasIterUdf:
    def __init__(
        self,
        udf: Callable[..., Iterator[pd.DataFrame]],
        config,
    ):
        self._udf = udf
        self._serializer = None
        if PYSPARK_VERSION < (4, 3):
            self._serializer = ArrowStreamPandasUDFSerializer(
                timezone=config.session_timezone,
                safecheck=config.arrow_convert_safely,
                assign_cols_by_name=config.assign_columns_by_name,
                df_for_struct=True,
                struct_in_pandas="dict",
                ndarray_as_list=False,
                arrow_cast=False,
                **_pandas_serializer_kwargs(config),
            )

    def __call__(self, args: Iterator[pa.RecordBatch]) -> Iterator[pa.RecordBatch]:
        if PYSPARK_VERSION >= (4, 3):
            inputs = (_wrap_struct(_pandas_record_batch(batch)) for batch in args)
            return (_flatten_struct(batch) for batch in self._udf(None, inputs))
        output = self._udf(None, ((self._convert_input(x),) for x in args))
        return (self._convert_output(x, t) for x, t in output)

    def _convert_input(self, batch: pa.RecordBatch) -> pd.DataFrame:
        return _arrow_column_to_pandas(batch.to_struct_array(), self._serializer)

    def _convert_output(self, df: pd.DataFrame, data_type: pa.DataType) -> pa.RecordBatch:
        array = _pandas_to_arrow_array(df, data_type, self._serializer)
        return pa.RecordBatch.from_struct_array(array)


class PySparkMapArrowIterUdf:
    def __init__(self, udf: Callable[..., Iterator[pa.RecordBatch]]):
        self._udf = udf

    def __call__(self, args: Iterator[pa.RecordBatch]) -> Iterator[pa.RecordBatch]:
        if PYSPARK_VERSION >= (4, 2):
            output = self._udf(None, (_wrap_struct(batch) for batch in args))
            return (_flatten_struct(batch) for batch in output)
        output = self._udf(None, ((x,) for x in args))
        return (x for x, _ in output)


class PySparkTableUdf:
    def __init__(
        self,
        udf: Callable[..., Any],
        input_types: Sequence[pa.DataType],
        passthrough_columns: int,
        output_schema: pa.Schema,
        config,
    ):
        self._udf = udf
        self._passthrough_columns = passthrough_columns
        self._batch_size = config.arrow_max_records_per_batch
        if self._batch_size <= 0:
            msg = f"invalid batch size: {self._batch_size}"
            raise ValueError(msg)
        self._output_schema = output_schema
        self._passthrough_fields = [output_schema.field(i) for i in range(passthrough_columns)]
        self._return_fields = [output_schema.field(i) for i in range(passthrough_columns, len(output_schema.names))]
        self._arg_converters = [_get_converter(t) for t in input_types[passthrough_columns:]]
        self._return_converter = StructConverter(pa.struct(self._return_fields))

    def __call__(self, args: Iterator[pa.RecordBatch]) -> Iterator[pa.RecordBatch]:
        for chunk in batched(self._iter_output_rows(args), self._batch_size):
            passthrough_rows = [p for p, _ in chunk]
            return_rows = [r for _, r in chunk]
            passthrough_arrays = [
                pa.concat_arrays([pa.nulls(1, type=field.type) if p is None else p[i] for p in passthrough_rows])
                for i, field in enumerate(self._passthrough_fields)
            ]
            return_batch = pa.RecordBatch.from_struct_array(self._return_converter.from_pyspark(return_rows))
            if not self._passthrough_fields and not self._return_fields:
                yield return_batch
            else:
                yield pa.RecordBatch.from_arrays(
                    passthrough_arrays + list(return_batch.columns),
                    schema=self._output_schema,
                )

    def _iter_input_rows(self, args: Iterator[pa.RecordBatch]) -> Iterator[tuple[tuple[pa.Array, ...], tuple]]:
        for batch in args:
            passthrough_cols = [batch.column(i) for i in range(self._passthrough_columns)]
            arg_cols = [batch.column(i) for i in range(self._passthrough_columns, batch.num_columns)]
            if len(arg_cols) > 0:
                converted_args = tuple(c.to_pyspark(a) for a, c in zip(arg_cols, self._arg_converters, strict=True))
                for row_idx, arg_row in enumerate(zip(*converted_args, strict=True)):
                    yield tuple(col.slice(row_idx, 1) for col in passthrough_cols), arg_row
            else:
                for row_idx in range(batch.num_rows):
                    yield tuple(col.slice(row_idx, 1) for col in passthrough_cols), ()

    def _iter_output_rows(self, args: Iterator[pa.RecordBatch]) -> Iterator[tuple[tuple[pa.Array, ...] | None, tuple]]:
        args1, args2 = itertools.tee(args)
        if sum(1 for _ in args2) == 0:
            return
        (rows1, rows2) = itertools.tee(self._iter_input_rows(args1))
        inputs = (arg_row for _, arg_row in rows2)
        outputs = self._udf(None, inputs)
        empty = tuple([None] * len(self._return_fields))
        last_passthrough: tuple[pa.Array, ...] | None = None
        for row, it in itertools.zip_longest(rows1, outputs):
            if row is None:
                passthrough = last_passthrough
            else:
                passthrough, _ = row
                last_passthrough = passthrough
            for out in it:
                if out is None:
                    yield passthrough, empty
                else:
                    yield passthrough, tuple(out)


class PySparkArrowTableUdf:
    def __init__(
        self,
        udf: Callable[..., Iterator[pa.RecordBatch]],
        input_names: Sequence[str],
        input_types: Sequence[pa.DataType],
        passthrough_columns: int,
        output_schema: pa.Schema,
        config,
    ):
        self._udf = udf
        self._input_names = input_names
        self._passthrough_columns = passthrough_columns
        self._output_schema = output_schema
        self._output_type = pa.struct([output_schema.field(i) for i in range(len(output_schema.names))])
        self._use_legacy = config.python_udtf_pandas_conversion_enabled or (3,) <= PYSPARK_VERSION < (4, 1)
        if self._use_legacy and PYSPARK_VERSION < (4, 3):
            if (3,) <= PYSPARK_VERSION < (4, 1):
                self._serializer = ArrowStreamPandasUDTFSerializer(
                    timezone=config.session_timezone, safecheck=config.arrow_convert_safely
                )
            elif (4, 1) <= PYSPARK_VERSION < (4, 2):
                spark_input_types = [from_arrow_type(t) for t in input_types]
                self._serializer = ArrowStreamPandasUDTFSerializer(
                    timezone=config.session_timezone,
                    safecheck=config.arrow_convert_safely,
                    input_types=spark_input_types,
                    int_to_decimal_coercion_enabled=config.python_udf_pandas_int_to_decimal_coercion_enabled,
                )
            else:
                input_type = StructType(
                    [
                        StructField(name, from_arrow_type(data_type), True)
                        for name, data_type in zip(input_names, input_types, strict=True)
                    ]
                )
                self._serializer = ArrowStreamPandasUDTFSerializer(
                    timezone=config.session_timezone,
                    safecheck=config.arrow_convert_safely,
                    input_type=input_type,
                    prefer_int_ext_dtype=config.python_udf_pandas_prefer_int_extension_dtype,
                    int_to_decimal_coercion_enabled=config.python_udf_pandas_int_to_decimal_coercion_enabled,
                )

    def __call__(self, args: Iterator[pa.RecordBatch]) -> Iterator[pa.RecordBatch]:
        if self._use_legacy and PYSPARK_VERSION < (4, 3):
            return self._call_legacy(args)
        return self._call_arrow(args)

    def _call_arrow(self, args: Iterator[pa.RecordBatch]) -> Iterator[pa.RecordBatch]:
        first = next(args, None)
        if first is None:
            return
        args = itertools.chain([first], args)
        # Tee: one branch for the mapper, one for passthrough extraction.
        batches_for_passthrough, batches_for_mapper = itertools.tee(args)
        if PYSPARK_VERSION >= (4, 1):
            # Spark 4.1+ interprets UDTF argument offsets relative to the input
            # supplied to its worker. Sail's execution batches also include
            # lateral-join passthrough columns, so remove those before invoking
            # the worker and retain the original stream for result expansion.
            def strip_passthrough(batch: pa.RecordBatch) -> pa.RecordBatch:
                return _record_batch(
                    batch.columns[self._passthrough_columns :],
                    names=batch.schema.names[self._passthrough_columns :],
                    num_rows=batch.num_rows,
                )

            batches_for_mapper = (strip_passthrough(batch) for batch in batches_for_mapper)
        outputs = self._udf(None, batches_for_mapper)

        # Extract 1-row Arrow slices for passthrough columns so sub-microsecond TIME(7..9)
        # and Arrow-native nested types are preserved without Python round-tripping.
        def iter_passthrough_slices() -> Iterator[tuple[pa.Array, ...]]:
            for batch in batches_for_passthrough:
                cols = [batch.column(i) for i in range(self._passthrough_columns)]
                for row_idx in range(batch.num_rows):
                    yield tuple(col.slice(row_idx, 1) for col in cols)

        last: tuple[pa.Array, ...] | None = None
        for passthrough, result in itertools.zip_longest(iter_passthrough_slices(), outputs):
            # terminate() inherits the last input row even when eval() emitted no rows.
            if passthrough is None:
                passthrough = last  # noqa: PLW2901
            else:
                last = passthrough
            if PYSPARK_VERSION >= (4, 3):
                out = _flatten_struct(result) if result is not None else None
            else:
                out = result[0] if result is not None else None
            if out is None or out.num_rows == 0:
                continue
            out_batch = out.combine_chunks().to_batches()[0] if isinstance(out, pa.Table) else out
            if self._passthrough_columns == 0:
                yield out_batch
                continue
            num_rows = out_batch.num_rows
            passthrough_arrays = []
            passthrough_fields = []
            for i in range(self._passthrough_columns):
                field = self._output_schema.field(i)
                if passthrough is not None:
                    passthrough_arrays.append(pa.concat_arrays([passthrough[i]] * num_rows))
                else:
                    passthrough_arrays.append(pa.nulls(num_rows, type=field.type))
                passthrough_fields.append(field)
            yield pa.RecordBatch.from_arrays(
                passthrough_arrays + [out_batch.column(i) for i in range(out_batch.num_columns)],
                schema=pa.schema(
                    passthrough_fields + [out_batch.schema.field(i) for i in range(out_batch.num_columns)]
                ),
            )

    def _call_legacy(self, args: Iterator[pa.RecordBatch]) -> Iterator[pa.RecordBatch]:
        for output in self._iter_output_legacy(args):
            if PYSPARK_VERSION >= (4, 2):
                array = _pandas_to_arrow_array(output, self._output_type, self._serializer)
            else:
                array = self._serializer._create_struct_array(output, self._output_type)  # noqa: SLF001
            yield pa.RecordBatch.from_struct_array(array)

    def _iter_input_legacy(self, args: Iterator[pa.RecordBatch]) -> Iterator[tuple[pd.Series]]:
        for batch in args:
            arrays = batch.to_struct_array().flatten()
            columns = tuple(_arrow_column_to_pandas(x, self._serializer) for x in arrays)
            if len(columns) == 0 and PYSPARK_VERSION >= (4, 1):
                # PySpark 4.1+ legacy mapper uses len(a[0]) for num_rows.
                # Preserve the row count for 0-column batches (e.g. 0-arg UDTFs).
                yield (pd.Series(range(batch.num_rows)),)
            else:
                yield columns

    def _iter_output_legacy(self, args: Iterator[pa.RecordBatch]) -> Iterator[pd.DataFrame]:
        args1, args2 = itertools.tee(args)
        if sum(1 for _ in args2) == 0:
            return
        (batches1, batches2) = itertools.tee(self._iter_input_legacy(args1))
        # PySpark 3.x/4.0 mapper receives sliced non-passthrough columns.
        # PySpark 4.1+ receives full tuples and selects columns via args_kwargs_offsets.
        inputs = (x[self._passthrough_columns :] for x in batches2) if (3,) <= PYSPARK_VERSION < (4, 1) else batches2
        outputs = self._udf(None, inputs)
        last = None
        for passthrough, (out, *_) in itertools.zip_longest(self._iter_passthrough(batches1), outputs):
            # terminate() inherits the last input row even when eval() emitted no rows.
            if passthrough is None:
                passthrough = last  # noqa: PLW2901
            else:
                last = passthrough
            if out is None or len(out) == 0:
                continue
            df = pd.DataFrame(index=out.index)
            if passthrough is not None:
                for v, name in zip(passthrough, self._input_names, strict=False):
                    df[name] = [v] * len(out)
            else:
                for name in self._input_names:
                    df[name] = [None] * len(out)
            for col in out:
                df[col] = out[col]
            yield df

    def _iter_passthrough(self, batches: Iterator[tuple]) -> Iterator[tuple]:
        if self._passthrough_columns > 0:
            for batch in batches:
                yield from zip(*batch[: self._passthrough_columns], strict=True)
        else:
            for batch in batches:
                if len(batch) > 0:
                    first, *_ = batch
                    for _ in range(len(first)):
                        yield ()
                else:
                    yield ()


def _is_geo_struct_type(data_type: pa.DataType) -> bool:
    if not isinstance(data_type, pa.StructType):
        return False
    return any(field.name == "wkb" and field.metadata is not None and b"srid" in field.metadata for field in data_type)


def _spark_type_from_arrow_field(field: pa.Field) -> DataType:
    t = field.type
    metadata = field.metadata
    while isinstance(t, pa.DictionaryType):
        t = t.value_type
    if _SparkTimeType is not None and pa.types.is_time(t):
        precision = _TIME_UNIT_DEFAULT_PRECISION.get(t.unit, 6)
        if metadata and _SPARK_TIME_PRECISION_METADATA_KEY in metadata:
            try:
                parsed = int(metadata[_SPARK_TIME_PRECISION_METADATA_KEY].decode())
            except (ValueError, UnicodeDecodeError):
                pass
            else:
                if 0 <= parsed <= _MAX_TIME_PRECISION:
                    precision = parsed
        return _SparkTimeType(precision)
    if isinstance(t, pa.StructType):
        if _is_variant_struct_type(t) or _is_geo_struct_type(t):
            return from_arrow_type(t)
        return StructType(
            [
                StructField(
                    child.name,
                    _spark_type_from_arrow_field(child),
                    nullable=child.nullable,
                    metadata=_from_arrow_metadata(child.metadata) if _from_arrow_metadata is not None else None,
                )
                for child in t
            ]
        )
    if isinstance(t, _PYARROW_LIST_TYPES):
        return ArrayType(
            _spark_type_from_arrow_field(t.value_field),
            containsNull=t.value_field.nullable,
        )
    if isinstance(t, pa.MapType):
        return MapType(
            _spark_type_from_arrow_field(t.key_field),
            _spark_type_from_arrow_field(t.item_field),
            valueContainsNull=t.item_field.nullable,
        )
    return from_arrow_type(t)


def _annotate_arrow_field_from_spark_type(arrow_field: pa.Field, spark_type: DataType) -> pa.Field:
    if _SparkTimeType is None:
        return arrow_field
    if isinstance(spark_type, _SparkTimeType):
        meta = dict(arrow_field.metadata) if arrow_field.metadata else {}
        meta[_SPARK_TIME_PRECISION_METADATA_KEY] = str(spark_type.precision).encode()
        return arrow_field.with_metadata(meta)
    if isinstance(spark_type, StructType) and isinstance(arrow_field.type, pa.StructType):
        if len(spark_type.fields) == len(arrow_field.type):
            children = [
                _annotate_arrow_field_from_spark_type(af, sf.dataType)
                for af, sf in zip(arrow_field.type, spark_type.fields, strict=True)
            ]
            return pa.field(
                arrow_field.name,
                pa.struct(children),
                nullable=arrow_field.nullable,
                metadata=arrow_field.metadata,
            )
    elif isinstance(spark_type, ArrayType) and isinstance(arrow_field.type, _PYARROW_LIST_TYPES):
        elem = _annotate_arrow_field_from_spark_type(arrow_field.type.value_field, spark_type.elementType)
        if isinstance(arrow_field.type, pa.LargeListType):
            list_type = pa.large_list(elem)
        elif isinstance(arrow_field.type, pa.FixedSizeListType):
            list_type = pa.list_(elem, arrow_field.type.list_size)
        elif _PYARROW_HAS_VIEW_TYPES and isinstance(arrow_field.type, pa.ListViewType):
            list_type = pa.list_view(elem)
        elif _PYARROW_HAS_VIEW_TYPES and isinstance(arrow_field.type, pa.LargeListViewType):
            list_type = pa.large_list_view(elem)
        else:
            list_type = pa.list_(elem)
        return pa.field(
            arrow_field.name,
            list_type,
            nullable=arrow_field.nullable,
            metadata=arrow_field.metadata,
        )
    elif isinstance(spark_type, MapType) and isinstance(arrow_field.type, pa.MapType):
        key_field = _annotate_arrow_field_from_spark_type(arrow_field.type.key_field, spark_type.keyType)
        item_field = _annotate_arrow_field_from_spark_type(arrow_field.type.item_field, spark_type.valueType)
        return pa.field(
            arrow_field.name,
            pa.map_(key_field, item_field),
            nullable=arrow_field.nullable,
            metadata=arrow_field.metadata,
        )
    return arrow_field


def analyze_udtf(handler, arguments):
    """
    Call the Python UDTF's ``analyze`` static method to determine the return type.

    Parameters
    ----------
    handler : type
        The UDTF class (already loaded and unpickled).
    arguments : list of tuples (arrow_field, is_constant, value_array, kwarg_name, is_table)
        - arrow_field: a PyArrow field (with metadata) for this argument
        - is_constant: bool, whether the argument is a constant expression
        - value_array: a single-element PyArrow array with the literal value, or None
        - kwarg_name: str or None, the keyword argument name if applicable
        - is_table: bool, whether the argument is a TABLE argument

    Returns
    -------
    pa.Schema
        A PyArrow schema representing the UDTF's return type.
    """
    import inspect
    from textwrap import dedent

    from pyspark.sql.pandas.types import to_arrow_schema
    from pyspark.sql.udtf import AnalyzeArgument, AnalyzeResult

    args = []
    kwargs = {}

    for arrow_field, is_constant, value_array, kwarg_name, is_table in arguments:
        spark_type = _spark_type_from_arrow_field(arrow_field)
        value = value_array.to_pylist()[0] if value_array is not None else None
        arg = AnalyzeArgument(
            dataType=spark_type,
            value=value,
            isTable=is_table,
            isConstantExpression=is_constant,
        )
        if kwarg_name is not None:
            kwargs[kwarg_name] = arg
        else:
            args.append(arg)

    udtf_name = getattr(handler, "__name__", "")
    error_prefix = f"Failed to evaluate the user-defined table function '{udtf_name}'"

    def format_error(msg):
        return dedent(msg).replace("\n", " ")

    # Check that the arguments match the analyze() signature before calling it.
    try:
        inspect.signature(handler.analyze).bind(*args, **kwargs)
    except TypeError as e:
        raise TypeError(
            format_error(
                f"""
                {error_prefix} because the function arguments did not match the expected
                signature of the static 'analyze' method ({e}). Please update the query so that
                this table function call provides arguments matching the expected signature, or
                else update the table function so that its static 'analyze' method accepts the
                provided arguments, and then try the query again."""
            )
        ) from e

    result = handler.analyze(*args, **kwargs)

    if not isinstance(result, AnalyzeResult):
        raise TypeError(
            format_error(
                f"""
                {error_prefix} because the static 'analyze' method expects a result of type
                pyspark.sql.udtf.AnalyzeResult, but instead this method returned a value of
                type: {type(result)}"""
            )
        )

    arrow_schema = to_arrow_schema(result.schema)
    if _SparkTimeType is not None and len(arrow_schema) == len(result.schema.fields):
        annotated_fields = [
            _annotate_arrow_field_from_spark_type(af, sf.dataType)
            for af, sf in zip(arrow_schema, result.schema.fields, strict=True)
        ]
        arrow_schema = pa.schema(annotated_fields, metadata=arrow_schema.metadata)
    return arrow_schema
