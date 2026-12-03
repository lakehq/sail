# SPDX-License-Identifier: Apache-2.0

"""Dictionary columns that Sail writes to Parquet files are read back with the values of the input.

The rows reach Sail as Arrow files, so that the columns are Arrow dictionaries.
Each input file has dictionaries of its own, and the dictionaries of all files
have more values together than keys of 8 bits can refer to. PyArrow and Sail
read the files that Sail writes, and every value is compared with the input.
"""

import datetime
import decimal

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pysail.testing._dev.spark.parquet_dictionary import NARROW_KEYS, encode_arrow_schema
from pysail.testing.spark.utils.common import is_jvm_spark

pytestmark = pytest.mark.skipif(is_jvm_spark(), reason="Sail only: uses Arrow IPC inputs and Arrow Float16 types")

_FILE_ROWS = (1060, 307, 500)
_DICTIONARY_VALUES = 100

_VALUES = {
    "string": lambda r: pa.array([f"s{i}" for i in r], pa.string()),
    "large_string": lambda r: pa.array([f"s{i}" for i in r], pa.large_string()),
    "string_view": lambda r: pa.array([f"a string view value {i}" for i in r], pa.string_view()),
    "binary": lambda r: pa.array([b"v%d" % i for i in r], pa.binary()),
    "binary_view": lambda r: pa.array([b"a binary view value %d" % i for i in r], pa.binary_view()),
    "fixed_size_binary": lambda r: pa.array([b"%04d" % i for i in r], pa.binary(4)),
    "boolean": lambda r: pa.array([i % 2 == 0 for i in r], pa.bool_()),
    "int64": lambda r: pa.array([i * 1000003 for i in r], pa.int64()),
    "float64": lambda r: pa.array([i + 0.5 for i in r], pa.float64()),
    "decimal": lambda r: pa.array([decimal.Decimal(i) / 100 for i in r], pa.decimal128(10, 2)),
    "date": lambda r: pa.array([datetime.date(2000, 1, 1) + datetime.timedelta(days=i) for i in r], pa.date32()),
    "timestamp": lambda r: pa.array([1600000000000000 + i * 1000001 for i in r], pa.timestamp("us", "UTC")),
}

_KEYS = {"int8": pa.int8(), "uint8": pa.uint8(), "int16": pa.int16(), "int32": pa.int32()}

# The types of the values in the Parquet file of PyArrow, which does not write views.
_PLAIN_TYPES = {pa.string_view(): pa.string(), pa.binary_view(): pa.binary()}

# The keys that the files record for the keys of the input: keys of 8 and 16 bits
# cannot refer to the values of all dictionaries of the rows that share a file.
_FILE_KEYS = {"int8": pa.int32(), "uint8": pa.uint32(), "int16": pa.int32(), "int32": pa.int32()}

# The columns that the files record as dictionaries, which are the strings and binary values.
# The files record the type of the values for the other columns.
_FILE_VALUES = {
    "string": pa.string(),
    "large_string": pa.string(),
    "string_view": pa.string(),
    "binary": pa.binary(),
    "binary_view": pa.binary(),
}


def _batch(file_index, first_id, rows, key_type):
    """The rows of an input file, whose dictionaries have values that no other file has.

    The rows are returned with the dictionaries, and with the values in place of the dictionaries.
    """
    ids = pa.array(range(first_id, first_id + rows), pa.int64())
    columns = {"id": ids, "p": pa.array([(first_id + i) % 8 for i in range(rows)], pa.int32())}
    batches = (dict(columns), dict(columns))
    keys = pa.array(
        [None if i % 17 == 3 else (i * 7 + file_index) % _DICTIONARY_VALUES for i in range(2 * rows)], key_type
    )
    offsets = pa.array(range(0, 2 * rows + 1, 2), pa.int32())
    key_items = keys.to_pylist()
    for name, values_of in _VALUES.items():
        values = values_of(range(file_index * _DICTIONARY_VALUES, (file_index + 1) * _DICTIONARY_VALUES))
        dictionary = pa.DictionaryArray.from_arrays(keys, values)
        items = values.to_pylist()
        plain = pa.array(
            [None if key is None else items[key] for key in key_items], _PLAIN_TYPES.get(values.type, values.type)
        )
        for columns, pairs in zip(batches, (dictionary, plain), strict=True):
            # The column is created again for the plain values, since PyArrow does not write slices of all types.
            column = pairs.slice(0, rows) if pairs is dictionary else pa.array(pairs.to_pylist()[:rows], pairs.type)
            columns[name] = column
            columns[f"list_of_{name}"] = pa.ListArray.from_arrays(offsets, pairs)
            columns[f"struct_of_{name}"] = pa.StructArray.from_arrays([column], names=["x"])
    return tuple(pa.RecordBatch.from_pydict(columns) for columns in batches)


@pytest.fixture(scope="module", params=_KEYS.keys())
def dictionary_input(request, tmp_path_factory):
    """The type of the keys that the files record, a directory of Arrow files, a Parquet file
    with the same rows without dictionaries, and the rows by their id."""
    path = tmp_path_factory.mktemp(f"dictionary-{request.param}")
    source = path / "source"
    source.mkdir()
    plain, first_id = [], 0
    for file_index, rows in enumerate(_FILE_ROWS):
        batch, plain_batch = _batch(file_index, first_id, rows, _KEYS[request.param])
        first_id += rows
        with (source / f"f{file_index}.arrow").open("wb") as sink, pa.ipc.new_file(sink, batch.schema) as writer:
            writer.write_batch(batch)
        plain.append(plain_batch)
    plain = pa.Table.from_batches(plain)
    pq.write_table(plain, path / "plain.parquet")
    return _FILE_KEYS[request.param], source, path / "plain.parquet", {row["id"]: row for row in plain.to_pylist()}


_WRITES = {
    "plain": lambda df: df.write,
    "coalesce": lambda df: df.coalesce(1).write,
    "repartition": lambda df: df.repartition(4).write,
    "order_by": lambda df: df.orderBy("id").write,
    "partition_by": lambda df: df.write.partitionBy("p"),
    "partition_by_one_open_file": lambda df: df.write.partitionBy("p").option("max_open_files_per_task", "1"),
}


def _read_files(path, key_type):
    """Reads each data file of the directory with PyArrow, and returns the rows of all files by their id.

    Each file must record a dictionary with the type of the keys for strings and binary values,
    and the type of the values for the other columns.
    """
    rows = {}
    for file in sorted(path.rglob("*.parquet")):
        table = pq.ParquetFile(file).read()
        for name, value_type in _FILE_VALUES.items():
            dictionary = pa.dictionary(key_type, value_type)
            assert table.schema.field(name).type == dictionary
            assert table.schema.field(f"list_of_{name}").type == pa.list_(dictionary)
            assert table.schema.field(f"struct_of_{name}").type == pa.struct([("x", dictionary)])
        for name in _VALUES.keys() - _FILE_VALUES.keys():
            value_type = _VALUES[name](range(1)).type
            assert table.schema.field(name).type == value_type
            assert table.schema.field(f"list_of_{name}").type == pa.list_(value_type)
            assert table.schema.field(f"struct_of_{name}").type == pa.struct([("x", value_type)])
        file_rows = table.to_pylist()
        if file.parent != path:
            value = int(file.parent.name.removeprefix("p="))
            file_rows = [{**row, "p": value} for row in file_rows]
        assert not rows.keys() & {row["id"] for row in file_rows}
        rows.update((row["id"], row) for row in file_rows)
    return rows


def _checksums(df):
    """The number of rows and a checksum of the values of each column that Sail reads from Parquet files."""
    columns = [f"{prefix}{name}" for name in _VALUES for prefix in ("", "list_of_", "struct_of_")]
    return df.selectExpr("count(*)", *[f"sum(xxhash64(id, `{x}`))" for x in columns]).collect()[0]


@pytest.mark.parametrize("write", _WRITES.keys())
def test_parquet_dictionary_columns_are_read_back(spark, dictionary_input, tmp_path, write):
    key_type, source, plain, expected = dictionary_input
    path = tmp_path / "table"
    _WRITES[write](spark.read.format("arrow").load(str(source))).parquet(str(path))
    assert _read_files(path, key_type) == expected
    actual, reference = spark.read.parquet(str(path)), spark.read.parquet(str(plain))
    # The type of the partition column is not compared, since it comes from the names of the directories.
    actual_types, reference_types = (
        {x.name: x.dataType for x in df.schema if x.name != "p"} for df in (actual, reference)
    )
    assert actual_types == reference_types
    assert _checksums(actual) == _checksums(reference)


@pytest.mark.parametrize("key_name", NARROW_KEYS.keys())
def test_pyarrow_narrow_and_special_dictionary_parquet_read(spark, tmp_path, key_name):
    """External PyArrow Parquet files with narrow (<32-bit) and non-byte-array ARROW:schema
    dictionaries read cleanly without key overflow or unsupported-dictionary reader errors,
    including schema inference and unsigned/temporal statistics in infer_file_meta.
    """
    key_type = NARROW_KEYS[key_name]
    direct_path = tmp_path / f"direct_{key_name}.parquet"

    # 3 batches x 100 distinct values = 300 distinct values (> Int8 max 128 and UInt8 max 256).
    batches = []
    for batch_idx in range(3):
        n = 100
        base = batch_idx * n
        keys = pa.array(range(n), type=key_type)
        bool_keys = pa.array([i % 2 for i in range(n)], type=key_type)
        list_keys = pa.array([i % n for i in range(2 * n)], type=key_type)
        offsets = pa.array(range(0, 2 * n + 1, 2), type=pa.int32())
        large_offsets = pa.array(range(0, 2 * n + 1, 2), type=pa.int64())

        str_dict = pa.DictionaryArray.from_arrays(keys, pa.array([f"s_{base + i}" for i in range(n)], pa.string()))
        lstr_dict = pa.DictionaryArray.from_arrays(
            keys, pa.array([f"ls_{base + i}" for i in range(n)], pa.large_string())
        )
        bin_dict = pa.DictionaryArray.from_arrays(
            keys, pa.array([f"b_{base + i}".encode() for i in range(n)], pa.binary())
        )
        fsb_dict = pa.DictionaryArray.from_arrays(
            keys, pa.array([(base + i).to_bytes(4, "big") for i in range(n)], pa.binary(4))
        )
        bool_dict = pa.DictionaryArray.from_arrays(bool_keys, pa.array([False, True], pa.bool_()))
        i64_dict = pa.DictionaryArray.from_arrays(keys, pa.array([(base + i) * 1000 for i in range(n)], pa.int64()))
        u32_vals = [2**32 - 1 if (batch_idx == 2 and i == n - 1) else 10 + base + i for i in range(n)]
        u32_dict = pa.DictionaryArray.from_arrays(keys, pa.array(u32_vals, pa.uint32()))
        dec128_dict = pa.DictionaryArray.from_arrays(
            keys, pa.array([decimal.Decimal(base + i) / 100 for i in range(n)], pa.decimal128(10, 2))
        )
        ts_dict = pa.DictionaryArray.from_arrays(
            keys,
            pa.array(
                [1_700_000_000_000_000 + (base + i) * 1_000_000 for i in range(n)],
                pa.timestamp("us", "UTC"),
            ),
        )

        list_str_dict = pa.DictionaryArray.from_arrays(
            list_keys, pa.array([f"item_{base + i}" for i in range(n)], pa.string())
        )
        map_key_dict = pa.DictionaryArray.from_arrays(keys, pa.array([f"k_{base + i}" for i in range(n)], pa.string()))
        map_val_dict = pa.DictionaryArray.from_arrays(keys, pa.array([base + i for i in range(n)], pa.int64()))
        map_offsets = pa.array(range(n + 1), type=pa.int32())

        batch = pa.RecordBatch.from_pydict(
            {
                "id": pa.array(range(base, base + n), pa.int64()),
                "s": str_dict,
                "ls": lstr_dict,
                "b": bin_dict,
                "fsb": fsb_dict,
                "flag": bool_dict,
                "i64": i64_dict,
                "u32": u32_dict,
                "dec128": dec128_dict,
                "ts": ts_dict,
                "st": pa.StructArray.from_arrays([str_dict, bool_dict], names=["x", "y"]),
                "lst": pa.ListArray.from_arrays(offsets, list_str_dict),
                "llst": pa.LargeListArray.from_arrays(large_offsets, list_str_dict),
                "fsl": pa.FixedSizeListArray.from_arrays(list_str_dict, 2),
                "mp": pa.MapArray.from_arrays(map_offsets, map_key_dict, map_val_dict),
            }
        )
        batches.append(batch)

    with pq.ParquetWriter(direct_path, batches[0].schema) as writer:
        for b in batches:
            writer.write_batch(b)

    df = spark.read.parquet(str(direct_path))
    schema_by_name = {f.name: f.dataType.simpleString() for f in df.schema}
    assert schema_by_name["u32"] == "bigint"
    assert schema_by_name["s"] == "string"
    assert schema_by_name["ls"] == "string"
    assert schema_by_name["b"] == "binary"
    assert schema_by_name["fsb"] == "binary"
    assert schema_by_name["flag"] == "boolean"
    assert schema_by_name["dec128"] == "decimal(10,2)"

    # Verify unsigned UInt32 > i32::MAX statistics & filter pushdown (infer_file_meta).
    assert df.where("u32 > 3000000000").select("id", "u32").collect() == [(299, 2**32 - 1)]
    summary = df.selectExpr(
        "count(*)",
        "min(u32)",
        "max(u32)",
        "count(distinct s)",
        "count(distinct ls)",
        "sum(CASE WHEN flag THEN 1 ELSE 0 END)",
        "max(st.x)",
        "size(max(lst))",
        "size(max(llst))",
        "size(max(fsl))",
        "max(mp['k_299'])",
    ).collect()[0]
    assert tuple(summary) == (300, 10, 2**32 - 1, 300, 300, 150, "s_99", 2, 2, 2, 299)


@pytest.mark.parametrize("key_name", NARROW_KEYS.keys())
def test_pyarrow_hinted_views_float16_null_decimal256_and_ree_dictionary_read(spark, tmp_path, key_name):
    """External Parquet files whose ARROW:schema embeds Dictionary over Utf8View, BinaryView,
    Float16, Null, Decimal256, ListView, LargeListView, and RunEndEncoded read cleanly.
    """
    key_type = NARROW_KEYS[key_name]
    path = tmp_path / f"hinted_{key_name}.parquet"
    rows = 300

    physical_table = pa.table(
        {
            "id": pa.array(range(rows), pa.int64()),
            "sv": pa.array([f"string_view_entry_{i}" for i in range(rows)], pa.string()),
            "bv": pa.array([f"binary_view_entry_{i}".encode() for i in range(rows)], pa.binary()),
            "f16": pa.array([np.float16((i % 32) * 0.5) for i in range(rows)], pa.float16()),
            "nul": pa.array([None] * rows, pa.null()),
            "d256": pa.array([decimal.Decimal(i * 125) / 100 for i in range(rows)], pa.decimal256(45, 2)),
            "lv": pa.array([[f"lv_{i}", f"lv_{i + 1}"] for i in range(rows)], pa.list_(pa.string())),
            "llv": pa.array([[f"llv_{i}"] for i in range(rows)], pa.large_list(pa.string())),
            "ree": pa.array([f"ree_{i}" for i in range(rows)], pa.string()),
        }
    )
    dict_str = pa.dictionary(key_type, pa.string())
    hint = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("sv", pa.dictionary(key_type, pa.string_view())),
            pa.field("bv", pa.dictionary(key_type, pa.binary_view())),
            pa.field("f16", pa.dictionary(key_type, pa.float16())),
            pa.field("nul", pa.dictionary(key_type, pa.null())),
            pa.field("d256", pa.dictionary(key_type, pa.decimal256(45, 2))),
            pa.field("lv", pa.list_view(dict_str)),
            pa.field("llv", pa.large_list_view(dict_str)),
            pa.field("ree", pa.run_end_encoded(pa.int16(), dict_str)),
        ]
    )
    with pq.ParquetWriter(path, physical_table.schema, store_schema=False) as writer:
        writer.add_key_value_metadata({"ARROW:schema": encode_arrow_schema(hint)})
        writer.write_table(physical_table, row_group_size=150)

    df = spark.read.parquet(str(path))
    row0, row_last = (
        df.selectExpr(
            "id",
            "sv",
            "decode(bv, 'UTF-8') AS bv_s",
            "typeof(f16) AS f16_ty",
            "CAST(f16 AS FLOAT) AS f16_v",
            "nul",
            "CAST(d256 AS STRING) AS d256_s",
            "lv[0] AS lv0",
            "llv[0] AS llv0",
            "ree",
        )
        .where("id IN (0, 299)")
        .orderBy("id")
        .collect()
    )
    assert tuple(row0) == (
        0,
        "string_view_entry_0",
        "binary_view_entry_0",
        "half float",
        0.0,
        None,
        "0.00",
        "lv_0",
        "llv_0",
        "ree_0",
    )
    assert tuple(row_last) == (
        299,
        "string_view_entry_299",
        "binary_view_entry_299",
        "half float",
        5.5,
        None,
        "373.75",
        "lv_299",
        "llv_299",
        "ree_299",
    )


@pytest.mark.parametrize("key_name", ["int16", "uint16"])
def test_pyarrow_16bit_dictionary_overflow_beyond_65536_distinct_values(spark, tmp_path, key_name):
    """Multi-batch single-row-group Parquet file with 75,000 distinct strings (> UInt16 max 65,536)
    widens Int16/UInt16 dictionary keys to 32-bit so reading never overflows.
    """
    key_type = NARROW_KEYS[key_name]
    path = tmp_path / f"wide_{key_name}.parquet"
    batches = []
    # 3 batches x 25,000 distinct values = 75,000 distinct strings in one row group (> 65,536).
    for batch_idx in range(3):
        n = 25_000
        base = batch_idx * n
        keys = pa.array(range(n), type=key_type)
        vals = pa.array([f"u_{base + i}" for i in range(n)], type=pa.string())
        batches.append(
            pa.RecordBatch.from_pydict(
                {
                    "id": pa.array(range(base, base + n), pa.int64()),
                    "s": pa.DictionaryArray.from_arrays(keys, vals),
                }
            )
        )
    with pq.ParquetWriter(path, batches[0].schema) as writer:
        for b in batches:
            writer.write_batch(b, row_group_size=100_000)

    df = spark.read.parquet(str(path))
    assert df.selectExpr("count(*)", "count(distinct s)").collect() == [(75_000, 75_000)]


def test_pyarrow_narrow_dictionary_merge_schema_and_partition_pruning(spark, tmp_path):
    """Partitioned Parquet directory mixing a narrow-Int8-dictionary file (p=1) and a plain
    Parquet file with widened decimal + extra column (p=2) supports mergeSchema, partition
    pruning, and zero-file-column projections.
    """
    root = tmp_path / "partitioned_merge"
    p1 = root / "p=1"
    p2 = root / "p=2"
    p1.mkdir(parents=True)
    p2.mkdir(parents=True)

    p1_batches = []
    for batch_idx in range(3):
        n = 100
        base = batch_idx * n
        keys = pa.array(range(n), type=pa.int8())
        p1_batches.append(
            pa.RecordBatch.from_pydict(
                {
                    "id": pa.array(range(base, base + n), pa.int64()),
                    "s": pa.DictionaryArray.from_arrays(
                        keys, pa.array([f"d_{base + i}" for i in range(n)], pa.string())
                    ),
                    "dec": pa.DictionaryArray.from_arrays(
                        keys,
                        pa.array([decimal.Decimal(base + i) / 100 for i in range(n)], pa.decimal128(6, 2)),
                    ),
                }
            )
        )
    with pq.ParquetWriter(p1 / "part-0.parquet", p1_batches[0].schema) as writer:
        for b in p1_batches:
            writer.write_batch(b, row_group_size=300)

    pq.write_table(
        pa.table(
            {
                "id": pa.array(range(1000, 1010), pa.int64()),
                "s": pa.array([f"plain_{i}" for i in range(10)], pa.string()),
                "dec": pa.array([decimal.Decimal("12345.67")] * 10, pa.decimal128(10, 2)),
                "extra": pa.array(["present"] * 10, pa.string()),
            }
        ),
        p2 / "part-0.parquet",
    )

    df = spark.read.option("mergeSchema", "true").parquet(str(root))
    schema_by_name = {f.name: f.dataType.simpleString() for f in df.schema}
    assert schema_by_name == {
        "id": "bigint",
        "s": "string",
        "dec": "decimal(10,2)",
        "extra": "string",
        "p": "int",
    }
    assert df.where("p = 1").selectExpr(
        "count(*)",
        "count(distinct s)",
        "max(dec)",
        "count(extra)",
    ).collect() == [(300, 300, decimal.Decimal("2.99"), 0)]
    assert df.groupBy("p").count().orderBy("p").collect() == [(1, 300), (2, 10)]


def test_narrow_dictionary_sort_and_topk(spark, dictionary_input, tmp_path):
    key_type, source, _, expected = dictionary_input
    df = spark.read.format("arrow").load(str(source))

    topk_path = tmp_path / "topk"
    df.orderBy("id").limit(150).write.parquet(str(topk_path))
    topk_rows = _read_files(topk_path, key_type)
    assert topk_rows == {row_id: expected[row_id] for row_id in range(150)}

    sorted_path = tmp_path / "sorted_string"
    df.orderBy("string").write.parquet(str(sorted_path))
    assert _read_files(sorted_path, key_type) == expected
    sorted_files = sorted(sorted_path.rglob("*.parquet"))
    assert len(sorted_files) == 1
    sorted_strings = pq.ParquetFile(sorted_files[0]).read(columns=["string"]).column("string").to_pylist()
    expected_strings = sorted(
        (row["string"] for row in expected.values()),
        key=lambda v: (v is not None, v or ""),
    )
    assert sorted_strings == expected_strings
