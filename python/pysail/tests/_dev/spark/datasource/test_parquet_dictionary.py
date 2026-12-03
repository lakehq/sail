# SPDX-License-Identifier: Apache-2.0

"""Dictionary columns that Sail writes to Parquet files are read back with the values of the input.

The rows reach Sail as Arrow files, so that the columns are Arrow dictionaries.
Each input file has dictionaries of its own, and the dictionaries of all files
have more values together than keys of 8 bits can refer to. PyArrow and Sail
read the files that Sail writes, and every value is compared with the input.
"""

import datetime
import decimal
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pysail.testing.spark.utils.common import is_jvm_spark

pytestmark = pytest.mark.skipif(is_jvm_spark(), reason="Sail only: the input is an Arrow file")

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
    "partition_by": lambda df: df.write.partitionBy("p"),
    "partition_by_one_open_file": lambda df: df.write.partitionBy("p").option("max_open_files_per_task", "1"),
}

# An exchange of rows between the workers of a cluster does not combine batches
# that have dictionaries of their own.
_EXCHANGES_ROWS = os.environ.get("SAIL_MODE") in ("local-cluster", "kubernetes-cluster")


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
    if _EXCHANGES_ROWS and write != "plain":
        pytest.skip("the rows of the write are exchanged between the workers of the cluster")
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
