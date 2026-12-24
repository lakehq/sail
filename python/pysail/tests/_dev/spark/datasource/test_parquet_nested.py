# SPDX-License-Identifier: Apache-2.0

"""Nested columns that Sail writes to Parquet files are read back by PyArrow.

The rows reach Sail as an Arrow file, so that the columns have the Arrow data
types of the input, including the types that Spark does not have (large lists,
list views, dictionaries, and strings and binary values as views).
PyArrow reads each file on its own, and its rows are compared with the input.
"""

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pysail.testing.spark.utils.common import is_jvm_spark

pytestmark = pytest.mark.skipif(is_jvm_spark(), reason="Sail only: the input is an Arrow file")

_ROWS = 3000


def _list(i):
    """The list of a row: no list, an empty list, or a list with an item that is missing."""
    if i % 7 == 3:
        return None
    if i % 5 == 0:
        return []
    return [i, None, i + 1][: 1 + i % 3]


def _text(i):
    return None if i % 11 == 4 else f"text-{i % 97}"


def _reversed_list_view(cls, lists, item_type):
    """A list view array whose lists are in the reverse order of the rows in the array of the values."""
    offsets, sizes, values = [0] * len(lists), [0] * len(lists), []
    for row in reversed(range(len(lists))):
        if lists[row] is not None:
            offsets[row], sizes[row] = len(values), len(lists[row])
            values.extend(lists[row])
    offset_type = pa.int64() if cls is pa.LargeListViewArray else pa.int32()
    return cls.from_arrays(
        pa.array(offsets, offset_type),
        pa.array(sizes, offset_type),
        pa.array(values, item_type),
        mask=pa.array([x is None for x in lists]),
    )


def _nested_table():
    ids = list(range(_ROWS))
    lists = [_list(i) for i in ids]
    texts = [_text(i) for i in ids]
    text_lists = [None if x is None else [None if v is None else f"v{v}" for v in x] for x in lists]
    structs = [
        None if i % 13 == 6 else {"a": i, "b": texts[i], "c": lists[i], "d": {"e": [texts[i]], "f": i % 2 == 0}}
        for i in ids
    ]
    struct_type = pa.struct(
        [
            ("a", pa.int32()),
            ("b", pa.string()),
            ("c", pa.list_(pa.int64())),
            ("d", pa.struct([("e", pa.large_list(pa.string_view())), ("f", pa.bool_())])),
        ]
    )
    maps = [None if x is None else [(f"k{j}", [v, v]) for j, v in enumerate(x)] for x in lists]
    dictionary = pa.array(texts, pa.string()).dictionary_encode()
    pairs = pa.array([_text(i // 2 + i % 2) for i in range(2 * _ROWS)], pa.string()).dictionary_encode()
    return pa.table(
        {
            "id": pa.array(ids, pa.int64()),
            "p": pa.array([i % 4 for i in ids], pa.int32()),
            "list": pa.array(lists, pa.list_(pa.int64())),
            "large_list": pa.array(text_lists, pa.large_list(pa.string())),
            # Every row has a list, since PyArrow does not read a fixed size list without a value.
            "fixed_size_list": pa.array([[i, None, -i] for i in ids], pa.list_(pa.int16(), 3)),
            "list_view": _reversed_list_view(pa.ListViewArray, lists, pa.int64()),
            "large_list_view": _reversed_list_view(pa.LargeListViewArray, text_lists, pa.string()),
            "list_of_lists": pa.array(
                [None if x is None else [x, None, []] for x in lists], pa.list_(pa.list_(pa.int64()))
            ),
            "struct": pa.array(structs, struct_type),
            "list_of_structs": pa.array(
                [None if i % 6 == 1 else [structs[i], None] for i in ids], pa.list_(struct_type)
            ),
            "map": pa.array(maps, pa.map_(pa.string(), pa.list_(pa.int64()))),
            "dictionary": dictionary,
            "list_of_dictionaries": pa.ListArray.from_arrays(pa.array(range(0, 2 * _ROWS + 1, 2), pa.int32()), pairs),
            "struct_of_dictionary": pa.StructArray.from_arrays([dictionary], ["x"]),
            "list_of_string_views": pa.array(text_lists, pa.list_(pa.string_view())),
        }
    )


def _rows_by_id(table):
    return sorted(table.to_pylist(), key=lambda row: row["id"])


def _read_files(path, partition_column=None):
    """Reads each data file of the directory with PyArrow, and returns the rows of all files."""
    rows = []
    for file in sorted(path.rglob("*.parquet")):
        # The row groups are read one at a time, since PyArrow does not read
        # nested columns of several row groups into one array.
        parquet_file = pq.ParquetFile(file)
        file_rows = [
            row for i in range(parquet_file.num_row_groups) for row in parquet_file.read_row_group(i).to_pylist()
        ]
        if partition_column is not None:
            value = int(file.parent.name.removeprefix(f"{partition_column}="))
            file_rows = [{**row, partition_column: value} for row in file_rows]
        rows.extend(file_rows)
    return sorted(rows, key=lambda row: row["id"])


@pytest.fixture(scope="module")
def nested_table():
    return _nested_table()


@pytest.fixture
def nested_input(spark, tmp_path, nested_table):
    path = tmp_path / "input.arrow"
    with path.open("wb") as sink, pa.ipc.new_file(sink, nested_table.schema) as writer:
        # The rows arrive in batches of several sizes, and one batch has a single row.
        for start, rows in [(0, 1), (1, 1024), (1025, 700), (1725, _ROWS - 1725)]:
            writer.write_table(nested_table.slice(start, rows))
    return spark.read.format("arrow").load(str(path))


_OPTIONS = {
    "default": {},
    "small_row_groups_and_pages": {"max_row_group_size": "700", "data_page_row_count_limit": "100"},
    "no_dictionary": {"dictionary_enabled": "false"},
    "writer_version_2": {"writer_version": "2.0"},
    "content_defined_chunking": {"content_defined_chunking_enabled": "true"},
}


@pytest.mark.parametrize("options", _OPTIONS.values(), ids=_OPTIONS.keys())
def test_parquet_nested_columns_are_read_back_by_pyarrow(nested_input, nested_table, tmp_path, options):
    path = tmp_path / "plain"
    nested_input.write.options(**options).parquet(str(path))
    assert _read_files(path) == _rows_by_id(nested_table)


@pytest.mark.parametrize("options", _OPTIONS.values(), ids=_OPTIONS.keys())
def test_parquet_nested_columns_of_sorted_partitions_are_read_back_by_pyarrow(
    nested_input, nested_table, tmp_path, options
):
    path = tmp_path / "partitioned"
    frame = nested_input.repartition(3).sortWithinPartitions("p", "id", ascending=[True, False])
    frame.write.options(**options).partitionBy("p").parquet(str(path))
    assert sorted(p.name for p in path.iterdir() if p.is_dir()) == ["p=0", "p=1", "p=2", "p=3"]
    assert _read_files(path, partition_column="p") == _rows_by_id(nested_table)


@pytest.mark.spark(version=">=4", reason="Uses DataFrame.toArrow")
def test_parquet_nested_columns_are_read_back_by_sail(spark, nested_input, nested_table, tmp_path):
    path = tmp_path / "sail"
    # Sail does not read the files of a table with a dictionary column.
    columns = ["id", "list", "large_list", "list_of_lists", "struct", "list_of_structs", "map"]
    nested_input.select(*columns).write.parquet(str(path))
    actual = spark.read.parquet(str(path)).orderBy("id").toArrow()
    assert actual.to_pylist() == _rows_by_id(nested_table.select(columns))
