# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

"""Integration tests ensuring Delta Lake omits binary min/max statistics from
checkpoint `stats_parsed` decoding, commit JSON stats parsing, and scan pruning,
while preserving `nullCount` and skipping-eligible column statistics."""

from __future__ import annotations

import json
import shutil
import uuid
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest
from pyspark.sql import Row

from pysail.testing.spark.utils.sql import escape_sql_string_literal

_BIN_A = b"\x00\x80\xff"
_BIN_B = b"\x01\x02\x03"


def _checkpoint_parquet(table_path: Path, version: int, policy: str = "classic") -> Path:
    log_path = table_path / "_delta_log"
    if policy == "classic":
        matches = sorted(log_path.glob(f"{version:020d}.checkpoint*.parquet"))
        assert len(matches) == 1, f"expected one classic checkpoint for v{version}, found {matches}"
        return matches[0]
    manifests = sorted(log_path.glob(f"{version:020d}.checkpoint.*.json"))
    assert len(manifests) == 1, f"expected one V2 checkpoint manifest for v{version}, found {manifests}"
    sidecars = []
    for line in manifests[0].read_text(encoding="utf-8").splitlines():
        action = json.loads(line)
        if "sidecar" in action:
            sidecars.append(log_path / "_sidecars" / Path(action["sidecar"]["path"]).name)
    assert len(sidecars) == 1, f"expected one V2 sidecar for v{version}, found {sidecars}"
    assert sidecars[0].is_file()
    return sidecars[0]


def _prune_json_commits_through(table_path: Path, version: int) -> None:
    log_path = table_path / "_delta_log"
    for v in range(version + 1):
        for suffix in (".json", ".crc"):
            candidate = log_path / f"{v:020d}{suffix}"
            if candidate.exists():
                candidate.unlink()


def _make_binary_array(values: list[bytes | None], binary_kind: str) -> pa.Array:
    if binary_kind == "binary":
        return pa.array(values, type=pa.binary())
    if binary_kind == "large_binary":
        return pa.array(values, type=pa.large_binary())
    if binary_kind == "binary_view":
        return pa.array(values, type=pa.binary_view())
    if binary_kind == "fixed_size_binary":
        return pa.array(values, type=pa.binary(3))
    if binary_kind == "dict_binary":
        return pa.array(values, type=pa.binary()).dictionary_encode()
    msg = f"unsupported binary_kind: {binary_kind}"
    raise ValueError(msg)


def _expected_arrow_binary_type(binary_kind: str) -> pa.DataType:
    if binary_kind == "binary":
        return pa.binary()
    if binary_kind == "large_binary":
        return pa.large_binary()
    if binary_kind == "binary_view":
        return pa.binary_view()
    if binary_kind == "fixed_size_binary":
        return pa.binary(3)
    if binary_kind == "dict_binary":
        return pa.dictionary(pa.int32(), pa.binary())
    msg = f"unsupported binary_kind: {binary_kind}"
    raise ValueError(msg)


def _replace_or_append_struct_field(
    struct: pa.StructArray,
    name: str,
    child: pa.Array,
    *,
    nullable: bool = True,
) -> pa.StructArray:
    fields = list(struct.type)
    children = [struct.field(i) for i in range(len(fields))]
    new_field = pa.field(name, child.type, nullable=nullable)
    idx = struct.type.get_field_index(name)
    if idx >= 0:
        fields[idx] = new_field
        children[idx] = child
    else:
        fields.append(new_field)
        children.append(child)
    return pa.StructArray.from_arrays(children, fields=fields, mask=pc.is_null(struct))


def _write_checkpoint_replacement(checkpoint: Path, table: pa.Table) -> None:
    replacement = checkpoint.with_name(f"{checkpoint.stem}.replacement.parquet")
    pq.write_table(table, replacement, store_schema=True)
    replacement.replace(checkpoint)


def _inject_binary_bounds_into_checkpoint(
    table_path: Path,
    checkpoint: Path,
    binary_kind: str,
    *,
    include_bin_only: bool,
) -> None:
    """Injects binary `minValues`/`maxValues` fields (top-level `b`, nested `s.b`, and
    optionally binary-only struct `bin_only.inner`) into a `writeStatsAsJson=false`
    checkpoint Parquet file."""
    table = pq.read_table(checkpoint)
    add_index = table.schema.get_field_index("add")
    add = table.column(add_index).combine_chunks()
    assert add.type.get_field_index("stats") < 0, "checkpoint must omit JSON stats"
    assert add.type.get_field_index("stats_parsed") >= 0, "checkpoint must include stats_parsed"

    paths = add.field("path").to_pylist()
    add_is_null = add.is_null().to_pylist()
    b_values: list[bytes | None] = []
    for is_null, rel_path in zip(add_is_null, paths, strict=True):
        if is_null or rel_path is None:
            b_values.append(None)
        else:
            data_tbl = pq.read_table(table_path / rel_path)
            b_values.append(data_tbl.column("b")[0].as_py())

    stats_parsed = add.field("stats_parsed")
    stats_null_mask = pc.is_null(stats_parsed)
    b_array = _make_binary_array(b_values, binary_kind)
    s_b_array = _make_binary_array(b_values, binary_kind)
    bin_only_inner = _make_binary_array(b_values, binary_kind) if include_bin_only else None

    for bound_name in ("minValues", "maxValues"):
        bound_struct = stats_parsed.field(bound_name) if stats_parsed.type.get_field_index(bound_name) >= 0 else None

        if bound_struct is not None and bound_struct.type.get_field_index("s") >= 0:
            s_struct = _replace_or_append_struct_field(bound_struct.field("s"), "b", s_b_array)
        else:
            s_struct = pa.StructArray.from_arrays(
                [s_b_array],
                fields=[pa.field("b", s_b_array.type, nullable=True)],
                mask=stats_null_mask,
            )

        if bound_struct is None:
            bound_fields = [
                pa.field("b", b_array.type, nullable=True),
                pa.field("s", s_struct.type, nullable=True),
            ]
            bound_children: list[pa.Array] = [b_array, s_struct]
            if bin_only_inner is not None:
                bin_only_struct = pa.StructArray.from_arrays(
                    [bin_only_inner],
                    fields=[pa.field("inner", bin_only_inner.type, nullable=True)],
                    mask=stats_null_mask,
                )
                bound_fields.append(pa.field("bin_only", bin_only_struct.type, nullable=True))
                bound_children.append(bin_only_struct)
            bound_struct = pa.StructArray.from_arrays(
                bound_children,
                fields=bound_fields,
                mask=stats_null_mask,
            )
        else:
            bound_struct = _replace_or_append_struct_field(bound_struct, "b", b_array)
            bound_struct = _replace_or_append_struct_field(bound_struct, "s", s_struct)
            if bin_only_inner is not None:
                bin_only_struct = pa.StructArray.from_arrays(
                    [bin_only_inner],
                    fields=[pa.field("inner", bin_only_inner.type, nullable=True)],
                    mask=pc.is_null(bound_struct),
                )
                bound_struct = _replace_or_append_struct_field(bound_struct, "bin_only", bin_only_struct)

        stats_parsed = _replace_or_append_struct_field(stats_parsed, bound_name, bound_struct)

    new_add = _replace_or_append_struct_field(add, "stats_parsed", stats_parsed)
    new_table = table.set_column(add_index, pa.field("add", new_add.type, nullable=True), new_add)
    _write_checkpoint_replacement(checkpoint, new_table)

    # Confirm the rewritten Parquet checkpoint actually stores the target Arrow binary type.
    reloaded_schema = pq.read_schema(checkpoint)
    reloaded_add = reloaded_schema.field("add").type
    assert reloaded_add.get_field_index("stats") < 0
    expected_type = _expected_arrow_binary_type(binary_kind)
    for bound_name in ("minValues", "maxValues"):
        bound_type = reloaded_add.field("stats_parsed").type.field(bound_name).type
        assert bound_type.field("b").type == expected_type
        assert bound_type.field("s").type.field("b").type == expected_type
        if include_bin_only:
            assert bound_type.field("bin_only").type.field("inner").type == expected_type


def _write_external_binary_delta_table(
    table_path: Path,
    file_entries: list[tuple[str, pa.Table, dict[str, Any]]],
    schema_fields: list[dict[str, Any]],
) -> None:
    table_path.mkdir(parents=True)
    actions: list[dict[str, Any]] = [
        {"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}},
        {
            "metaData": {
                "id": table_path.name,
                "format": {"provider": "parquet", "options": {}},
                "schemaString": json.dumps({"type": "struct", "fields": schema_fields}, separators=(",", ":")),
                "partitionColumns": [],
                "configuration": {},
                "createdTime": 0,
            }
        },
    ]
    for filename, arrow_table, stats in file_entries:
        data_file = table_path / filename
        pq.write_table(arrow_table, data_file)
        actions.append(
            {
                "add": {
                    "path": filename,
                    "partitionValues": {},
                    "size": data_file.stat().st_size,
                    "modificationTime": 0,
                    "dataChange": True,
                    "stats": json.dumps(stats, separators=(",", ":")),
                }
            }
        )
    log_dir = table_path / "_delta_log"
    log_dir.mkdir()
    (log_dir / "00000000000000000000.json").write_text(
        "".join(f"{json.dumps(action, separators=(',', ':'))}\n" for action in actions),
        encoding="utf-8",
    )


@pytest.mark.parametrize("metadata_as_data", ["false", "true"])
@pytest.mark.parametrize(
    "binary_kind",
    ["binary", "large_binary", "binary_view", "fixed_size_binary", "dict_binary"],
)
def test_checkpoint_stats_parsed_binary_types_do_not_falsely_prune(
    spark,
    tmp_path: Path,
    metadata_as_data: str,
    binary_kind: str,
) -> None:
    """A `writeStatsAsJson=false` checkpoint whose `stats_parsed.minValues`/`maxValues`
    contain `Binary`, `LargeBinary`, `BinaryView`, `FixedSizeBinary`, or `Dictionary(_, Binary)`
    leaves (top-level and nested inside structs) must never falsely prune rows while preserving
    `nullCount`, `numRecords`, and skipping-eligible column bounds."""
    seed_path = tmp_path / f"seed_{binary_kind}_{metadata_as_data}"
    read_path = tmp_path / f"read_{binary_kind}_{metadata_as_data}"
    seed_tbl = f"default.bin_ckpt_{binary_kind}_{uuid.uuid4().hex[:8]}"
    loc = escape_sql_string_literal(str(seed_path))

    try:
        spark.sql(
            f"""
            CREATE TABLE {seed_tbl} (
                id INT,
                name STRING,
                b BINARY,
                s STRUCT<b: BINARY, x: INT>,
                bin_only STRUCT<inner: BINARY>
            )
            USING delta
            LOCATION '{loc}'
            TBLPROPERTIES (
                'delta.checkpointInterval' = '3',
                'delta.checkpoint.writeStatsAsStruct' = 'true',
                'delta.checkpoint.writeStatsAsJson' = 'false'
            )
            """
        )
        spark.sql(
            f"INSERT INTO {seed_tbl} VALUES "
            "(1, 'alpha', X'0080FF', NAMED_STRUCT('b', X'0080FF', 'x', 10), NAMED_STRUCT('inner', X'0080FF'))"
        )
        spark.sql(
            f"INSERT INTO {seed_tbl} VALUES "
            "(2, 'beta', X'010203', NAMED_STRUCT('b', X'010203', 'x', 20), NAMED_STRUCT('inner', X'010203'))"
        )
        spark.sql(
            f"INSERT INTO {seed_tbl} VALUES "
            "(3, 'gamma', CAST(NULL AS BINARY), "
            "NAMED_STRUCT('b', CAST(NULL AS BINARY), 'x', 30), "
            "NAMED_STRUCT('inner', CAST(NULL AS BINARY)))"
        )
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {seed_tbl}")

    checkpoint = _checkpoint_parquet(seed_path, 3, "classic")
    _inject_binary_bounds_into_checkpoint(seed_path, checkpoint, binary_kind, include_bin_only=True)
    _prune_json_commits_through(seed_path, 3)
    shutil.copytree(seed_path, read_path)

    df = spark.read.format("delta").option("metadataAsDataRead", metadata_as_data).load(str(read_path))

    assert df.where("b = X'0080FF'").select("id", "name", "b").collect() == [
        Row(id=1, name="alpha", b=bytearray(_BIN_A))
    ]
    assert df.where("b = X'010203'").select("id", "name", "b").collect() == [
        Row(id=2, name="beta", b=bytearray(_BIN_B))
    ]
    assert df.where("b IS NULL").select("id", "name", "b").collect() == [Row(id=3, name="gamma", b=None)]
    assert df.where("b IS NOT NULL").select("id").orderBy("id").collect() == [Row(id=1), Row(id=2)]

    assert df.where("s.b = X'0080FF'").select("id").collect() == [Row(id=1)]
    assert df.where("s.b = X'010203'").select("id").collect() == [Row(id=2)]
    assert df.where("s.b IS NULL").select("id").collect() == [Row(id=3)]
    assert df.where("s.b IS NOT NULL").select("id").orderBy("id").collect() == [Row(id=1), Row(id=2)]

    assert df.where("bin_only.inner = X'010203'").select("id").collect() == [Row(id=2)]
    assert df.where("bin_only.inner IS NULL").select("id").collect() == [Row(id=3)]

    assert df.where("s.x = 20").select("id").collect() == [Row(id=2)]
    assert df.where("id = 2").select("id").collect() == [Row(id=2)]
    assert df.where("name = 'alpha'").select("id").collect() == [Row(id=1)]
    assert df.where("id = 1 AND b = X'0080FF'").select("id").collect() == [Row(id=1)]
    assert df.where("b = X'0080FF' OR id = 2").select("id").orderBy("id").collect() == [Row(id=1), Row(id=2)]
    assert df.where("b IN (X'0080FF', X'010203')").select("id").orderBy("id").collect() == [
        Row(id=1),
        Row(id=2),
    ]

    assert df.selectExpr(
        "COUNT(*) AS n",
        "COUNT(b) AS nb",
        "MIN(b) AS min_b",
        "MAX(b) AS max_b",
        "MIN(id) AS min_id",
        "MAX(id) AS max_id",
    ).collect() == [Row(n=3, nb=2, min_b=bytearray(_BIN_A), max_b=bytearray(_BIN_B), min_id=1, max_id=3)]


@pytest.mark.parametrize("metadata_as_data", ["false", "true"])
def test_checkpoint_stats_parsed_all_binary_columns_omits_empty_bounds(
    spark,
    tmp_path: Path,
    metadata_as_data: str,
) -> None:
    """When every column in a table is binary, stripping binary leaves empties `minValues` and
    `maxValues` completely; both structs must be omitted cleanly without losing `nullCount`."""
    seed_path = tmp_path / f"seed_all_binary_{metadata_as_data}"
    read_path = tmp_path / f"read_all_binary_{metadata_as_data}"
    seed_tbl = f"default.all_bin_ckpt_{uuid.uuid4().hex[:8]}"
    loc = escape_sql_string_literal(str(seed_path))

    try:
        spark.sql(
            f"""
            CREATE TABLE {seed_tbl} (
                b BINARY,
                s STRUCT<b: BINARY>
            )
            USING delta
            LOCATION '{loc}'
            TBLPROPERTIES (
                'delta.checkpointInterval' = '2',
                'delta.checkpoint.writeStatsAsStruct' = 'true',
                'delta.checkpoint.writeStatsAsJson' = 'false'
            )
            """
        )
        spark.sql(f"INSERT INTO {seed_tbl} VALUES (X'0080FF', NAMED_STRUCT('b', X'0080FF'))")
        spark.sql(f"INSERT INTO {seed_tbl} VALUES (CAST(NULL AS BINARY), NAMED_STRUCT('b', CAST(NULL AS BINARY)))")
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {seed_tbl}")

    checkpoint = _checkpoint_parquet(seed_path, 2, "classic")
    _inject_binary_bounds_into_checkpoint(seed_path, checkpoint, "fixed_size_binary", include_bin_only=False)
    _prune_json_commits_through(seed_path, 2)
    shutil.copytree(seed_path, read_path)

    df = spark.read.format("delta").option("metadataAsDataRead", metadata_as_data).load(str(read_path))

    assert df.where("b = X'0080FF'").select("b").collect() == [Row(b=bytearray(_BIN_A))]
    assert df.where("b IS NULL").select("b").collect() == [Row(b=None)]
    assert df.where("b IS NOT NULL").select("b").collect() == [Row(b=bytearray(_BIN_A))]
    assert df.where("s.b = X'0080FF'").select("b").collect() == [Row(b=bytearray(_BIN_A))]
    assert df.where("s.b IS NULL").select("b").collect() == [Row(b=None)]
    assert df.selectExpr("COUNT(*) AS n", "COUNT(b) AS nb").collect() == [Row(n=2, nb=1)]


@pytest.mark.parametrize("metadata_as_data", ["false", "true"])
@pytest.mark.parametrize(
    ("bound_id", "encoded_bound"),
    [
        ("hex", "0080ff"),
        ("latin1", "\u0000\u0080\u00ff"),
        ("utf8", "non-matching-utf8-bound"),
    ],
    ids=["hex", "latin1", "utf8"],
)
def test_external_commit_json_with_binary_min_max_stats(
    spark,
    tmp_path: Path,
    metadata_as_data: str,
    bound_id: str,
    encoded_bound: str,
) -> None:
    """External Delta commit JSONs containing non-compliant `minValues`/`maxValues` for binary
    columns (hex-encoded, Latin-1/Unicode escaped, or arbitrary UTF-8 strings) must never
    falsely prune binary predicates while preserving `nullCount` and eligible bounds."""
    table_path = tmp_path / f"external_binary_{metadata_as_data}_{bound_id}"
    schema_fields = [
        {"name": "id", "type": "integer", "nullable": True, "metadata": {}},
        {"name": "b", "type": "binary", "nullable": True, "metadata": {}},
        {
            "name": "s",
            "type": {
                "type": "struct",
                "fields": [
                    {"name": "b", "type": "binary", "nullable": True, "metadata": {}},
                    {"name": "x", "type": "integer", "nullable": True, "metadata": {}},
                ],
            },
            "nullable": True,
            "metadata": {},
        },
    ]
    struct_type = pa.struct([pa.field("b", pa.binary()), pa.field("x", pa.int32())])
    file_0 = pa.table(
        {
            "id": pa.array([1], type=pa.int32()),
            "b": pa.array([_BIN_A], type=pa.binary()),
            "s": pa.array([{"b": _BIN_A, "x": 10}], type=struct_type),
        }
    )
    file_1 = pa.table(
        {
            "id": pa.array([2], type=pa.int32()),
            "b": pa.array([None], type=pa.binary()),
            "s": pa.array([{"b": None, "x": 20}], type=struct_type),
        }
    )
    _write_external_binary_delta_table(
        table_path,
        [
            (
                "part-0.parquet",
                file_0,
                {
                    "numRecords": 1,
                    "minValues": {"id": 1, "b": encoded_bound, "s": {"b": encoded_bound, "x": 10}},
                    "maxValues": {"id": 1, "b": encoded_bound, "s": {"b": encoded_bound, "x": 10}},
                    "nullCount": {"id": 0, "b": 0, "s": {"b": 0, "x": 0}},
                },
            ),
            (
                "part-1.parquet",
                file_1,
                {
                    "numRecords": 1,
                    "minValues": {"id": 2, "s": {"x": 20}},
                    "maxValues": {"id": 2, "s": {"x": 20}},
                    "nullCount": {"id": 0, "b": 1, "s": {"b": 1, "x": 0}},
                },
            ),
        ],
        schema_fields,
    )

    df = spark.read.format("delta").option("metadataAsDataRead", metadata_as_data).load(str(table_path))

    assert df.where("b = X'0080FF'").select("id", "b").collect() == [Row(id=1, b=bytearray(_BIN_A))]
    assert df.where("b IS NULL").select("id", "b").collect() == [Row(id=2, b=None)]
    assert df.where("b IS NOT NULL").select("id", "b").collect() == [Row(id=1, b=bytearray(_BIN_A))]
    assert df.where("s.b = X'0080FF'").select("id").collect() == [Row(id=1)]
    assert df.where("s.b IS NULL").select("id").collect() == [Row(id=2)]
    assert df.where("s = NAMED_STRUCT('b', X'0080FF', 'x', 10)").select("id").collect() == [Row(id=1)]
    assert df.where("id = 1").select("id").collect() == [Row(id=1)]
    assert df.selectExpr(
        "COUNT(*) AS n",
        "COUNT(b) AS nb",
        "MIN(b) AS min_b",
        "MAX(b) AS max_b",
    ).collect() == [Row(n=2, nb=1, min_b=bytearray(_BIN_A), max_b=bytearray(_BIN_A))]


@pytest.mark.parametrize("checkpoint_policy", ["classic", "v2"])
@pytest.mark.parametrize("metadata_as_data", ["false", "true"])
def test_native_sail_write_checkpoint_binary_stats(
    spark,
    tmp_path: Path,
    checkpoint_policy: str,
    metadata_as_data: str,
) -> None:
    """Native Sail writes and `writeStatsAsJson=false, writeStatsAsStruct=true` checkpoints
    omit binary columns from `minValues`/`maxValues` while retaining `nullCount` and eligible
    column bounds, and answer binary equality and NULL predicates accurately."""
    seed_path = tmp_path / f"native_seed_{checkpoint_policy}_{metadata_as_data}"
    read_path = tmp_path / f"native_read_{checkpoint_policy}_{metadata_as_data}"
    seed_tbl = f"default.native_bin_{checkpoint_policy}_{uuid.uuid4().hex[:8]}"
    loc = escape_sql_string_literal(str(seed_path))

    try:
        spark.sql(
            f"""
            CREATE TABLE {seed_tbl} (
                id INT,
                b BINARY,
                s STRUCT<b: BINARY, x: INT>
            )
            USING delta
            LOCATION '{loc}'
            TBLPROPERTIES (
                'delta.checkpointInterval' = '2',
                'delta.checkpointPolicy' = '{checkpoint_policy}',
                'delta.checkpoint.writeStatsAsJson' = 'false',
                'delta.checkpoint.writeStatsAsStruct' = 'true'
            )
            """
        )
        spark.sql(
            f"INSERT INTO {seed_tbl} VALUES "
            "(1, X'0080FF', NAMED_STRUCT('b', X'0080FF', 'x', 10)), "
            "(2, X'010203', NAMED_STRUCT('b', X'010203', 'x', 20))"
        )
        spark.sql(
            f"INSERT INTO {seed_tbl} VALUES (3, CAST(NULL AS BINARY), NAMED_STRUCT('b', CAST(NULL AS BINARY), 'x', 30))"
        )
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {seed_tbl}")

    checkpoint = _checkpoint_parquet(seed_path, 2, checkpoint_policy)
    ckpt_schema = pq.read_schema(checkpoint)
    add_type = ckpt_schema.field("add").type
    assert add_type.get_field_index("stats") < 0
    stats_parsed_type = add_type.field("stats_parsed").type
    for bound_name in ("minValues", "maxValues"):
        bound_type = stats_parsed_type.field(bound_name).type
        assert bound_type.get_field_index("b") < 0
        assert bound_type.get_field_index("id") >= 0
        assert bound_type.field("s").type.get_field_index("b") < 0
        assert bound_type.field("s").type.get_field_index("x") >= 0
    null_count_type = stats_parsed_type.field("nullCount").type
    assert null_count_type.get_field_index("b") >= 0
    assert null_count_type.field("s").type.get_field_index("b") >= 0

    _prune_json_commits_through(seed_path, 2)
    shutil.copytree(seed_path, read_path)

    df = spark.read.format("delta").option("metadataAsDataRead", metadata_as_data).load(str(read_path))

    assert df.where("b = X'0080FF'").select("id", "b").collect() == [Row(id=1, b=bytearray(_BIN_A))]
    assert df.where("b = X'010203'").select("id", "b").collect() == [Row(id=2, b=bytearray(_BIN_B))]
    assert df.where("b IS NULL").select("id", "b").collect() == [Row(id=3, b=None)]
    assert df.where("b IS NOT NULL").select("id").orderBy("id").collect() == [Row(id=1), Row(id=2)]
    assert df.where("s.b = X'0080FF'").select("id").collect() == [Row(id=1)]
    assert df.where("s.b IS NULL").select("id").collect() == [Row(id=3)]
    assert df.where("id = 2").select("id").collect() == [Row(id=2)]


@pytest.mark.parametrize("metadata_as_data", ["false", "true"])
def test_binary_null_count_pruning_skips_irrelevant_files(
    spark,
    tmp_path: Path,
    metadata_as_data: str,
) -> None:
    """Omitting binary `minValues`/`maxValues` must still preserve `nullCount` file skipping
    for `IS NULL` and `IS NOT NULL` predicates."""
    base_path = tmp_path / f"null_prune_base_{metadata_as_data}"
    schema_fields = [
        {"name": "id", "type": "integer", "nullable": True, "metadata": {}},
        {"name": "b", "type": "binary", "nullable": True, "metadata": {}},
    ]
    _write_external_binary_delta_table(
        base_path,
        [
            (
                "part-non-null.parquet",
                pa.table({"id": pa.array([1], type=pa.int32()), "b": pa.array([_BIN_A], type=pa.binary())}),
                {
                    "numRecords": 1,
                    "minValues": {"id": 1, "b": "0080ff"},
                    "maxValues": {"id": 1, "b": "0080ff"},
                    "nullCount": {"id": 0, "b": 0},
                },
            ),
            (
                "part-all-null.parquet",
                pa.table({"id": pa.array([2], type=pa.int32()), "b": pa.array([None], type=pa.binary())}),
                {
                    "numRecords": 1,
                    "minValues": {"id": 2},
                    "maxValues": {"id": 2},
                    "nullCount": {"id": 0, "b": 1},
                },
            ),
        ],
        schema_fields,
    )

    is_null_path = tmp_path / f"null_prune_is_null_{metadata_as_data}"
    shutil.copytree(base_path, is_null_path)
    (is_null_path / "part-non-null.parquet").unlink()
    df_is_null = spark.read.format("delta").option("metadataAsDataRead", metadata_as_data).load(str(is_null_path))
    assert df_is_null.where("b IS NULL").select("id", "b").collect() == [Row(id=2, b=None)]

    is_not_null_path = tmp_path / f"null_prune_is_not_null_{metadata_as_data}"
    shutil.copytree(base_path, is_not_null_path)
    (is_not_null_path / "part-all-null.parquet").unlink()
    df_is_not_null = (
        spark.read.format("delta").option("metadataAsDataRead", metadata_as_data).load(str(is_not_null_path))
    )
    assert df_is_not_null.where("b IS NOT NULL").select("id", "b").collect() == [Row(id=1, b=bytearray(_BIN_A))]
