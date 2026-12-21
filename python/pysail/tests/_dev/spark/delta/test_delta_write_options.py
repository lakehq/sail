# SPDX-License-Identifier: Apache-2.0

"""
Test Delta Lake write options (write_batch_size, target_file_size) in Sail.
"""

import json
from urllib.parse import unquote

import pyarrow.parquet as pq
import pyspark.sql.functions as F  # noqa: N812
import pytest
from pyspark.sql.types import Row

from pysail.testing.spark.utils.sql import escape_sql_identifier, escape_sql_string_literal
from pysail.tests._dev.spark.delta.utils import _active_files, _effective, _settings, _table_name, _tree


def test_delta_write_option_write_batch_size(spark, tmp_path):
    """Test Delta Lake write with write_batch_size option"""
    delta_path = tmp_path / "delta_write_batch_size"

    # Create test data with enough rows to test batching
    test_data = [
        Row(id=i, name=f"user_{i}", score=float(i * 0.1))
        for i in range(1, 101)  # 100 rows
    ]
    df = spark.createDataFrame(test_data)

    # Test with different write_batch_size values
    for batch_size in [10, 25, 50]:
        batch_path = delta_path / f"batch_{batch_size}"

        # Write with specific batch size
        df.write.format("delta").mode("overwrite").option("write_batch_size", str(batch_size)).save(str(batch_path))

        # Read back and verify data integrity
        result_df = spark.read.format("delta").load(f"{batch_path}").sort("id")
        result_data = result_df.collect()

        # Verify all data is present and correct
        assert len(result_data) == 100
        assert result_data[0].id == 1
        assert result_data[-1].id == 100
        assert result_data[0].name == "user_1"
        assert result_data[-1].name == "user_100"


def test_delta_write_option_target_file_size(spark, tmp_path):
    """Test Delta Lake write with target_file_size option"""
    delta_path = tmp_path / "delta_target_file_size"

    test_data = [
        Row(
            id=i,
            name=f"user_with_very_long_name_{i}" * 15,
            description=f"detailed_description_content_{i}" * 10,
            metadata=f"additional_metadata_field_{i}" * 8,
        )
        for i in range(1, 1001)
    ]
    df = spark.createDataFrame(test_data)

    for file_size in [50000, 100000, 150000]:
        size_path = delta_path / f"size_{file_size}"

        df.write.format("delta").mode("overwrite").option("target_file_size", str(file_size)).option(
            "write_batch_size", "100"
        ).save(str(size_path))

        result_df = spark.read.format("delta").load(f"{size_path}").sort("id")
        result_data = result_df.collect()

        assert len(result_data) == 1000
        assert result_data[0].id == 1
        assert result_data[-1].id == 1000
        assert "user_with_very_long_name_1" in result_data[0].name
        assert "user_with_very_long_name_1000" in result_data[-1].name


def test_delta_write_options_combined(spark, tmp_path):
    """Test Delta Lake write with both write_batch_size and target_file_size options"""
    delta_path = tmp_path / "delta_combined_options"

    # Create test data
    test_data = [
        Row(id=i, name=f"user_{i}", data=f"data_content_{i}" * 5, score=float(i * 0.01))
        for i in range(1, 151)  # 150 rows
    ]
    df = spark.createDataFrame(test_data)

    # Write with both options
    df.write.format("delta").mode("overwrite").option("write_batch_size", "20").option("target_file_size", "2048").save(
        str(delta_path)
    )

    # Read back and verify data integrity
    result_df = spark.read.format("delta").load(f"{delta_path}").sort("id")
    result_data = result_df.collect()

    # Verify all data is present and correct
    assert len(result_data) == 150
    assert result_data[0].id == 1
    assert result_data[-1].id == 150
    assert result_data[0].name == "user_1"
    assert result_data[-1].name == "user_150"

    # Verify data types are preserved
    assert isinstance(result_data[0].score, float)
    assert result_data[0].score == 0.01
    assert result_data[-1].score == 1.5


def test_delta_write_options_with_partitioning(spark, tmp_path):
    """Test Delta Lake write options combined with partitioning"""
    delta_path = tmp_path / "delta_options_partitioned"

    # Create partitioned test data
    test_data = [
        Row(id=i, category=f"cat_{i % 3}", name=f"user_{i}", value=i * 10)
        for i in range(1, 61)  # 60 rows across 3 partitions
    ]
    df = spark.createDataFrame(test_data)

    # Write with options and partitioning
    df.write.format("delta").mode("overwrite").option("write_batch_size", "15").option(
        "target_file_size", "1024"
    ).partitionBy("category").save(str(delta_path))

    # Read back and verify data integrity
    result_df = spark.read.format("delta").load(f"{delta_path}").sort("id")
    result_data = result_df.collect()

    # Verify all data is present and correct
    assert len(result_data) == 60
    assert result_data[0].id == 1
    assert result_data[-1].id == 60

    # Verify partitioning worked
    categories = {row.category for row in result_data}
    assert categories == {"cat_0", "cat_1", "cat_2"}

    # Test partition filtering
    filtered_df = spark.read.format("delta").load(f"{delta_path}").filter("category = 'cat_0'")
    filtered_data = filtered_df.collect()
    assert len(filtered_data) == 20  # 60 rows / 3 categories = 20 rows per category


def test_delta_rotated_files_match_log_sizes_and_statistics(spark, tmp_path):
    path = tmp_path / "rotated"
    rows = 4096
    (
        spark.range(rows)
        .coalesce(1)
        .write.format("delta")
        .option("target_file_size", "2048")
        .option("write_batch_size", "128")
        .save(str(path))
    )
    adds = [
        action["add"]
        for log in (path / "_delta_log").glob("*.json")
        for line in log.read_text().splitlines()
        if "add" in (action := json.loads(line))
    ]
    assert len(adds) > 1
    assert {path / unquote(add["path"]) for add in adds} == set(path.rglob("*.parquet"))
    total = 0
    for add in adds:
        file = path / unquote(add["path"])
        metadata = pq.read_metadata(file)
        assert add["size"] == file.stat().st_size
        assert metadata.num_rows > 0
        assert metadata.num_rows == json.loads(add["stats"])["numRecords"]
        total += metadata.num_rows
    assert total == rows
    assert [row.id for row in spark.read.format("delta").load(str(path)).orderBy("id").collect()] == list(range(rows))


@pytest.mark.parametrize("global_sort", [False, True], ids=["local-sort", "global-sort"])
@pytest.mark.parametrize("partitioned", [False, True], ids=["unpartitioned", "partitioned"])
def test_delta_write_preserves_input_sort(spark, tmp_path, global_sort, partitioned):
    size = 20000
    df = spark.range(size, numPartitions=4).select(
        ((F.col("id") * 7919) % size).alias("k"),
        (F.col("id") % 3).alias("p"),
    )
    # Include the table partition keys in the requested ordering when writing a partitioned table.
    ordering = [F.col("p").asc_nulls_last(), F.col("k").desc()] if partitioned else [F.col("k").desc()]
    ordered = df.orderBy(*ordering) if global_sort else df.repartition(4, "p").sortWithinPartitions(*ordering)
    writer = ordered.write.format("delta")
    if partitioned:
        writer = writer.partitionBy("p")
    path = tmp_path / "sorted_delta"
    writer.save(str(path))

    files = list(path.rglob("*.parquet"))
    assert files
    count = 0
    for file in files:
        values = pq.ParquetFile(file).read(columns=["k"]).column(0).to_pylist()
        assert values == sorted(values, reverse=True)
        count += len(values)
    assert count == size
    assert spark.read.format("delta").load(str(path)).count() == size


def _write_transaction(session, path, app, version, value, mode="append"):
    data = session.createDataFrame([(value,)], "id LONG").repartition(2)
    data.write.format("delta").mode(mode).options(txnAppId=app, txnVersion=version).save(str(path))


@pytest.mark.parametrize("mode", ["append", "overwrite"])
def test_idempotent_write(spark, tmp_path, mode):
    path = tmp_path / "transactions"
    # Use different values on retries so a duplicate overwrite is also observable.
    for value, (app, version) in enumerate([("a", 1), ("a", 1), ("a", 0), ("b", 0), ("a", 2)]):
        _write_transaction(spark, path, app, version, value, mode)
    expected = [0, 3, 4] if mode == "append" else [4]
    assert [row.id for row in spark.read.format("delta").load(str(path)).orderBy("id").collect()] == expected
    commits = sorted((path / "_delta_log").glob("*.json"))
    assert len(commits) == 3
    for commit, (app, version) in zip(commits, [("a", 1), ("b", 0), ("a", 2)], strict=True):
        actions = [json.loads(line) for line in commit.read_text().splitlines()]
        assert any("add" in action for action in actions)
        (txn,) = [action["txn"] for action in actions if "txn" in action]
        assert (txn["appId"], txn["version"]) == (app, version)
        assert txn["lastUpdated"] > 0


@pytest.mark.parametrize(
    ("options", "error"),
    [
        ({"txnAppId": "a"}, "txnVersion"),
        ({"txnVersion": "0"}, "txnAppId"),
        *[({"txnAppId": "a", "txnVersion": v}, "non-negative integer") for v in ["", "-1", "1.5", str(2**63)]],
    ],
)
def test_invalid_transaction_options(spark, tmp_path, options, error):
    path = tmp_path / "invalid"
    with pytest.raises(Exception, match=error):
        spark.range(1).write.format("delta").mode("append").options(**options).save(str(path))
    assert not path.exists()


@pytest.mark.integration
def test_idempotent_write_delta_spark_interop(delta_jvm_spark, spark, tmp_path):
    path = tmp_path / "shared"
    delta_jvm_spark = delta_jvm_spark.newSession()
    delta_jvm_spark.conf.set("spark.databricks.delta.snapshotPartitions", "1")
    _write_transaction(delta_jvm_spark, path, "app", 0, 10)
    _write_transaction(spark, path, "app", 0, 11)
    _write_transaction(spark, path, "app", 1, 12)
    _write_transaction(delta_jvm_spark, path, "app", 1, 13)
    for session in [spark, delta_jvm_spark]:
        assert sorted(row.id for row in session.read.format("delta").load(str(path)).collect()) == [10, 12]
    assert len(list((path / "_delta_log").glob("*.json"))) == 2


def test_empty_idempotent_write_advances_version(spark, tmp_path):
    path = str(tmp_path / "empty")
    for size in [0, 3]:
        spark.range(size).write.format("delta").mode("append").options(txnAppId="app", txnVersion=1).save(path)
    assert spark.read.format("delta").load(path).count() == 0


def test_expired_transaction_can_be_reused(spark, tmp_path):
    path = tmp_path / "expired"
    spark.range(1).write.format("delta").options(
        **{"delta.setTransactionRetentionDuration": "interval 0 seconds", "txnAppId": "app", "txnVersion": "1"}
    ).save(str(path))
    _write_transaction(spark, path, "app", 1, 1)
    assert spark.read.format("delta").load(str(path)).count() == 2


def test_idempotent_write_after_checkpoint(spark, tmp_path):
    path = tmp_path / "checkpoint"
    spark.range(1).write.format("delta").options(
        **{"delta.checkpointInterval": "1", "txnAppId": "first", "txnVersion": "7"}
    ).save(str(path))
    _write_transaction(spark, path, "second", 0, 1)
    assert list((path / "_delta_log").glob("*.checkpoint.parquet"))
    _write_transaction(spark, path, "first", 6, 2)
    assert spark.read.format("delta").load(str(path)).count() == 2
    assert len(list((path / "_delta_log").glob("*.json"))) == 2


def test_idempotent_save_as_table_overwrite_preserves_catalog_properties(spark, tmp_path):
    path = tmp_path / "table"
    table = "idempotent_overwrite"

    def overwrite(version, value, size=1):
        spark.range(value, value + size).write.format("delta").mode("overwrite").options(
            path=str(path), txnAppId="job", txnVersion=version, label=str(value)
        ).saveAsTable(table)

    def catalog_label():
        return spark.sql("SHOW TBLPROPERTIES idempotent_overwrite ('option.label')").first().value

    def commits():
        return sorted((path / "_delta_log").glob("*.json"))

    try:
        overwrite(1, 10)
        original = commits()
        assert len(original) == 1
        for version in [1, 0]:
            overwrite(version, 11)
            assert commits() == original
            assert [row.id for row in spark.table(table).collect()] == [10]
            assert catalog_label() == "10"

        # An empty input is still a real overwrite when the version advances, while V1
        # saveAsTable("overwrite") preserves existing catalog properties in place.
        overwrite(2, 12, size=0)
        assert len(commits()) == 2
        assert spark.table(table).count() == 0
        assert catalog_label() == "10"
    finally:
        spark.sql("DROP TABLE IF EXISTS idempotent_overwrite")


def test_save_as_table_registers_existing_path_on_idempotent_retry(spark, tmp_path):
    path = tmp_path / "existing"
    writer = spark.range(1).write.format("delta").mode("overwrite").options(txnAppId="job", txnVersion=1)
    writer.save(str(path))
    try:
        writer.option("path", str(path)).saveAsTable("register_existing_delta")
        assert [row.id for row in spark.table("register_existing_delta").collect()] == [0]
        assert len(list((path / "_delta_log").glob("*.json"))) == 1
    finally:
        spark.sql("DROP TABLE IF EXISTS register_existing_delta")


def test_delta_boolean_options_case_aliases_and_empty_value(spark, tmp_path):
    path = tmp_path / "wire_order_merge"
    spark.createDataFrame([(1, "a")], "id INT, name STRING").write.format("delta").save(str(path))

    extra_df = spark.createDataFrame([(2, "b", 99)], "id INT, name STRING, extra INT")

    # Sequential same-key `.option(...)` overwrite and case-insensitive `"mergeschema"` alias
    # reject schema evolution when resolved to `"false"` and evolve schema when resolved to `"true"`.
    for writer in (
        extra_df.write.format("delta").mode("append").option("mergeSchema", "true").option("mergeSchema", "false"),
        extra_df.write.format("delta").mode("append").option("mergeschema", "false"),
    ):
        with pytest.raises(Exception, match=r"(?i)(schema|column|mismatch|extra)"):
            writer.save(str(path))

    (
        extra_df.write.format("delta")
        .mode("append")
        .option("mergeschema", "false")
        .option("mergeschema", "true")
        .save(str(path))
    )
    rows = spark.read.format("delta").load(str(path)).orderBy("id").collect()
    assert [(r.id, r.name, r.extra) for r in rows] == [(1, "a", None), (2, "b", 99)]

    # Sequential same-key `overwriteSchema` overwrite and case-insensitive `"overwriteschema"` alias:
    # `"true"` -> `"false"` rejects incompatible overwrite, `"false"` -> `"true"` succeeds.
    replacement_df = spark.createDataFrame([("only_text",)], "only_col STRING")
    for writer in (
        replacement_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .option("overwriteSchema", "false"),
        replacement_df.write.format("delta").mode("overwrite").option("overwriteschema", "false"),
    ):
        with pytest.raises(Exception, match=r"(?i)(schema|column|mismatch|incompatible)"):
            writer.save(str(path))
    (
        replacement_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteschema", "false")
        .option("overwriteschema", "true")
        .save(str(path))
    )
    assert [r.only_col for r in spark.read.format("delta").load(str(path)).collect()] == ["only_text"]

    # Read-side time-travel option aliases (`versionAsOf`, `versionasof`, `version_as_of`) and same-key overwrite.
    v2_rows = spark.read.format("delta").option("versionAsOf", "0").option("versionAsOf", "2").load(str(path)).collect()
    assert [r.only_col for r in v2_rows] == ["only_text"]
    v0_rows = spark.read.format("delta").option("versionasof", "0").load(str(path)).collect()
    assert [(r.id, r.name) for r in v0_rows] == [(1, "a")]
    v1_rows = spark.read.format("delta").option("version_as_of", "1").load(str(path)).orderBy("id").collect()
    assert [(r.id, r.name, r.extra) for r in v1_rows] == [(1, "a", None), (2, "b", 99)]

    # Non-standard boolean strings `"1"` and `"0"` must be rejected cleanly.
    for bad_bool in ("1", "0"):
        with pytest.raises(Exception, match=r"(?i)boolean|invalid option"):
            extra_df.write.format("delta").mode("append").option("mergeSchema", bad_bool).save(str(path))

    # Empty string `""` option values (`empty_tag=""` and `userMetadata=""`) survive wire serialization,
    # creation-time `.option("mergeSchema", "true")` does not make future `saveAsTable` appends auto-merge,
    # and explicit writer `.option("mergeschema", "true")` evolves the table schema.
    tbl = "delta_empty_option_wire_tbl"
    empty_opt_path = tmp_path / "empty_opt_tbl"
    try:
        (
            spark.createDataFrame([(1,)], "id INT")
            .write.format("delta")
            .mode("overwrite")
            .option("path", str(empty_opt_path))
            .option("empty_tag", "")
            .option("userMetadata", "")
            .option("mergeSchema", "true")
            .saveAsTable(tbl)
        )
        prop_val = spark.sql(f"SHOW TBLPROPERTIES {tbl} ('option.empty_tag')").first().value
        assert prop_val == ""
        commit0 = [
            json.loads(line)
            for line in (empty_opt_path / "_delta_log" / "00000000000000000000.json").read_text().splitlines()
        ]
        assert next(a["commitInfo"]["userMetadata"] for a in commit0 if "commitInfo" in a) == ""
        for blocked_writer in (
            spark.createDataFrame([(2, "blocked")], "id INT, extra STRING")
            .write.format("delta")
            .mode("append")
            .option("mergeschema", "false"),
            spark.createDataFrame([(2, "blocked")], "id INT, extra STRING").write.format("delta").mode("append"),
        ):
            with pytest.raises(Exception, match=r"(?i)(schema|column|mismatch|extra)"):
                blocked_writer.saveAsTable(tbl)
        (
            spark.createDataFrame([(3, "evolved")], "id INT, extra STRING")
            .write.format("delta")
            .mode("append")
            .option("mergeschema", "false")
            .option("mergeschema", "true")
            .saveAsTable(tbl)
        )
        named_v0 = spark.read.option("versionasof", "0").table(tbl).collect()
        assert [r.id for r in named_v0] == [1]
        named_v1 = spark.read.option("versionAsOf", "1").table(tbl).orderBy("id").collect()
        assert [(r.id, r.extra) for r in named_v1] == [(1, None), (3, "evolved")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {tbl}")


def test_delta_save_as_table_overwrite_preserves_table_definition_and_partition_mode(spark, tmp_path):
    ext_path = tmp_path / "save_as_table_ext"
    tbl = "delta_v1_save_as_table_overwrite_tbl"
    unpart_tbl = "delta_v1_save_as_table_unpart_tbl"
    old_mode = spark.conf.get("spark.sql.sources.partitionOverwriteMode", "static")
    try:
        spark.sql(
            f"""
            CREATE TABLE {tbl} (p STRING, v INT)
            USING DELTA
            PARTITIONED BY (p)
            LOCATION '{ext_path}'
            TBLPROPERTIES ('custom.keep' = 'yes', 'delta.constraints.pos_v' = 'v > 0')
            """
        )
        spark.sql(f"INSERT INTO {tbl} VALUES ('a', 1), ('b', 2)")  # noqa: S608

        # 1. Dynamic partition overwrite via `.option("partitionOverwriteMode", "dynamic")`
        # preserves untouched partition `'b'`, existing TBLPROPERTIES, EXTERNAL status, and partitioning.
        (
            spark.createDataFrame([("a", 10)], "p STRING, v INT")
            .write.format("delta")
            .mode("overwrite")
            .option("partitionOverwriteMode", "dynamic")
            .saveAsTable(tbl)
        )
        assert sorted((r.p, r.v) for r in spark.table(tbl).collect()) == [("a", 10), ("b", 2)]
        assert spark.sql(f"SHOW TBLPROPERTIES {tbl} ('custom.keep')").first().value == "yes"
        desc_types = {r.col_name: r.data_type for r in spark.sql(f"DESCRIBE EXTENDED {tbl}").collect()}
        assert desc_types.get("Type") == "EXTERNAL"

        # 2. `.option("partitionOverwriteMode", "static")` overrides session `dynamic` config.
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
        (
            spark.createDataFrame([("a", 99)], "p STRING, v INT")
            .write.format("delta")
            .mode("overwrite")
            .option("partitionOverwriteMode", "static")
            .saveAsTable(tbl)
        )
        assert [(r.p, r.v) for r in spark.table(tbl).collect()] == [("a", 99)]

        # 3. `dynamic + overwriteSchema=true` on a partitioned write is rejected.
        with pytest.raises(Exception, match="DELTA_OVERWRITE_SCHEMA_WITH_DYNAMIC_PARTITION_OVERWRITE"):
            (
                spark.createDataFrame([("a", 5, "extra")], "p STRING, v INT, note STRING")
                .write.format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .partitionBy("p")
                .saveAsTable(tbl)
            )

        # 4. Under static mode, `overwriteSchema=true` retains and validates existing `delta.constraints.*`.
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "static")
        with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
            (
                spark.createDataFrame([("a", -1, "bad")], "p STRING, v INT, note STRING")
                .write.format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .partitionBy("p")
                .saveAsTable(tbl)
            )
        (
            spark.createDataFrame([("a", 7, "good")], "p STRING, v INT, note STRING")
            .write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .partitionBy("p")
            .saveAsTable(tbl)
        )
        assert [(r.p, r.v, r.note) for r in spark.table(tbl).collect()] == [("a", 7, "good")]
        assert spark.sql(f"SHOW TBLPROPERTIES {tbl} ('custom.keep')").first().value == "yes"

        # Plain V1 `saveAsTable("overwrite")` (`overwriteSchema=false`) also enforces `CHECK` constraints,
        # and `overwriteSchema=true` omitting a `CHECK`-referenced column (`v`) fails without committing.
        with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
            (
                spark.createDataFrame([("a", -5, "bad_plain")], "p STRING, v INT, note STRING")
                .write.format("delta")
                .mode("overwrite")
                .saveAsTable(tbl)
            )
        with pytest.raises(Exception, match=r"(?i)(pos_v|\bv\b|constraint|cannot resolve|not found)"):
            (
                spark.createDataFrame([("a", 123)], "p STRING, other INT")
                .write.format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .partitionBy("p")
                .saveAsTable(tbl)
            )
        assert [(r.p, r.v, r.note) for r in spark.table(tbl).collect()] == [("a", 7, "good")]

        # 5. Unpartitioned table allows `overwriteSchema=true` even when session `partitionOverwriteMode=dynamic`.
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
        spark.createDataFrame([(1,)], "id INT").write.format("delta").mode("overwrite").saveAsTable(unpart_tbl)
        (
            spark.createDataFrame([(2, "ok")], "id INT, tag STRING")
            .write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(unpart_tbl)
        )
        assert [(r.id, r.tag) for r in spark.table(unpart_tbl).collect()] == [(2, "ok")]
    finally:
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", old_mode)
        for name in (tbl, unpart_tbl):
            spark.sql(f"DROP TABLE IF EXISTS {name}")


def _inspect_active_parquet_files(path):
    results = []
    for add in _active_files(path):
        file = path / unquote(add.path)
        assert file.stat().st_size == add.size
        pf = pq.ParquetFile(file)
        stats = json.loads(add.stats)
        assert pf.metadata.num_rows == stats["numRecords"]
        codecs = {
            pf.metadata.row_group(rg).column(col).compression
            for rg in range(pf.num_row_groups)
            for col in range(pf.metadata.row_group(rg).num_columns)
        }
        results.append((add.path, pf.metadata.num_rows, codecs, stats, add.partitionValues))
    return results


def test_delta_compression_write_options(spark, tmp_path):
    # Default compression without options or session config is snappy.
    default_path = tmp_path / "default"
    spark.range(10).coalesce(1).write.format("delta").save(str(default_path))
    assert _effective(default_path, "metaData")["configuration"] == {}
    ((rel_path, rows, codecs, _, _),) = _inspect_active_parquet_files(default_path)
    assert rel_path.endswith("-c000.snappy.parquet")
    assert rows == 10
    assert codecs == {"SNAPPY"}

    # All supported Spark/Parquet compression codecs and case-insensitive aliases.
    for codec_opt, expected_codec, expected_suffix in [
        ("uncompressed", "UNCOMPRESSED", "-c000.parquet"),
        ("none", "UNCOMPRESSED", "-c000.parquet"),
        ("NONE", "UNCOMPRESSED", "-c000.parquet"),
        ("snappy", "SNAPPY", "-c000.snappy.parquet"),
        ("gzip", "GZIP", "-c000.gz.parquet"),
        ("brotli", "BROTLI", "-c000.br.parquet"),
        ("lz4", "LZ4", "-c000.lz4raw.parquet"),
        ("lz4_raw", "LZ4", "-c000.lz4raw.parquet"),
        ("zstd", "ZSTD", "-c000.zstd.parquet"),
        ("ZSTD", "ZSTD", "-c000.zstd.parquet"),
    ]:
        path = tmp_path / f"codec_{codec_opt}"
        (
            spark.range(10)
            .selectExpr("id", "concat('val_', cast(id as string)) AS s")
            .coalesce(1)
            .write.format("delta")
            .option("compression", codec_opt)
            .save(str(path))
        )
        assert _effective(path, "metaData")["configuration"] == {}
        ((rel_path, rows, codecs, _, _),) = _inspect_active_parquet_files(path)
        assert rel_path.endswith(expected_suffix), (codec_opt, rel_path)
        assert rows == 10
        assert codecs == {expected_codec}, (codec_opt, codecs)
        read_back = spark.read.format("delta").load(str(path)).orderBy("id").collect()
        assert [(r.id, r.s) for r in read_back] == [(i, f"val_{i}") for i in range(10)]

    # Case-insensitive key and same-key overwrite; parquet.compression is ignored by Delta.
    case_path = tmp_path / "case_key"
    spark.range(6).coalesce(1).write.format("delta").option("COMPRESSION", "zstd").save(str(case_path))
    ((rel_path, _, codecs, _, _),) = _inspect_active_parquet_files(case_path)
    assert rel_path.endswith("-c000.zstd.parquet")
    assert codecs == {"ZSTD"}

    override_path = tmp_path / "same_key_override"
    (
        spark.range(6)
        .coalesce(1)
        .write.format("delta")
        .option("compression", "gzip")
        .option("compression", "zstd")
        .save(str(override_path))
    )
    ((rel_path, _, codecs, _, _),) = _inspect_active_parquet_files(override_path)
    assert rel_path.endswith("-c000.zstd.parquet")
    assert codecs == {"ZSTD"}

    ignored_path = tmp_path / "ignored_parquet_compression"
    spark.range(6).coalesce(1).write.format("delta").option("parquet.compression", "zstd").save(str(ignored_path))
    ((rel_path, _, codecs, _, _),) = _inspect_active_parquet_files(ignored_path)
    assert rel_path.endswith("-c000.snappy.parquet")
    assert codecs == {"SNAPPY"}


def test_delta_lz4_large_pages(spark, tmp_path):
    # One value already exceeds Hadoop's default 256 KiB LZ4 decompression buffer.
    path = tmp_path / "large_lz4"
    payload = bytes(range(256)) * 1200
    rows = [(i, payload) for i in range(3)]
    with _settings(spark, **{"spark.sql.parquet.compression.codec": "lz4"}):
        (
            spark.createDataFrame(rows, "id long, payload binary")
            .coalesce(1)
            .write.format("delta")
            .option("maxRecordsPerFile", 2)
            .save(str(path))
        )

    files = _inspect_active_parquet_files(path)
    assert sorted(count for _, count, _, _, _ in files) == [1, 2]
    assert all(codecs == {"LZ4"} and name.endswith(".lz4raw.parquet") for name, _, codecs, _, _ in files)
    assert sorted((r.id, r.payload) for r in spark.read.format("delta").load(str(path)).collect()) == rows


@pytest.mark.parametrize("bad_codec", ["", "???", "invalid_codec", "lz4raw", "lzo", "zstd(3)"])
def test_delta_compression_invalid_options_are_atomic(spark, tmp_path, bad_codec):
    new_path = tmp_path / "new_table"
    for row_count in (5, 0):
        with pytest.raises(Exception, match=r"(?i)compression|invalid option"):
            spark.range(row_count).write.format("delta").option("compression", bad_codec).save(str(new_path))
        assert not _tree(new_path)

    existing_path = tmp_path / "existing_table"
    spark.range(3).coalesce(1).write.format("delta").save(str(existing_path))
    before = _tree(existing_path)
    with pytest.raises(Exception, match=r"(?i)compression|invalid option"):
        spark.range(3, 6).write.format("delta").mode("append").option("compression", bad_codec).save(str(existing_path))
    assert _tree(existing_path) == before


def test_delta_max_records_per_file_write_options(spark, tmp_path):
    # Exact multiple: 100 rows / 5 = 20 files of 5 rows each.
    exact_path = tmp_path / "exact"
    spark.range(100).coalesce(1).write.format("delta").option("maxRecordsPerFile", 5).save(str(exact_path))
    assert _effective(exact_path, "metaData")["configuration"] == {}
    info = _inspect_active_parquet_files(exact_path)
    assert len(info) == 20
    assert [rows for _, rows, _, _, _ in info] == [5] * 20
    assert [r.id for r in spark.read.format("delta").load(str(exact_path)).orderBy("id").collect()] == list(range(100))

    # Remainder and single-row cap.
    rem_path = tmp_path / "remainder"
    spark.range(12).coalesce(1).write.format("delta").option("maxRecordsPerFile", "5").save(str(rem_path))
    rem_info = _inspect_active_parquet_files(rem_path)
    assert sorted(rows for _, rows, _, _, _ in rem_info) == [2, 5, 5]
    # Verify per-file min/max statistics match exact ranges.
    ranges = sorted((stats["minValues"]["id"], stats["maxValues"]["id"], rows) for _, rows, _, stats, _ in rem_info)
    assert ranges == [(0, 4, 5), (5, 9, 5), (10, 11, 2)]

    one_path = tmp_path / "one_row"
    spark.range(5).coalesce(1).write.format("delta").option("MAXRECORDSPERFILE", "1").save(str(one_path))
    assert [rows for _, rows, _, _, _ in _inspect_active_parquet_files(one_path)] == [1] * 5

    # Snake-case alias and zero/negative disabling the limit.
    snake_path = tmp_path / "snake"
    spark.range(7).coalesce(1).write.format("delta").option("max_records_per_file", "3").save(str(snake_path))
    assert sorted(rows for _, rows, _, _, _ in _inspect_active_parquet_files(snake_path)) == [1, 3, 3]

    for unlimited in ("0", "-1", "-100"):
        unlimited_path = tmp_path / f"unlimited_{unlimited}"
        spark.range(12).coalesce(1).write.format("delta").option("maxRecordsPerFile", unlimited).save(
            str(unlimited_path)
        )
        assert [rows for _, rows, _, _, _ in _inspect_active_parquet_files(unlimited_path)] == [12]

    # Multi-partition input (exercises multiple concurrent tasks in local and local-cluster).
    multi_path = tmp_path / "multi_partition"
    (
        spark.range(40)
        .repartition(4)
        .write.format("delta")
        .option("compression", "zstd")
        .option("maxRecordsPerFile", "3")
        .save(str(multi_path))
    )
    multi_info = _inspect_active_parquet_files(multi_path)
    assert len(multi_info) >= 14
    assert all(1 <= rows <= 3 and codecs == {"ZSTD"} for _, rows, codecs, _, _ in multi_info)
    assert sum(rows for _, rows, _, _, _ in multi_info) == 40
    assert [r.id for r in spark.read.format("delta").load(str(multi_path)).orderBy("id").collect()] == list(range(40))

    # Partitioned table enforces maxRecordsPerFile independently per partition.
    part_path = tmp_path / "partitioned"
    (
        spark.range(14)
        .coalesce(1)
        .selectExpr("id", "cast(id % 2 as string) AS p")
        .write.format("delta")
        .partitionBy("p")
        .option("maxRecordsPerFile", "3")
        .save(str(part_path))
    )
    part_info = _inspect_active_parquet_files(part_path)
    by_part: dict[str, list[int]] = {}
    for _, rows, _, _, part_values in part_info:
        by_part.setdefault(part_values["p"], []).append(rows)
    assert sorted(by_part["0"]) == [1, 3, 3]
    assert sorted(by_part["1"]) == [1, 3, 3]
    assert sorted((r.id, r.p) for r in spark.read.format("delta").load(str(part_path)).collect()) == [
        (i, str(i % 2)) for i in range(14)
    ]

    # Interaction with targetFileSize: record cap and size cap both apply.
    combo_path = tmp_path / "target_and_max"
    (
        spark.range(200)
        .selectExpr("id", "repeat('x', 100) AS payload")
        .coalesce(1)
        .write.format("delta")
        .option("write_batch_size", "20")
        .option("targetFileSize", "2048")
        .option("maxRecordsPerFile", "25")
        .save(str(combo_path))
    )
    combo_info = _inspect_active_parquet_files(combo_path)
    assert len(combo_info) >= 8
    assert all(1 <= rows <= 25 for _, rows, _, _, _ in combo_info)
    assert sum(rows for _, rows, _, _, _ in combo_info) == 200

    # Invalid values are rejected atomically even for empty inputs.
    for bad in ("", "abc", "1.5"):
        bad_path = tmp_path / f"bad_{bad or 'empty'}"
        for row_count in (5, 0):
            with pytest.raises(Exception, match=r"(?i)maxRecordsPerFile|max_records_per_file|invalid option"):
                spark.range(row_count).write.format("delta").option("maxRecordsPerFile", bad).save(str(bad_path))
            assert not _tree(bad_path)


def test_delta_compression_and_max_records_precedence_and_dml(spark, tmp_path):
    path = tmp_path / "precedence"
    table = _table_name("delta_file_sizing_dml")

    with _settings(
        spark,
        **{
            "spark.sql.parquet.compression.codec": "zstd",
            "spark.sql.files.maxRecordsPerFile": "3",
        },
    ):
        # Session configs apply when write options are omitted.
        session_path = tmp_path / "session_only"
        spark.range(10).coalesce(1).write.format("delta").save(str(session_path))
        s_info = _inspect_active_parquet_files(session_path)
        assert sorted(rows for _, rows, _, _, _ in s_info) == [1, 3, 3, 3]
        assert all(codecs == {"ZSTD"} for _, _, codecs, _, _ in s_info)

        # Write options override session configs, including 0 and negative disabling the row cap.
        override_zero = tmp_path / "override_zero"
        (
            spark.range(10)
            .coalesce(1)
            .write.format("delta")
            .option("compression", "gzip")
            .option("maxRecordsPerFile", "0")
            .save(str(override_zero))
        )
        ((rel_path, rows, codecs, _, _),) = _inspect_active_parquet_files(override_zero)
        assert rel_path.endswith("-c000.gz.parquet")
        assert rows == 10
        assert codecs == {"GZIP"}

        override_neg = tmp_path / "override_neg"
        spark.range(10).coalesce(1).write.format("delta").option("maxRecordsPerFile", "-1").save(str(override_neg))
        ((rel_path, rows, codecs, _, _),) = _inspect_active_parquet_files(override_neg)
        assert rel_path.endswith("-c000.zstd.parquet")
        assert rows == 10
        assert codecs == {"ZSTD"}

    # Invalid session configs fail atomically when not overridden.
    with _settings(spark, **{"spark.sql.parquet.compression.codec": "bogus"}):
        bad_session_path = tmp_path / "bad_session_codec"
        with pytest.raises(Exception, match=r"(?i)compression|invalid option"):
            spark.range(3).write.format("delta").save(str(bad_session_path))
        assert not _tree(bad_session_path)

    with _settings(spark, **{"spark.sql.files.maxRecordsPerFile": "not_a_number"}):
        bad_limit_path = tmp_path / "bad_session_limit"
        with pytest.raises(Exception, match=r"(?i)maxRecordsPerFile|invalid option"):
            spark.range(3).write.format("delta").save(str(bad_limit_path))
        assert not _tree(bad_limit_path)

    # SQL INSERT, INSERT OVERWRITE, UPDATE, DELETE, MERGE, replaceWhere, and OPTIMIZE.
    location = escape_sql_string_literal(str(path))
    spark.sql(f"CREATE TABLE {table} (id BIGINT, v STRING) USING DELTA LOCATION '{location}'").collect()
    try:
        with _settings(
            spark,
            **{
                "spark.sql.parquet.compression.codec": "gzip",
                "spark.sql.files.maxRecordsPerFile": "3",
            },
        ):
            spark.sql(f"INSERT INTO {table} SELECT id, 'a' FROM range(10)").collect()  # noqa: S608
            insert_info = _inspect_active_parquet_files(path)
            assert sum(rows for _, rows, _, _, _ in insert_info) == 10
            assert all(1 <= rows <= 3 and codecs == {"GZIP"} for _, rows, codecs, _, _ in insert_info)

        # UPDATE rewrites touched rows using the active session compression & maxRecordsPerFile.
        with _settings(
            spark,
            **{
                "spark.sql.parquet.compression.codec": "zstd",
                "spark.sql.files.maxRecordsPerFile": "2",
            },
        ):
            spark.sql(f"UPDATE {table} SET v = 'b' WHERE id < 5").collect()  # noqa: S608
            update_info = _inspect_active_parquet_files(path)
            zstd_files = [rows for _, rows, codecs, _, _ in update_info if codecs == {"ZSTD"}]
            assert zstd_files
            assert all(1 <= rows <= 2 for rows in zstd_files)
            assert spark.table(table).where("v = 'b'").count() == 5

        # DELETE rewrites surviving rows using the active session settings.
        with _settings(
            spark,
            **{
                "spark.sql.parquet.compression.codec": "uncompressed",
                "spark.sql.files.maxRecordsPerFile": "2",
            },
        ):
            spark.sql(f"DELETE FROM {table} WHERE id >= 8").collect()  # noqa: S608
            delete_info = _inspect_active_parquet_files(path)
            assert sum(rows for _, rows, _, _, _ in delete_info) == 8
            uncompressed_files = [rows for _, rows, codecs, _, _ in delete_info if codecs == {"UNCOMPRESSED"}]
            assert all(1 <= rows <= 2 for rows in uncompressed_files)

        # MERGE rewrites touched rows using the active session settings.
        with _settings(
            spark,
            **{
                "spark.sql.parquet.compression.codec": "lz4_raw",
                "spark.sql.files.maxRecordsPerFile": "2",
            },
        ):
            spark.sql(
                f"MERGE INTO {table} t USING (SELECT id FROM range(2, 6)) s ON t.id = s.id "  # noqa: S608
                f"WHEN MATCHED THEN UPDATE SET t.v = 'm'"
            ).collect()
            merge_info = _inspect_active_parquet_files(path)
            lz4_files = [rows for _, rows, codecs, _, _ in merge_info if codecs == {"LZ4"}]
            assert lz4_files
            assert all(1 <= rows <= 2 for rows in lz4_files)
            assert spark.table(table).where("v = 'm'").count() == 4

        # OPTIMIZE compacts active files using the active session compression & maxRecordsPerFile.
        with _settings(
            spark,
            **{
                "spark.sql.parquet.compression.codec": "zstd",
                "spark.sql.files.maxRecordsPerFile": "4",
            },
        ):
            spark.sql(f"OPTIMIZE {table}").collect()
            opt_info = _inspect_active_parquet_files(path)
            assert sum(rows for _, rows, _, _, _ in opt_info) == 8
            assert all(1 <= rows <= 4 and codecs == {"ZSTD"} for _, rows, codecs, _, _ in opt_info)

        # Overwrite with replaceWhere respects write options.
        (
            spark.range(10, 17)
            .selectExpr("id", "'rw' AS v")
            .coalesce(1)
            .write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", "id >= 10")
            .option("compression", "gzip")
            .option("maxRecordsPerFile", "3")
            .save(str(path))
        )
        rw_info = _inspect_active_parquet_files(path)
        gz_rows = sorted(rows for _, rows, codecs, _, _ in rw_info if codecs == {"GZIP"})
        assert gz_rows == [1, 3, 3]
        assert spark.table(table).count() == 15

        # INSERT OVERWRITE after resetting session settings reverts to default snappy & unlimited.
        spark.sql(f"INSERT OVERWRITE {table} SELECT id, 'final' FROM range(10)").collect()  # noqa: S608
        final_info = _inspect_active_parquet_files(path)
        assert sum(rows for _, rows, _, _, _ in final_info) == 10
        assert all(codecs == {"SNAPPY"} for _, _, codecs, _, _ in final_info)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}").collect()


@pytest.mark.parametrize("ctas", [False, True])
def test_delta_create_and_replace_options_scope(spark, tmp_path, ctas):
    table = _table_name("delta_create_opts")
    path = tmp_path / "table"
    location = escape_sql_string_literal(str(path))
    schema = "" if ctas else "(id BIGINT)"
    query = "AS SELECT id FROM range(10)" if ctas else ""

    spark.sql(
        f"CREATE TABLE {table} {schema} USING DELTA "
        f"OPTIONS ('compression'='zstd', 'maxRecordsPerFile'='3') "
        f"LOCATION '{location}' {query}"
    ).collect()
    try:
        assert _effective(path, "metaData")["configuration"] == {}
        if ctas:
            ctas_info = _inspect_active_parquet_files(path)
            assert sum(rows for _, rows, _, _, _ in ctas_info) == 10
            assert all(1 <= rows <= 3 and codecs == {"ZSTD"} for _, rows, codecs, _, _ in ctas_info)

        # Subsequent INSERT INTO does not inherit CREATE/CTAS compression or maxRecordsPerFile.
        spark.sql(f"INSERT INTO {table} SELECT id FROM range(10, 20)").collect()  # noqa: S608
        after_insert = _inspect_active_parquet_files(path)
        snappy_files = [rows for _, rows, codecs, _, _ in after_insert if codecs == {"SNAPPY"}]
        assert sum(snappy_files) == 10
        assert any(rows > 3 for rows in snappy_files)

        # REPLACE TABLE ... OPTIONS (...) AS SELECT applies options only to the replace write.
        spark.sql(
            f"REPLACE TABLE {table} USING DELTA "  # noqa: S608
            f"OPTIONS ('compression'='gzip', 'maxRecordsPerFile'='2') "
            f"LOCATION '{location}' AS SELECT id FROM range(5)"
        ).collect()
        assert _effective(path, "metaData")["configuration"] == {}
        replace_info = _inspect_active_parquet_files(path)
        assert sum(rows for _, rows, _, _, _ in replace_info) == 5
        assert all(1 <= rows <= 2 and codecs == {"GZIP"} for _, rows, codecs, _, _ in replace_info)

        spark.sql(f"INSERT INTO {table} SELECT id FROM range(5, 10)").collect()  # noqa: S608
        after_replace_insert = _inspect_active_parquet_files(path)
        snappy_after = [rows for _, rows, codecs, _, _ in after_replace_insert if codecs == {"SNAPPY"}]
        assert sum(snappy_after) == 5
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}").collect()


def test_delta_tblproperties_and_write_to_v2_options(spark, tmp_path):
    # Plain TBLPROPERTIES compression/maxRecordsPerFile do not affect subsequent Delta writes.
    tbl = _table_name("delta_tblprops_ignored")
    tbl_path = tmp_path / "tblprops"
    spark.sql(
        f"CREATE TABLE {tbl} (id BIGINT) USING DELTA LOCATION '{escape_sql_string_literal(str(tbl_path))}' "
        f"TBLPROPERTIES ('compression'='zstd', 'maxRecordsPerFile'='2')"
    ).collect()
    try:
        spark.range(10).coalesce(1).write.format("delta").mode("append").saveAsTable(tbl)
        ((rel_path, rows, codecs, _, _),) = _inspect_active_parquet_files(tbl_path)
        assert rel_path.endswith("-c000.snappy.parquet")
        assert rows == 10
        assert codecs == {"SNAPPY"}
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {tbl}").collect()

    # DataFrameWriterV2 writeTo honors compression and maxRecordsPerFile.
    v2_tbl = _table_name("delta_v2_opts")
    v2_path = tmp_path / "v2"
    try:
        (
            spark.range(10)
            .coalesce(1)
            .writeTo(v2_tbl)
            .using("delta")
            .option("compression", "zstd")
            .option("maxRecordsPerFile", "4")
            .tableProperty("location", str(v2_path))
            .create()
        )
        v2_info = _inspect_active_parquet_files(v2_path)
        assert sorted(rows for _, rows, _, _, _ in v2_info) == [2, 4, 4]
        assert all(codecs == {"ZSTD"} for _, _, codecs, _, _ in v2_info)
        assert [r.id for r in spark.table(v2_tbl).orderBy("id").collect()] == list(range(10))
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {v2_tbl}").collect()


@pytest.mark.integration
@pytest.mark.parametrize("compression", ["zstd", "lz4"])
def test_delta_compression_and_max_records_spark_interop(delta_jvm_spark, spark, tmp_path, compression):
    from pysail.testing._dev.spark.utils.jvm import classic_spark_mode

    path = tmp_path / "shared_file_sizing"
    source = "x" * (300_000 if compression == "lz4" else 4)
    (
        spark.range(10)
        .selectExpr("id", "cast(id % 2 as string) AS p", f"repeat('x', {len(source)}) AS src")
        .coalesce(1)
        .write.format("delta")
        .partitionBy("p")
        .option("compression", compression)
        .option("maxRecordsPerFile", "3")
        .save(str(path))
    )
    with classic_spark_mode():
        spark_rows = delta_jvm_spark.read.format("delta").load(str(path)).orderBy("id").collect()
        assert [(r.id, r.p, r.src) for r in spark_rows] == [(i, str(i % 2), source) for i in range(10)]
        (
            delta_jvm_spark.range(10, 20)
            .selectExpr("id", "cast(id % 2 as string) AS p", "'spark' AS src")
            .coalesce(1)
            .write.format("delta")
            .mode("append")
            .option("compression", "gzip")
            .option("maxRecordsPerFile", "2")
            .save(str(path))
        )
    sail_rows = spark.read.format("delta").load(str(path)).orderBy("id").collect()
    expected = [(i, str(i % 2), source) for i in range(10)] + [(i, str(i % 2), "spark") for i in range(10, 20)]
    assert [(r.id, r.p, r.src) for r in sail_rows] == expected


@pytest.mark.parametrize(
    ("session_conf", "error_pattern"),
    [
        ({"spark.sql.parquet.compression.codec": "lzo"}, r"(?i)compression|invalid option"),
        ({"spark.sql.parquet.compression.codec": "zstd(3)"}, r"(?i)compression|invalid option"),
        ({"spark.sql.parquet.compression.codec": "bogus"}, r"(?i)compression|invalid option"),
        ({"spark.sql.files.maxRecordsPerFile": "not_a_number"}, r"(?i)maxRecordsPerFile|invalid option"),
    ],
)
def test_delta_non_writing_paths_ignore_session_parquet_write_configs(spark, tmp_path, session_conf, error_pattern):
    part_tbl = _table_name("delta_nonwrite_part")
    dv_tbl = _table_name("delta_nonwrite_dv")
    dv_cdf_tbl = _table_name("delta_nonwrite_dv_cdf")
    cow_tbl = _table_name("delta_nonwrite_cow")
    part_path = tmp_path / "part_tbl"
    dv_path = tmp_path / "dv_tbl"
    dv_cdf_path = tmp_path / "dv_cdf_tbl"
    cow_path = tmp_path / "cow_tbl"

    spark.sql(
        f"CREATE TABLE {part_tbl} (id BIGINT, p STRING) USING DELTA "
        f"PARTITIONED BY (p) LOCATION '{escape_sql_string_literal(str(part_path))}'"
    ).collect()
    spark.sql(
        f"CREATE TABLE {dv_tbl} (id BIGINT, v STRING) USING DELTA "
        f"LOCATION '{escape_sql_string_literal(str(dv_path))}' "
        f"TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')"
    ).collect()
    spark.sql(
        f"CREATE TABLE {dv_cdf_tbl} (id BIGINT, v STRING) USING DELTA "
        f"LOCATION '{escape_sql_string_literal(str(dv_cdf_path))}' "
        f"TBLPROPERTIES ('delta.enableDeletionVectors' = 'true', 'delta.enableChangeDataFeed' = 'true')"
    ).collect()
    spark.sql(
        f"CREATE TABLE {cow_tbl} (id BIGINT, v STRING) USING DELTA "
        f"LOCATION '{escape_sql_string_literal(str(cow_path))}'"
    ).collect()

    try:
        spark.sql(f"INSERT INTO {part_tbl} SELECT id, cast(id % 2 as string) FROM range(10)").collect()  # noqa: S608
        spark.sql(f"INSERT INTO {dv_tbl} SELECT id, 'a' FROM range(10)").collect()  # noqa: S608
        spark.sql(f"INSERT INTO {dv_cdf_tbl} SELECT id, 'a' FROM range(10)").collect()  # noqa: S608
        spark.sql(f"INSERT INTO {cow_tbl} SELECT id, 'a' FROM range(10)").collect()  # noqa: S608

        with _settings(spark, **session_conf):
            # 1. Pure reads with metadata_as_data_read=true (SELECT *, SELECT COUNT(*), filtered read).
            mad_df = spark.read.format("delta").option("metadata_as_data_read", "true").load(str(part_path))
            assert mad_df.count() == 10
            assert len(mad_df.collect()) == 10
            assert mad_df.where("p = '0'").count() == 5

            # 2. Partition-only DELETE succeeds without writing Parquet files.
            spark.sql(f"DELETE FROM {part_tbl} WHERE p = '0'").collect()  # noqa: S608
            assert sorted(r.id for r in spark.table(part_tbl).collect()) == [1, 3, 5, 7, 9]

            # 3. TRUNCATE TABLE succeeds without writing Parquet files.
            spark.sql(f"TRUNCATE TABLE {part_tbl}").collect()
            assert spark.table(part_tbl).count() == 0

            # 4. DV-only DELETE writes a deletion vector without writing Parquet files.
            spark.sql(f"DELETE FROM {dv_tbl} WHERE id < 3").collect()  # noqa: S608
            assert sorted(r.id for r in spark.table(dv_tbl).collect()) == list(range(3, 10))

            # 5. Deletion-only Merge-on-Read MERGE with CDF disabled writes only deletion vectors.
            dv_files_before = sorted(add.path for add in _active_files(dv_path))
            spark.sql(
                f"MERGE INTO {dv_tbl} t USING (SELECT id FROM range(3, 5)) s ON t.id = s.id "  # noqa: S608
                f"WHEN MATCHED THEN DELETE"
            ).collect()
            assert sorted(r.id for r in spark.table(dv_tbl).collect()) == list(range(5, 10))
            assert sorted(add.path for add in _active_files(dv_path)) == dv_files_before

            spark.sql(
                f"MERGE INTO {dv_tbl} t USING (SELECT id FROM range(5, 8)) s ON t.id = s.id "  # noqa: S608
                f"WHEN NOT MATCHED BY SOURCE THEN DELETE"
            ).collect()
            assert sorted(r.id for r in spark.table(dv_tbl).collect()) == [5, 6, 7]
            assert sorted(add.path for add in _active_files(dv_path)) == dv_files_before

            # 6. Schema-only Delta path DDL succeeds without writing Parquet files.
            ddl_path = tmp_path / "ddl_create_path"
            ddl_ifne_path = tmp_path / "ddl_ifne_path"
            ddl_like_path = tmp_path / "ddl_like_path"
            spark.sql(
                f"CREATE TABLE delta.`{escape_sql_identifier(str(ddl_path))}` (id BIGINT, v STRING) USING DELTA"
            ).collect()
            assert _active_files(ddl_path) == []
            assert spark.read.format("delta").load(str(ddl_path)).columns == ["id", "v"]
            assert spark.read.format("delta").load(str(ddl_path)).count() == 0

            spark.sql(
                f"CREATE TABLE IF NOT EXISTS delta.`{escape_sql_identifier(str(ddl_ifne_path))}` "
                f"(id BIGINT, v STRING) USING DELTA"
            ).collect()
            spark.sql(
                f"CREATE TABLE IF NOT EXISTS delta.`{escape_sql_identifier(str(ddl_ifne_path))}` "
                f"(id BIGINT, v STRING) USING DELTA"
            ).collect()
            assert _active_files(ddl_ifne_path) == []
            assert spark.read.format("delta").load(str(ddl_ifne_path)).columns == ["id", "v"]

            spark.sql(
                f"CREATE TABLE delta.`{escape_sql_identifier(str(ddl_like_path))}` LIKE {dv_tbl} USING DELTA"
            ).collect()
            assert _active_files(ddl_like_path) == []
            assert spark.read.format("delta").load(str(ddl_like_path)).columns == ["id", "v"]

            spark.sql(
                f"REPLACE TABLE delta.`{escape_sql_identifier(str(ddl_path))}` "
                f"(id BIGINT, v STRING, extra INT) USING DELTA"
            ).collect()
            assert _active_files(ddl_path) == []
            assert spark.read.format("delta").load(str(ddl_path)).columns == ["id", "v", "extra"]

            # 7. mode("ignore") on an existing table is a no-op and succeeds.
            spark.range(3).selectExpr("id", "'ignored' AS v").write.format("delta").mode("ignore").save(str(dv_path))
            assert sorted(r.id for r in spark.table(dv_tbl).collect()) == [5, 6, 7]

            # mode("error") on an existing table fails with table-exists rather than a session write-option error.
            with pytest.raises(Exception, match=r"(?i)already exists"):
                spark.range(3).selectExpr("id", "'err' AS v").write.format("delta").mode("error").save(str(dv_path))

            # Explicit write options override the unsupported/invalid session config individually.
            override_path = tmp_path / "override_ok"
            writer = spark.range(7).coalesce(1).write.format("delta")
            if "spark.sql.parquet.compression.codec" in session_conf:
                writer = writer.option("compression", "gzip")
            if "spark.sql.files.maxRecordsPerFile" in session_conf:
                writer = writer.option("maxRecordsPerFile", "3")
            writer.save(str(override_path))
            ov_info = _inspect_active_parquet_files(override_path)
            assert sum(rows for _, rows, _, _, _ in ov_info) == 7
            if "spark.sql.parquet.compression.codec" in session_conf:
                assert all(codecs == {"GZIP"} for _, _, codecs, _, _ in ov_info)
            if "spark.sql.files.maxRecordsPerFile" in session_conf:
                assert sorted(rows for _, rows, _, _, _ in ov_info) == [1, 3, 3]

            # Actual Parquet writes (including 0-row DataFrame writes, 0-row CTAS, mode("ignore") on a
            # non-existent path, non-partition-only CoW DELETE, CoW MERGE, MoR MERGE with INSERT/UPDATE
            # or CDF enabled, and MoR UPDATE) fail cleanly and atomically.
            new_path = tmp_path / "actual_write_fails"
            with pytest.raises(Exception, match=error_pattern):
                spark.range(3).write.format("delta").save(str(new_path))
            assert not _tree(new_path)

            empty_path = tmp_path / "empty_write_fails"
            with pytest.raises(Exception, match=error_pattern):
                spark.range(0).write.format("delta").save(str(empty_path))
            assert not _tree(empty_path)

            ctas_empty_path = tmp_path / "ctas_empty_fails"
            with pytest.raises(Exception, match=error_pattern):
                spark.sql(
                    f"CREATE TABLE delta.`{escape_sql_identifier(str(ctas_empty_path))}` "  # noqa: S608
                    f"USING DELTA AS SELECT id FROM range(0)"
                ).collect()
            assert not _tree(ctas_empty_path)

            ignore_new_path = tmp_path / "ignore_new_fails"
            with pytest.raises(Exception, match=error_pattern):
                spark.range(3).write.format("delta").mode("ignore").save(str(ignore_new_path))
            assert not _tree(ignore_new_path)

            with pytest.raises(Exception, match=error_pattern):
                spark.sql(f"DELETE FROM {cow_tbl} WHERE id < 3").collect()  # noqa: S608
            assert spark.table(cow_tbl).count() == 10

            with pytest.raises(Exception, match=error_pattern):
                spark.sql(
                    f"MERGE INTO {cow_tbl} t USING (SELECT id FROM range(2)) s ON t.id = s.id "  # noqa: S608
                    f"WHEN MATCHED THEN DELETE"
                ).collect()
            assert spark.table(cow_tbl).count() == 10

            with pytest.raises(Exception, match=error_pattern):
                spark.sql(
                    f"MERGE INTO {dv_tbl} t USING (SELECT id, 'x' AS v FROM range(5, 6)) s ON t.id = s.id "  # noqa: S608
                    f"WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)"
                ).collect()
            assert sorted(r.id for r in spark.table(dv_tbl).collect()) == [5, 6, 7]

            with pytest.raises(Exception, match=error_pattern):
                spark.sql(
                    f"MERGE INTO {dv_tbl} t USING (SELECT id, 'u' AS v FROM range(5, 6)) s ON t.id = s.id "  # noqa: S608
                    f"WHEN MATCHED THEN UPDATE SET v = s.v"
                ).collect()
            assert sorted((r.id, r.v) for r in spark.table(dv_tbl).collect()) == [(5, "a"), (6, "a"), (7, "a")]

            with pytest.raises(Exception, match=error_pattern):
                spark.sql(
                    f"MERGE INTO {dv_cdf_tbl} t USING (SELECT id FROM range(2)) s ON t.id = s.id "  # noqa: S608
                    f"WHEN MATCHED THEN DELETE"
                ).collect()
            assert spark.table(dv_cdf_tbl).count() == 10

            with pytest.raises(Exception, match=error_pattern):
                spark.sql(f"UPDATE {dv_tbl} SET v = 'u' WHERE id = 5").collect()  # noqa: S608
            assert sorted((r.id, r.v) for r in spark.table(dv_tbl).collect()) == [(5, "a"), (6, "a"), (7, "a")]

            # Explicit invalid write options remain eagerly rejected even on no-op or schema-only DDL paths.
            with pytest.raises(Exception, match=r"(?i)compression|invalid option"):
                (
                    spark.range(3)
                    .selectExpr("id", "'x' AS v")
                    .write.format("delta")
                    .mode("ignore")
                    .option("compression", "lzo")
                    .save(str(dv_path))
                )
            bad_ddl_path = tmp_path / "bad_opt_ddl"
            with pytest.raises(Exception, match=r"(?i)compression|invalid option"):
                spark.sql(
                    f"CREATE TABLE delta.`{escape_sql_identifier(str(bad_ddl_path))}` (id BIGINT) "
                    f"USING DELTA OPTIONS ('compression' = 'lzo')"
                ).collect()
            assert not _tree(bad_ddl_path)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {part_tbl}").collect()
        spark.sql(f"DROP TABLE IF EXISTS {dv_tbl}").collect()
        spark.sql(f"DROP TABLE IF EXISTS {dv_cdf_tbl}").collect()
        spark.sql(f"DROP TABLE IF EXISTS {cow_tbl}").collect()
