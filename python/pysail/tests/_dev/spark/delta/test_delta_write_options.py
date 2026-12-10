# SPDX-License-Identifier: Apache-2.0

"""
Test Delta Lake write options (write_batch_size, target_file_size) in Sail.
"""

import json
from urllib.parse import unquote

import pyarrow.parquet as pq
import pyspark.sql.functions as F  # noqa: N812
import pytest
from pyspark.sql.types import IntegerType, Row, StructField, StructType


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


def test_delta_wire_ordered_boolean_options_and_empty_value(spark, tmp_path):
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


def test_delta_replace_where_case_insensitive_evolved_and_last_wins(spark, tmp_path):
    path = tmp_path / "replace_where_ci"
    spark.createDataFrame([(1, "North"), (2, "South")], "Id INT, Region STRING").write.format("delta").save(str(path))

    # Case-insensitive `.option("replacewhere", ...)` (including sequential same-key overwrite)
    # resolves against mixed-case + `mergeSchema`-evolved columns.
    (
        spark.createDataFrame([(20, "South", "new_tag")], "id INT, region STRING, ExtraTag STRING")
        .write.format("delta")
        .mode("overwrite")
        .option("mergeSchema", "true")
        .option("replacewhere", "region = 'North'")
        .option("replacewhere", "region = 'South' AND extratag IS NOT NULL")
        .save(str(path))
    )
    rows = spark.read.format("delta").load(str(path)).orderBy("Id").collect()
    assert [(r.Id, r.Region, r.ExtraTag) for r in rows] == [
        (1, "North", None),
        (2, "South", None),
        (20, "South", "new_tag"),
    ]

    # Uppercase `.option("REPLACEWHERE", ...)` replaces `(2, 'South', None)` while keeping
    # `(1, 'North', None)` and `(20, 'South', 'new_tag')`.
    (
        spark.createDataFrame([(200, "South", "replaced_tag")], "id INT, region STRING, extratag STRING")
        .write.format("delta")
        .mode("overwrite")
        .option("REPLACEWHERE", "region = 'North'")
        .option("REPLACEWHERE", "region = 'South' AND (extratag IS NULL OR extratag = 'replaced_tag')")
        .save(str(path))
    )
    rows_after = spark.read.format("delta").load(str(path)).orderBy("Id").collect()
    assert [(r.Id, r.Region, r.ExtraTag) for r in rows_after] == [
        (1, "North", None),
        (20, "South", "new_tag"),
        (200, "South", "replaced_tag"),
    ]


def test_delta_save_as_table_overwrite_preserves_table_definition_and_partition_mode(spark, tmp_path):
    ext_path = tmp_path / "save_as_table_ext"
    tbl = "delta_v1_save_as_table_overwrite_tbl"
    unpart_tbl = "delta_v1_save_as_table_unpart_tbl"
    nontrailing_tbl = "delta_v1_nontrailing_part_tbl"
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

        # 6. Non-trailing partition column order `(a, p, b)` is preserved in catalog after `overwriteSchema=true`.
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "static")
        nontrailing_path = tmp_path / "nontrailing_part"
        spark.sql(
            f"CREATE TABLE {nontrailing_tbl} (a INT, p STRING, b STRING) USING DELTA "
            f"PARTITIONED BY (p) LOCATION '{nontrailing_path}'"
        )
        (
            spark.createDataFrame([(10, "west", "tail")], "a INT, p STRING, b STRING")
            .write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .partitionBy("p")
            .saveAsTable(nontrailing_tbl)
        )
        assert spark.table(nontrailing_tbl).columns == ["a", "p", "b"]
        assert [(r.a, r.p, r.b) for r in spark.table(nontrailing_tbl).collect()] == [(10, "west", "tail")]
    finally:
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", old_mode)
        for name in (tbl, unpart_tbl, nontrailing_tbl):
            spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_delta_save_and_save_as_table_merge_schema_column_features(spark, tmp_path):
    path = tmp_path / "merge_schema_features"
    tbl = "delta_merge_schema_features_tbl"
    try:
        spark.sql(
            f"""
            CREATE TABLE {tbl} (
              id BIGINT GENERATED BY DEFAULT AS IDENTITY (START WITH 10 INCREMENT BY 10),
              base INT NOT NULL,
              note STRING DEFAULT 'default_note',
              doubled INT GENERATED ALWAYS AS (base * 2)
            )
            USING DELTA
            LOCATION '{path}'
            TBLPROPERTIES (
              'delta.feature.allowColumnDefaults' = 'supported',
              'delta.enableTypeWidening' = 'true',
              'delta.constraints.pos_base' = 'base > 0'
            )
            """
        )

        # 1. Explicit `BY DEFAULT` insert does NOT advance IDENTITY highWaterMark:
        # inserting explicit id=500 leaves auto-generated sequence starting at 10!
        (
            spark.createDataFrame([(500, 3, "explicit_id")], "id BIGINT, base INT, extra STRING")
            .write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .save(str(path))
        )

        # 2. Omitting `id`, `note`, and `doubled` under `mergeSchema=true` populates IDENTITY (10),
        # DEFAULT ('default_note'), and GENERATED ALWAYS AS (8) while evolving `tag`.
        (
            spark.createDataFrame([(4, "from_save_as_table")], "base INT, tag STRING")
            .write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .saveAsTable(tbl)
        )

        rows = spark.read.format("delta").load(str(path)).orderBy("base").collect()
        assert [(r.id, r.base, r.note, r.doubled, r.extra, r.tag) for r in rows] == [
            (500, 3, "default_note", 6, "explicit_id", None),
            (10, 4, "default_note", 8, None, "from_save_as_table"),
        ]

        # 3. `CHECK` constraints are still enforced under `mergeSchema=true`.
        with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
            (
                spark.createDataFrame([(-1, "bad_check")], "base INT, another_col STRING")
                .write.format("delta")
                .mode("append")
                .option("mergeSchema", "true")
                .save(str(path))
            )

        # 4. Widening a `GENERATED ALWAYS AS` column (`doubled` INT -> BIGINT) under
        # `mergeSchema=true` + `delta.enableTypeWidening=true` raises `DELTA_GENERATED_COLUMNS_EXPR_TYPE_MISMATCH`,
        # and supplying an explicit mismatched `GENERATED ALWAYS AS` value (`doubled = 999` for `base = 5`) fails.
        with pytest.raises(Exception, match="DELTA_GENERATED_COLUMNS_EXPR_TYPE_MISMATCH"):
            (
                spark.createDataFrame([(5, 10)], "base INT, doubled BIGINT")
                .write.format("delta")
                .mode("append")
                .option("mergeSchema", "true")
                .save(str(path))
            )
        with pytest.raises(Exception, match="DELTA_GENERATED_COLUMNS_VALUE_MISMATCH"):
            (
                spark.createDataFrame([(5, 999, "bad_gen")], "base INT, doubled INT, gen_extra STRING")
                .write.format("delta")
                .mode("append")
                .option("mergeSchema", "true")
                .save(str(path))
            )

        # 5. `GENERATED ALWAYS AS IDENTITY` rejects explicit `id` values even under `mergeSchema=true`.
        always_id_path = tmp_path / "merge_schema_always_identity"
        always_id_tbl = "delta_merge_schema_always_identity_tbl"
        spark.sql(
            f"""
            CREATE TABLE {always_id_tbl} (
              id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 1 INCREMENT BY 1),
              base INT
            )
            USING DELTA
            LOCATION '{always_id_path}'
            """
        )
        try:
            with pytest.raises(Exception, match=r"(?i)(explicit|IDENTITY|GENERATED ALWAYS)"):
                (
                    spark.createDataFrame([(99, 1, "x")], "id BIGINT, base INT, extra STRING")
                    .write.format("delta")
                    .mode("append")
                    .option("mergeSchema", "true")
                    .save(str(always_id_path))
                )
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {always_id_tbl}")
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {tbl}")


def _rewrite_commit0_field_metadata(table_path, metadata_by_col):
    commit0 = table_path / "_delta_log" / "00000000000000000000.json"
    lines = []
    for raw in commit0.read_text(encoding="utf-8").splitlines():
        obj = json.loads(raw)
        if "metaData" in obj:
            schema = json.loads(obj["metaData"]["schemaString"])
            for field in schema["fields"]:
                if field["name"] in metadata_by_col:
                    field["metadata"].update(metadata_by_col[field["name"]])
            obj["metaData"]["schemaString"] = json.dumps(schema, separators=(",", ":"))
        lines.append(json.dumps(obj, separators=(",", ":")))
    commit0.write_text("\n".join(lines) + "\n", encoding="utf-8")
    crc0 = table_path / "_delta_log" / "00000000000000000000.crc"
    if crc0.exists():
        crc0.unlink()


def test_delta_column_invariants_ordering_null_and_unrecognized_json(spark, tmp_path):
    inv_path = tmp_path / "invariants_tbl"
    spark.sql(f"CREATE TABLE delta_inv_seed (a INT NOT NULL, b INT) USING DELTA LOCATION '{inv_path}'")
    spark.sql("DROP TABLE delta_inv_seed")
    _rewrite_commit0_field_metadata(
        inv_path,
        {
            "a": {"delta.invariants": '{"expression":{"expression":"a > 0"}}'},
            "b": {"delta.invariants": '{"expression":{"expression":"b > 0"}}'},
        },
    )

    # Valid row passes both NOT NULL and `delta.invariants`.
    spark.sql(f"INSERT INTO delta.`{inv_path}` VALUES (5, 10)")  # noqa: S608

    # Field `a` has both `NOT NULL` and `delta.invariants`: NULL must fail `NotNull` BEFORE `Invariant`.
    with pytest.raises(Exception, match="DELTA_NOT_NULL_CONSTRAINT_VIOLATED"):
        spark.sql(f"INSERT INTO delta.`{inv_path}` VALUES (NULL, 10)")  # noqa: S608

    # Non-null `a <= 0` fails `Invariant` (`DELTA_VIOLATE_CONSTRAINT_WITH_VALUES`).
    with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
        spark.sql(f"INSERT INTO delta.`{inv_path}` VALUES (-1, 10)")  # noqa: S608

    # Nullable column `b` with `delta.invariants` `"b > 0"` ALSO fails on `NULL` (`CheckDeltaInvariant`).
    with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
        spark.sql(f"INSERT INTO delta.`{inv_path}` VALUES (5, NULL)")  # noqa: S608

    assert [(r.a, r.b) for r in spark.read.format("delta").load(str(inv_path)).collect()] == [(5, 10)]

    # Unrecognized `delta.invariants` JSON shape fails loudly with `DELTA_UNRECOGNIZED_INVARIANT`.
    bad_inv_path = tmp_path / "bad_invariants_tbl"
    spark.sql(f"CREATE TABLE delta_bad_inv_seed (a INT) USING DELTA LOCATION '{bad_inv_path}'")
    spark.sql("DROP TABLE delta_bad_inv_seed")
    _rewrite_commit0_field_metadata(
        bad_inv_path,
        {"a": {"delta.invariants": '{"expression":{"rule":"a > 0"}}'}},
    )
    with pytest.raises(Exception, match="DELTA_UNRECOGNIZED_INVARIANT"):
        spark.sql(f"INSERT INTO delta.`{bad_inv_path}` VALUES (1)")  # noqa: S608

    # DataFrame `StructField.metadata["delta.invariants"]` is preserved and enforced across
    # new-table `.save()`, `overwriteSchema=true`, and `mergeSchema=true`, and read back on `df.schema`.
    df_inv_path = tmp_path / "df_invariants_tbl"
    df_inv_schema = StructType(
        [
            StructField(
                "val",
                IntegerType(),
                True,
                metadata={"delta.invariants": '{"expression":{"expression":"val > 0"}}'},
            )
        ]
    )
    with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
        spark.createDataFrame([(-5,)], schema=df_inv_schema).write.format("delta").save(str(df_inv_path))
    spark.createDataFrame([(12,)], schema=df_inv_schema).write.format("delta").save(str(df_inv_path))
    read_back_schema = spark.read.format("delta").load(str(df_inv_path)).schema
    assert read_back_schema["val"].metadata.get("delta.invariants") == '{"expression":{"expression":"val > 0"}}'

    ow_inv_schema = StructType(
        [
            StructField(
                "val",
                IntegerType(),
                True,
                metadata={"delta.invariants": '{"expression":{"expression":"val > 100"}}'},
            )
        ]
    )
    with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
        (
            spark.createDataFrame([(50,)], schema=ow_inv_schema)
            .write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(str(df_inv_path))
        )
    (
        spark.createDataFrame([(150,)], schema=ow_inv_schema)
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(df_inv_path))
    )

    merge_inv_schema = StructType(
        [
            StructField("val", IntegerType(), True),
            StructField(
                "bonus",
                IntegerType(),
                True,
                metadata={"delta.invariants": '{"expression":{"expression":"bonus >= 10"}}'},
            ),
        ]
    )
    with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
        (
            spark.createDataFrame([(200, 3)], schema=merge_inv_schema)
            .write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .save(str(df_inv_path))
        )
    (
        spark.createDataFrame([(200, 20)], schema=merge_inv_schema)
        .write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .save(str(df_inv_path))
    )
    assert [(r.val, r.bonus) for r in spark.read.format("delta").load(str(df_inv_path)).orderBy("val").collect()] == [
        (150, None),
        (200, 20),
    ]

    bad_df_inv_schema = StructType(
        [StructField("val", IntegerType(), True, metadata={"delta.invariants": "not-valid-json"})]
    )
    with pytest.raises(Exception, match="DELTA_UNRECOGNIZED_INVARIANT"):
        spark.createDataFrame([(1,)], schema=bad_df_inv_schema).write.format("delta").save(
            str(tmp_path / "bad_df_inv_tbl")
        )

    # Nested `STRUCT<x: INT NOT NULL>` field `delta.invariants` is enforced across INSERT, UPDATE, and MERGE.
    nested_inv_path = tmp_path / "nested_invariants_tbl"
    nested_inv_schema = StructType(
        [
            StructField("id", IntegerType(), False),
            StructField(
                "s",
                StructType(
                    [
                        StructField(
                            "x",
                            IntegerType(),
                            False,
                            metadata={"delta.invariants": '{"expression":{"expression":"s.x > 10"}}'},
                        )
                    ]
                ),
                True,
            ),
        ]
    )
    spark.createDataFrame([(1, Row(x=15))], schema=nested_inv_schema).write.format("delta").save(str(nested_inv_path))
    with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
        spark.sql(f"INSERT INTO delta.`{nested_inv_path}` VALUES (2, named_struct('x', 5))")  # noqa: S608
    with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
        spark.sql(f"UPDATE delta.`{nested_inv_path}` SET s = named_struct('x', 3) WHERE id = 1")  # noqa: S608
    with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
        spark.sql(
            f"""
            MERGE INTO delta.`{nested_inv_path}` AS t
            USING (SELECT 1 AS id, named_struct('x', 2) AS s) AS src
            ON t.id = src.id
            WHEN MATCHED THEN UPDATE SET s = src.s
            """
        )

    # Malformed nested struct `delta.invariants` also fails with `DELTA_UNRECOGNIZED_INVARIANT`.
    bad_nested_inv_path = tmp_path / "bad_nested_inv_tbl"
    bad_nested_schema = StructType(
        [
            StructField(
                "s",
                StructType([StructField("x", IntegerType(), True, metadata={"delta.invariants": "not-valid-json"})]),
                True,
            )
        ]
    )
    with pytest.raises(Exception, match="DELTA_UNRECOGNIZED_INVARIANT"):
        spark.createDataFrame([(Row(x=1),)], schema=bad_nested_schema).write.format("delta").save(
            str(bad_nested_inv_path)
        )
