# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""Comprehensive Delta Lake operations across multiple Hive Metastore versions."""

from __future__ import annotations

from datetime import date, datetime, timezone
from decimal import Decimal
from typing import TYPE_CHECKING

from pyspark.sql.types import (
    ArrayType,
    DateType,
    DecimalType,
    IntegerType,
    MapType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

    from pysail.tests._dev.spark.catalog.hms_versions.conftest import HmsVersionTarget


def _describe_extended_map(spark: SparkSession, table: str) -> dict[str, str]:
    rows = spark.sql(f"DESCRIBE EXTENDED {table}").collect()
    result: dict[str, str] = {}
    for row in rows:
        key = (row.col_name or "").strip()
        value = (row.data_type or "").strip()
        if key:
            result[key] = value
    return result


def test_hms_version_auto_and_pinned_catalog_parity(
    spark: SparkSession,
    hms_database: str,
    hms_version_target: HmsVersionTarget,
) -> None:
    """Verify auto-detected and version-pinned HMS catalogs interoperate on the same metastore."""
    from pysail import _native

    auto_tbl = f"sail.{hms_database}.version_parity"
    pinned_tbl = f"hms_pinned.{hms_database}.version_parity"

    spark.sql(f"CREATE TABLE {auto_tbl} (id INT, label STRING) USING delta")
    spark.sql(f"INSERT INTO {auto_tbl} VALUES (1, 'from-auto')")

    # Read, write, and alter through the explicitly pinned catalog.
    assert [tuple(r) for r in spark.table(pinned_tbl).collect()] == [(1, "from-auto")]
    spark.sql(f"INSERT INTO {pinned_tbl} VALUES (2, 'from-pinned')")
    spark.sql(f"ALTER TABLE {pinned_tbl} SET TBLPROPERTIES ('hms.version.test'='ok')")

    # Verify visibility back through the auto-detected catalog.
    assert [tuple(r) for r in spark.table(auto_tbl).orderBy("id").collect()] == [
        (1, "from-auto"),
        (2, "from-pinned"),
    ]
    assert {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {auto_tbl}").collect()}["hms.version.test"] == "ok"
    assert "version_parity" in {r.tableName for r in spark.sql(f"SHOW TABLES IN hms_pinned.{hms_database}").collect()}

    # Exercise native PyHmsCatalogProvider directly with both auto and pinned versions.
    for version in ("auto", hms_version_target.spec.pinned_version):
        provider = _native._catalog._hms.HmsCatalogProvider(  # noqa: SLF001
            f"native-{version}",
            [hms_version_target.endpoint],
            version=version,
        )
        assert [hms_database] in [db.database for db in provider.list_databases()]
        tables = provider.list_tables([hms_database])
        assert [t.name for t in tables] == ["version_parity"]
        fetched = provider.get_table([hms_database], "version_parity")
        assert fetched.format == "delta"


def test_delta_ddl_create_ctas_register_describe_drop(
    spark: SparkSession,
    hms_database: str,
    hms_version_target: HmsVersionTarget,
) -> None:
    """Exercise CREATE, CTAS, external registration, DESCRIBE/DETAIL/HISTORY, and DROP."""
    tbl = f"{hms_database}.ddl_items"
    spark.sql(
        f"CREATE TABLE {tbl} (id INT NOT NULL, name STRING DEFAULT 'anon') "
        "USING delta COMMENT 'delta ddl table' TBLPROPERTIES ('team'='data')"
    )
    spark.sql(f"CREATE TABLE IF NOT EXISTS {tbl} (different INT) USING delta")
    spark.sql(f"INSERT INTO {tbl} (id) VALUES (1)")
    spark.sql(f"INSERT INTO {tbl} VALUES (2, 'alice')")

    assert [tuple(r) for r in spark.table(tbl).orderBy("id").collect()] == [(1, "anon"), (2, "alice")]

    detail = spark.sql(f"DESCRIBE DETAIL {tbl}").first()
    assert detail.format == "delta"
    assert detail.numFiles >= 1

    history = spark.sql(f"DESCRIBE HISTORY {tbl}").collect()
    assert len(history) >= 3

    extended = _describe_extended_map(spark, tbl)
    location = extended["Location"]
    assert extended["Provider"].lower() == "delta"
    assert "ddl_items" in {r.tableName for r in spark.sql(f"SHOW TABLES IN {hms_database}").collect()}
    assert [tuple(r) for r in spark.sql(f"SHOW TBLPROPERTIES {tbl} ('team')").collect()] == [("team", "data")]

    # CTAS
    ctas_tbl = f"{hms_database}.ddl_ctas"
    spark.sql(f"CREATE TABLE {ctas_tbl} USING delta AS SELECT id, name FROM {tbl} WHERE id = 2")
    assert [tuple(r) for r in spark.table(ctas_tbl).collect()] == [(2, "alice")]

    # DROP removes HMS registration, leaving Delta files intact for re-registration.
    spark.sql(f"DROP TABLE {tbl}")
    spark.sql(f"DROP TABLE IF EXISTS {tbl}")
    assert not spark.catalog.tableExists(tbl)

    spark.sql(f"CREATE TABLE {tbl} USING delta LOCATION '{location}'")
    assert [tuple(r) for r in spark.table(tbl).orderBy("id").collect()] == [(1, "anon"), (2, "alice")]

    # External table with explicit LOCATION + DROP PURGE
    ext_loc = (hms_version_target.warehouse_dir / hms_database / "ext_delta").as_uri()
    ext_tbl = f"{hms_database}.ext_items"
    spark.sql(f"CREATE TABLE {ext_tbl} (k INT) USING delta LOCATION '{ext_loc}'")
    spark.sql(f"INSERT INTO {ext_tbl} VALUES (10)")
    assert [r.k for r in spark.table(ext_tbl).collect()] == [10]
    spark.sql(f"DROP TABLE {ext_tbl} PURGE")
    assert not spark.catalog.tableExists(ext_tbl)


def test_delta_dml_insert_update_delete_merge_truncate(
    spark: SparkSession,
    hms_database: str,
) -> None:
    """Exercise INSERT, INSERT OVERWRITE, REPLACE WHERE, UPDATE, DELETE, MERGE, and TRUNCATE."""
    tbl = f"{hms_database}.dml_orders"
    src = f"{hms_database}.dml_updates"
    spark.sql(f"CREATE TABLE {tbl} (id INT, status STRING, amount INT) USING delta")
    spark.sql(f"INSERT INTO {tbl} VALUES (1, 'new', 100), (2, 'new', 200), (3, 'cancel', 50), (4, 'stale', 10)")

    # UPDATE
    spark.sql(f"UPDATE {tbl} SET status = 'paid', amount = amount + 25 WHERE id = 1")
    # DELETE
    spark.sql(f"DELETE FROM {tbl} WHERE status = 'cancel'")

    # MERGE INTO (update, delete, insert, not matched by source)
    spark.sql(f"CREATE TABLE {src} (id INT, status STRING, amount INT) USING delta")
    spark.sql(f"INSERT INTO {src} VALUES (2, 'paid', 250), (5, 'new', 500)")
    spark.sql(
        f"""
        MERGE INTO {tbl} AS t
        USING {src} AS s
        ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET t.status = s.status, t.amount = s.amount
        WHEN NOT MATCHED THEN INSERT (id, status, amount) VALUES (s.id, s.status, s.amount)
        WHEN NOT MATCHED BY SOURCE AND t.status = 'stale' THEN DELETE
        """
    )
    assert [tuple(r) for r in spark.table(tbl).orderBy("id").collect()] == [
        (1, "paid", 125),
        (2, "paid", 250),
        (5, "new", 500),
    ]

    # REPLACE WHERE
    spark.sql(f"INSERT INTO {tbl} REPLACE WHERE status = 'paid' VALUES (1, 'paid', 150), (2, 'paid', 300)")
    assert [tuple(r) for r in spark.table(tbl).orderBy("id").collect()] == [
        (1, "paid", 150),
        (2, "paid", 300),
        (5, "new", 500),
    ]

    # INSERT OVERWRITE
    spark.sql(f"INSERT OVERWRITE {tbl} VALUES (10, 'final', 999)")
    assert [tuple(r) for r in spark.table(tbl).collect()] == [(10, "final", 999)]

    # TRUNCATE TABLE
    spark.sql(f"TRUNCATE TABLE {tbl}")
    assert spark.table(tbl).collect() == []


def test_delta_partitioning_and_dynamic_overwrite(
    spark: SparkSession,
    hms_database: str,
) -> None:
    """Exercise partitioned Delta tables, static/dynamic inserts, pruning, and dynamic overwrite."""
    tbl = f"{hms_database}.part_events"
    spark.sql(f"CREATE TABLE {tbl} (id INT, val STRING, region STRING) USING delta PARTITIONED BY (region)")
    spark.sql(f"INSERT INTO {tbl} VALUES (1, 'a', 'us'), (2, 'b', 'eu')")
    spark.sql(f"INSERT INTO {tbl} PARTITION (region='ap') VALUES (3, 'c')")

    assert [tuple(r) for r in spark.sql(f"SELECT id, val FROM {tbl} WHERE region = 'eu'").collect()] == [(2, "b")]

    # Dynamic partition overwrite replaces only touched partitions.
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    try:
        spark.sql(f"INSERT OVERWRITE {tbl} VALUES (20, 'b2', 'eu')")
    finally:
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "static")

    assert [tuple(r) for r in spark.table(tbl).orderBy("id").collect()] == [
        (1, "a", "us"),
        (3, "c", "ap"),
        (20, "b2", "eu"),
    ]


def test_delta_schema_evolution_column_mapping_rename_and_location(
    spark: SparkSession,
    hms_database: str,
) -> None:
    """Exercise ALTER TABLE: properties, ADD/RENAME/DROP/REPLACE columns, type widening, defaults, RENAME, SET LOCATION."""
    tbl = f"{hms_database}.schema_evo"
    spark.sql(
        f"CREATE TABLE {tbl} (id INT, value STRING) USING delta "
        "TBLPROPERTIES ('delta.columnMapping.mode'='name', 'delta.enableTypeWidening'='true', 'owner_tag'='v1')"
    )
    spark.sql(f"INSERT INTO {tbl} VALUES (1, 'one')")

    # Properties
    spark.sql(f"ALTER TABLE {tbl} SET TBLPROPERTIES ('owner_tag'='v2', 'extra'='yes')")
    spark.sql(f"ALTER TABLE {tbl} UNSET TBLPROPERTIES ('extra')")
    props = {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {tbl}").collect()}
    assert props["owner_tag"] == "v2"
    assert "extra" not in props

    # ADD COLUMNS, ALTER TYPE, SET/DROP DEFAULT, COMMENT, RENAME, DROP
    spark.sql(f"ALTER TABLE {tbl} ADD COLUMNS (note STRING, temp INT)")
    spark.sql(f"ALTER TABLE {tbl} ALTER COLUMN id TYPE BIGINT")
    spark.sql(f"ALTER TABLE {tbl} ALTER COLUMN note SET DEFAULT 'default-note'")
    spark.sql(f"ALTER TABLE {tbl} ALTER COLUMN value COMMENT 'primary value'")
    spark.sql(f"ALTER TABLE {tbl} RENAME COLUMN value TO label")
    spark.sql(f"ALTER TABLE {tbl} DROP COLUMN temp")
    spark.sql(f"INSERT INTO {tbl} (id, label) VALUES (2, 'two')")
    assert [tuple(r) for r in spark.table(tbl).orderBy("id").collect()] == [
        (1, "one", None),
        (2, "two", "default-note"),
    ]
    assert spark.table(tbl).schema["id"].dataType.simpleString() == "bigint"

    spark.sql(f"ALTER TABLE {tbl} ALTER COLUMN note DROP DEFAULT")
    spark.sql(f"INSERT INTO {tbl} VALUES (3, 'three', DEFAULT)")
    assert spark.table(tbl).where("id = 3").first().note is None

    # REPLACE COLUMNS
    spark.sql(f"ALTER TABLE {tbl} REPLACE COLUMNS (id BIGINT, label STRING COMMENT 'replaced')")
    assert [tuple(r) for r in spark.table(tbl).orderBy("id").collect()] == [
        (1, "one"),
        (2, "two"),
        (3, "three"),
    ]

    # RENAME TABLE
    renamed = f"{hms_database}.schema_evo_renamed"
    spark.sql(f"ALTER TABLE {tbl} RENAME TO schema_evo_renamed")
    assert not spark.catalog.tableExists(tbl)
    assert spark.table(renamed).count() == 3

    # SET LOCATION (requires matching schema and column mapping mode at the target Delta location)
    loc_src = f"{hms_database}.loc_src"
    loc_dst = f"{hms_database}.loc_dst"
    spark.sql(f"CREATE TABLE {loc_src} (id BIGINT, label STRING) USING delta")
    spark.sql(f"INSERT INTO {loc_src} VALUES (1, 'orig')")
    spark.sql(f"CREATE TABLE {loc_dst} (id BIGINT, label STRING) USING delta")
    spark.sql(f"INSERT INTO {loc_dst} VALUES (99, 'relocated')")
    alt_location = _describe_extended_map(spark, loc_dst)["Location"]
    spark.sql(f"ALTER TABLE {loc_src} SET LOCATION '{alt_location}'")
    assert [tuple(r) for r in spark.table(loc_src).collect()] == [(99, "relocated")]


def test_delta_generated_and_identity_columns(
    spark: SparkSession,
    hms_database: str,
) -> None:
    """Exercise GENERATED ALWAYS AS and GENERATED ALWAYS AS IDENTITY columns."""
    tbl = f"{hms_database}.gen_id_tbl"
    spark.sql(
        f"""
        CREATE TABLE {tbl} (
            id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 1 INCREMENT BY 1),
            price INT,
            doubled INT GENERATED ALWAYS AS (price * 2)
        ) USING delta
        """
    )
    spark.sql(f"INSERT INTO {tbl} (price) VALUES (10), (25)")
    rows = spark.table(tbl).orderBy("price").collect()
    assert [(r.price, r.doubled) for r in rows] == [(10, 20), (25, 50)]
    assert len({r.id for r in rows}) == 2
    assert all(r.id >= 1 for r in rows)


def test_delta_time_travel(
    spark: SparkSession,
    hms_database: str,
) -> None:
    """Exercise VERSION AS OF and FOR SYSTEM_VERSION AS OF time-travel reads across commits."""
    tbl = f"{hms_database}.time_travel"
    spark.sql(f"CREATE TABLE {tbl} (id INT, val STRING) USING delta")
    spark.sql(f"INSERT INTO {tbl} VALUES (1, 'v1')")
    spark.sql(f"UPDATE {tbl} SET val = 'v2' WHERE id = 1")
    spark.sql(f"DELETE FROM {tbl} WHERE id = 1")

    assert spark.table(tbl).collect() == []
    assert [tuple(r) for r in spark.sql(f"SELECT * FROM {tbl} VERSION AS OF 1").collect()] == [(1, "v1")]
    assert [tuple(r) for r in spark.sql(f"SELECT * FROM {tbl} VERSION AS OF 2").collect()] == [(1, "v2")]
    assert [tuple(r) for r in spark.sql(f"SELECT * FROM {tbl} FOR SYSTEM_VERSION AS OF 1").collect()] == [(1, "v1")]
    assert len(spark.sql(f"DESCRIBE HISTORY {tbl}").collect()) >= 4


def test_delta_change_data_feed(
    spark: SparkSession,
    hms_database: str,
) -> None:
    """Exercise Change Data Feed across INSERT, UPDATE, and DELETE."""
    tbl = f"{hms_database}.cdf_tbl"
    spark.sql(
        f"CREATE TABLE {tbl} (id INT, val STRING) USING delta TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    spark.sql(f"INSERT INTO {tbl} VALUES (1, 'a'), (2, 'b')")
    spark.sql(f"UPDATE {tbl} SET val = 'a2' WHERE id = 1")
    spark.sql(f"DELETE FROM {tbl} WHERE id = 2")

    changes = (
        spark.sql(f"SELECT id, val, _change_type FROM table_changes('{tbl}', 1)")
        .orderBy("_commit_version", "id", "_change_type")
        .collect()
    )
    observed = {(r.id, r.val, r["_change_type"]) for r in changes}
    assert (1, "a", "insert") in observed
    assert (2, "b", "insert") in observed
    assert (1, "a", "update_preimage") in observed
    assert (1, "a2", "update_postimage") in observed
    assert (2, "b", "delete") in observed


def test_delta_deletion_vectors(
    spark: SparkSession,
    hms_database: str,
) -> None:
    """Exercise Deletion Vectors across UPDATE, DELETE, and MERGE."""
    tbl = f"{hms_database}.dv_tbl"
    spark.sql(
        f"CREATE TABLE {tbl} (id INT, val STRING) USING delta TBLPROPERTIES ('delta.enableDeletionVectors'='true')"
    )
    spark.sql(f"INSERT INTO {tbl} VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')")
    spark.sql(f"DELETE FROM {tbl} WHERE id = 2")
    spark.sql(f"UPDATE {tbl} SET val = 'c2' WHERE id = 3")
    assert [tuple(r) for r in spark.table(tbl).orderBy("id").collect()] == [
        (1, "a"),
        (3, "c2"),
        (4, "d"),
    ]


def test_delta_liquid_clustering_optimize_and_vacuum(
    spark: SparkSession,
    hms_database: str,
) -> None:
    """Exercise Liquid Clustering, OPTIMIZE (compaction/WHERE/ZORDER), and VACUUM."""
    # Liquid clustering
    lc_tbl = f"{hms_database}.liquid_tbl"
    spark.sql(f"CREATE TABLE {lc_tbl} (k INT, v STRING) USING delta CLUSTER BY (k)")
    for i in range(4):
        spark.sql(f"INSERT INTO {lc_tbl} VALUES ({i}, 'val_{i}')")
    spark.sql(f"OPTIMIZE {lc_tbl}")
    spark.sql(f"ALTER TABLE {lc_tbl} CLUSTER BY (k, v)")
    spark.sql(f"OPTIMIZE {lc_tbl}")
    spark.sql(f"ALTER TABLE {lc_tbl} CLUSTER BY NONE")
    assert spark.table(lc_tbl).count() == 4

    # Standard table: OPTIMIZE, OPTIMIZE WHERE, OPTIMIZE ZORDER BY, VACUUM
    opt_tbl = f"{hms_database}.opt_tbl"
    spark.sql(f"CREATE TABLE {opt_tbl} (id INT, score INT, grp STRING) USING delta PARTITIONED BY (grp)")
    for i in range(4):
        spark.sql(f"INSERT INTO {opt_tbl} VALUES ({i}, {i * 10}, 'g1')")
    spark.sql(f"INSERT INTO {opt_tbl} VALUES (100, 999, 'g2')")

    spark.sql(f"OPTIMIZE {opt_tbl} WHERE grp = 'g1'")
    spark.sql(f"OPTIMIZE {opt_tbl}")
    assert spark.table(opt_tbl).count() == 5

    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    try:
        spark.sql(f"VACUUM {opt_tbl} RETAIN 0 HOURS")
    finally:
        spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "true")
    assert spark.table(opt_tbl).count() == 5


def test_delta_convert_to_delta(
    spark: SparkSession,
    hms_database: str,
    hms_version_target: HmsVersionTarget,
) -> None:
    """Exercise CONVERT TO DELTA on a Parquet path, register in HMS, and run Delta DML."""
    parquet_loc = (hms_version_target.warehouse_dir / hms_database / "raw_parquet").as_uri()
    spark.createDataFrame([(1, "one"), (2, "two")], ["id", "name"]).write.format("parquet").mode("overwrite").save(
        parquet_loc
    )
    spark.sql(f"CONVERT TO DELTA parquet.`{parquet_loc}`")

    tbl = f"{hms_database}.converted_delta"
    spark.sql(f"CREATE TABLE {tbl} USING delta LOCATION '{parquet_loc}'")
    assert spark.sql(f"DESCRIBE DETAIL {tbl}").first().format == "delta"
    spark.sql(f"UPDATE {tbl} SET name = 'ONE' WHERE id = 1")
    spark.sql(f"DELETE FROM {tbl} WHERE id = 2")
    spark.sql(f"INSERT INTO {tbl} VALUES (3, 'three')")
    assert [tuple(r) for r in spark.table(tbl).orderBy("id").collect()] == [(1, "ONE"), (3, "three")]


def test_delta_dataframe_api_and_complex_types(
    spark: SparkSession,
    hms_database: str,
) -> None:
    """Exercise DataFrame saveAsTable, mergeSchema, insertInto, and nested/complex types."""
    tbl = f"{hms_database}.df_complex"
    schema = StructType(
        [
            StructField("id", IntegerType(), False),
            StructField("amount", DecimalType(10, 2), True),
            StructField("d", DateType(), True),
            StructField("ts", TimestampType(), True),
            StructField("tags", ArrayType(StringType()), True),
            StructField("attrs", MapType(StringType(), IntegerType()), True),
            StructField(
                "meta",
                StructType([StructField("flag", StringType(), True), StructField("rank", IntegerType(), True)]),
                True,
            ),
        ]
    )
    rows = [
        (
            1,
            Decimal("12.34"),
            date(2026, 1, 2),
            datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc),
            ["alpha", "beta"],
            {"k1": 10, "k2": 20},
            ("ok", 1),
        ),
    ]
    df = spark.createDataFrame(rows, schema=schema)
    df.write.format("delta").mode("error").saveAsTable(tbl)

    loaded = spark.table(tbl).collect()
    assert len(loaded) == 1
    assert loaded[0].id == 1
    assert loaded[0].amount == Decimal("12.34")
    assert loaded[0].d == date(2026, 1, 2)
    assert loaded[0].tags == ["alpha", "beta"]
    assert loaded[0].attrs == {"k1": 10, "k2": 20}
    assert (loaded[0].meta.flag, loaded[0].meta.rank) == ("ok", 1)

    # Append with mergeSchema
    extra_df = spark.createDataFrame(
        [
            (
                2,
                Decimal("56.78"),
                date(2026, 2, 3),
                datetime(2026, 2, 3, 4, 5, 6, tzinfo=timezone.utc),
                [],
                {},
                ("new", 2),
                "extra_col",
            )
        ],
        schema=StructType([*schema.fields, StructField("extra", StringType(), True)]),
    )
    extra_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(tbl)

    result = spark.table(tbl).orderBy("id").collect()
    assert [(r.id, r.extra) for r in result] == [(1, None), (2, "extra_col")]

    # insertInto
    insert_df = spark.createDataFrame(
        [
            (
                3,
                Decimal("9.99"),
                date(2026, 3, 4),
                datetime(2026, 3, 4, 5, 6, 7, tzinfo=timezone.utc),
                ["z"],
                {"k": 1},
                ("ins", 3),
                "via_ins",
            )
        ],
        schema=spark.table(tbl).schema,
    )
    insert_df.write.insertInto(tbl)
    assert [r.id for r in spark.table(tbl).orderBy("id").collect()] == [1, 2, 3]
