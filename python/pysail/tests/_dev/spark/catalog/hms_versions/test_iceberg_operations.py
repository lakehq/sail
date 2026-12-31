# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""Comprehensive Iceberg operations across multiple Hive Metastore versions."""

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


def test_iceberg_hms_version_auto_and_pinned_parity(
    spark: SparkSession,
    hms_database: str,
    hms_version_target: HmsVersionTarget,
) -> None:
    """Verify auto-detected and version-pinned HMS catalogs interoperate on Iceberg tables."""
    from pysail import _native

    auto_tbl = f"sail.{hms_database}.iceberg_parity"
    pinned_tbl = f"hms_pinned.{hms_database}.iceberg_parity"

    spark.sql(f"CREATE TABLE {auto_tbl} (id INT, label STRING) USING iceberg")
    spark.sql(f"INSERT INTO {auto_tbl} VALUES (1, 'from-auto')")

    assert [tuple(r) for r in spark.table(pinned_tbl).collect()] == [(1, "from-auto")]
    spark.sql(f"INSERT INTO {pinned_tbl} VALUES (2, 'from-pinned')")
    spark.sql(f"ALTER TABLE {pinned_tbl} SET TBLPROPERTIES ('hms.iceberg.version.test'='ok')")

    assert [tuple(r) for r in spark.table(auto_tbl).orderBy("id").collect()] == [
        (1, "from-auto"),
        (2, "from-pinned"),
    ]
    props = {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {auto_tbl}").collect()}
    assert props["hms.iceberg.version.test"] == "ok"
    assert "iceberg_parity" in {r.tableName for r in spark.sql(f"SHOW TABLES IN hms_pinned.{hms_database}").collect()}

    for version in ("auto", hms_version_target.spec.pinned_version):
        provider = _native._catalog._hms.HmsCatalogProvider(  # noqa: SLF001
            f"native-iceberg-{version}",
            [hms_version_target.endpoint],
            version=version,
        )
        fetched = provider.get_table([hms_database], "iceberg_parity")
        assert fetched.format == "iceberg"


def test_iceberg_ddl_create_ctas_replace_and_drop(
    spark: SparkSession,
    hms_database: str,
) -> None:
    """Exercise CREATE, IF NOT EXISTS, CTAS, CREATE OR REPLACE, DESCRIBE, and DROP for Iceberg."""
    tbl = f"{hms_database}.iceberg_ddl"
    spark.sql(
        f"CREATE TABLE {tbl} (id INT NOT NULL, name STRING) "
        "USING iceberg COMMENT 'iceberg ddl table' TBLPROPERTIES ('format-version'='3', 'team'='lakehouse')"
    )
    spark.sql(f"CREATE TABLE IF NOT EXISTS {tbl} (different INT) USING iceberg")
    spark.sql(f"INSERT INTO {tbl} VALUES (1, 'alice'), (2, 'bob')")
    assert [tuple(r) for r in spark.table(tbl).orderBy("id").collect()] == [(1, "alice"), (2, "bob")]

    extended = _describe_extended_map(spark, tbl)
    assert extended["Provider"].lower() == "iceberg"
    assert [tuple(r) for r in spark.sql(f"SHOW TBLPROPERTIES {tbl} ('team')").collect()] == [("team", "lakehouse")]

    # CTAS
    ctas_tbl = f"{hms_database}.iceberg_ctas"
    spark.sql(f"CREATE TABLE {ctas_tbl} USING iceberg AS SELECT id, name FROM {tbl} WHERE id = 2")
    assert [tuple(r) for r in spark.table(ctas_tbl).collect()] == [(2, "bob")]

    # CREATE OR REPLACE TABLE (exercises HMS atomic locked replacement + metadata CAS)
    spark.sql(f"CREATE OR REPLACE TABLE {tbl} (id BIGINT, label STRING) USING iceberg")
    spark.sql(f"INSERT INTO {tbl} VALUES (10, 'replaced')")
    assert [tuple(r) for r in spark.table(tbl).collect()] == [(10, "replaced")]

    # CREATE OR REPLACE TABLE AS SELECT
    spark.sql(f"CREATE OR REPLACE TABLE {ctas_tbl} USING iceberg AS SELECT 99 AS id, 'new' AS label")
    assert [tuple(r) for r in spark.table(ctas_tbl).collect()] == [(99, "new")]

    spark.sql(f"DROP TABLE {tbl}")
    spark.sql(f"DROP TABLE IF EXISTS {tbl}")
    assert not spark.catalog.tableExists(tbl)


def test_iceberg_dml_insert_update_delete_merge_overwrite(
    spark: SparkSession,
    hms_database: str,
) -> None:
    """Exercise Iceberg DML (CoW and MoR) with HMS lock-coordinated catalog commits."""
    for mode in ("copy-on-write", "merge-on-read"):
        suffix = "cow" if mode == "copy-on-write" else "mor"
        tbl = f"{hms_database}.iceberg_dml_{suffix}"
        src = f"{hms_database}.iceberg_src_{suffix}"
        spark.sql(
            f"CREATE TABLE {tbl} (id INT, status STRING, amount INT) USING iceberg "
            f"TBLPROPERTIES ('format-version'='2', 'write.update.mode'='{mode}', "
            f"'write.delete.mode'='{mode}', 'write.merge.mode'='{mode}')"
        )
        spark.sql(f"INSERT INTO {tbl} VALUES (1, 'new', 100), (2, 'new', 200), (3, 'cancel', 50), (4, 'stale', 10)")

        spark.sql(f"UPDATE {tbl} SET status = 'paid', amount = amount + 25 WHERE id = 1")
        spark.sql(f"DELETE FROM {tbl} WHERE status = 'cancel'")

        spark.sql(f"CREATE TABLE {src} (id INT, status STRING, amount INT) USING iceberg")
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

        spark.sql(f"INSERT OVERWRITE {tbl} VALUES (10, 'final', 999)")
        assert [tuple(r) for r in spark.table(tbl).collect()] == [(10, "final", 999)]


def test_iceberg_partition_transforms_and_evolution(
    spark: SparkSession,
    hms_database: str,
) -> None:
    """Exercise Iceberg partition transforms (bucket, identity) and partition spec evolution."""
    tbl = f"{hms_database}.iceberg_parts"
    spark.sql(
        f"CREATE TABLE {tbl} (id INT, val STRING, region STRING) USING iceberg "
        "PARTITIONED BY (region) TBLPROPERTIES ('format-version'='2')"
    )
    spark.sql(f"INSERT INTO {tbl} VALUES (1, 'a', 'us'), (2, 'b', 'eu')")
    spark.sql(f"ALTER TABLE {tbl} ADD PARTITION FIELD bucket(4, id) AS id_bucket")
    spark.sql(f"INSERT INTO {tbl} VALUES (3, 'c', 'ap')")
    spark.sql(f"UPDATE {tbl} SET val = 'b2' WHERE id = 2")
    assert [tuple(r) for r in spark.table(tbl).orderBy("id").collect()] == [
        (1, "a", "us"),
        (2, "b2", "eu"),
        (3, "c", "ap"),
    ]

    spark.sql(f"ALTER TABLE {tbl} DROP PARTITION FIELD id_bucket")
    spark.sql(f"INSERT INTO {tbl} VALUES (4, 'd', 'us')")
    assert spark.table(tbl).count() == 4


def test_iceberg_schema_evolution_defaults_and_rename(
    spark: SparkSession,
    hms_database: str,
) -> None:
    """Exercise Iceberg schema evolution, v3 defaults, identifier fields, write order, and rename."""
    tbl = f"{hms_database}.iceberg_schema"
    spark.sql(
        f"CREATE TABLE {tbl} (id INT NOT NULL, value STRING) USING iceberg "
        "TBLPROPERTIES ('format-version'='3', 'owner_tag'='v1')"
    )
    spark.sql(f"INSERT INTO {tbl} VALUES (1, 'one')")

    # Properties
    spark.sql(f"ALTER TABLE {tbl} SET TBLPROPERTIES ('owner_tag'='v2', 'extra'='yes')")
    spark.sql(f"ALTER TABLE {tbl} UNSET TBLPROPERTIES ('extra')")
    props = {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {tbl}").collect()}
    assert props["owner_tag"] == "v2"
    assert "extra" not in props

    # Column DDL + v3 defaults + identifier fields + write order
    spark.sql(f"ALTER TABLE {tbl} ADD COLUMNS (note STRING, temp INT)")
    spark.sql(f"ALTER TABLE {tbl} ALTER COLUMN id TYPE BIGINT")
    spark.sql(f"ALTER TABLE {tbl} ALTER COLUMN note SET DEFAULT 'fallback'")
    spark.sql(f"ALTER TABLE {tbl} ALTER COLUMN value COMMENT 'primary value'")
    spark.sql(f"ALTER TABLE {tbl} RENAME COLUMN value TO label")
    spark.sql(f"ALTER TABLE {tbl} DROP COLUMN temp")
    spark.sql(f"ALTER TABLE {tbl} SET IDENTIFIER FIELDS id")
    spark.sql(f"ALTER TABLE {tbl} WRITE ORDERED BY id DESC NULLS LAST")
    spark.sql(f"INSERT INTO {tbl} (id, label) VALUES (2, 'two')")
    assert [tuple(r) for r in spark.table(tbl).orderBy("id").collect()] == [
        (1, "one", None),
        (2, "two", "fallback"),
    ]
    assert spark.table(tbl).schema["id"].dataType.simpleString() == "bigint"

    spark.sql(f"ALTER TABLE {tbl} ALTER COLUMN note DROP DEFAULT")
    spark.sql(f"ALTER TABLE {tbl} DROP IDENTIFIER FIELDS id")
    spark.sql(f"ALTER TABLE {tbl} WRITE UNORDERED")
    spark.sql(f"INSERT INTO {tbl} VALUES (3, 'three', DEFAULT)")
    assert spark.table(tbl).where("id = 3").first().note is None

    # RENAME TABLE
    renamed = f"{hms_database}.iceberg_schema_renamed"
    spark.sql(f"ALTER TABLE {tbl} RENAME TO iceberg_schema_renamed")
    assert not spark.catalog.tableExists(tbl)
    assert [tuple(r) for r in spark.table(renamed).orderBy("id").collect()] == [
        (1, "one", None),
        (2, "two", "fallback"),
        (3, "three", None),
    ]


def test_iceberg_time_travel_and_branches_tags(
    spark: SparkSession,
    hms_database: str,
) -> None:
    """Exercise Iceberg branch/tag DDL and VERSION AS OF time-travel reads."""
    tbl = f"{hms_database}.iceberg_refs"
    spark.sql(f"CREATE TABLE {tbl} (id INT, val STRING) USING iceberg")
    spark.sql(f"INSERT INTO {tbl} VALUES (1, 'v1')")
    spark.sql(f"ALTER TABLE {tbl} CREATE TAG release_v1")
    spark.sql(f"ALTER TABLE {tbl} CREATE BRANCH dev_branch")

    spark.sql(f"UPDATE {tbl} SET val = 'v2' WHERE id = 1")
    assert [tuple(r) for r in spark.table(tbl).collect()] == [(1, "v2")]
    assert [tuple(r) for r in spark.sql(f"SELECT * FROM {tbl} VERSION AS OF 'release_v1'").collect()] == [(1, "v1")]
    assert [tuple(r) for r in spark.sql(f"SELECT * FROM {tbl} VERSION AS OF 'dev_branch'").collect()] == [(1, "v1")]

    spark.sql(f"ALTER TABLE {tbl} REPLACE TAG release_v1 RETAIN 2 HOURS")
    spark.sql(f"ALTER TABLE {tbl} REPLACE BRANCH dev_branch WITH SNAPSHOT RETENTION 2 SNAPSHOTS")
    assert [tuple(r) for r in spark.sql(f"SELECT * FROM {tbl} VERSION AS OF 'release_v1'").collect()] == [(1, "v2")]
    assert [tuple(r) for r in spark.sql(f"SELECT * FROM {tbl} VERSION AS OF 'dev_branch'").collect()] == [(1, "v2")]

    spark.sql(f"ALTER TABLE {tbl} DROP TAG release_v1")
    spark.sql(f"ALTER TABLE {tbl} DROP BRANCH dev_branch")


def test_iceberg_dataframe_api_and_complex_types(
    spark: SparkSession,
    hms_database: str,
) -> None:
    """Exercise Iceberg DataFrame saveAsTable/insertInto and nested/complex types."""
    tbl = f"{hms_database}.iceberg_complex"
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
    df.write.format("iceberg").mode("error").saveAsTable(tbl)

    loaded = spark.table(tbl).collect()
    assert len(loaded) == 1
    assert loaded[0].id == 1
    assert loaded[0].amount == Decimal("12.34")
    assert loaded[0].d == date(2026, 1, 2)
    assert loaded[0].tags == ["alpha", "beta"]
    assert loaded[0].attrs == {"k1": 10, "k2": 20}
    assert (loaded[0].meta.flag, loaded[0].meta.rank) == ("ok", 1)

    more_df = spark.createDataFrame(
        [
            (
                2,
                Decimal("56.78"),
                date(2026, 2, 3),
                datetime(2026, 2, 3, 4, 5, 6, tzinfo=timezone.utc),
                ["gamma"],
                {"k3": 30},
                ("ok", 2),
            )
        ],
        schema=schema,
    )
    more_df.write.insertInto(tbl)
    assert [r.id for r in spark.table(tbl).orderBy("id").collect()] == [1, 2]
