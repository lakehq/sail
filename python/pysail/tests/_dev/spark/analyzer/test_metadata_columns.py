# SPDX-License-Identifier: Apache-2.0

from datetime import datetime
from urllib.parse import urlparse
from urllib.request import url2pathname

import pyarrow.parquet as pq
import pytest
from pyiceberg.avro.file import AvroOutputFile
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.schema import Schema as IcebergSchema
from pyiceberg.typedef import Record
from pyiceberg.types import IntegerType, NestedField
from pyspark.sql import Row
from pyspark.sql import functions as f
from pyspark.sql.functions import udtf
from pyspark.sql.types import LongType

from pysail.testing.spark.utils.plan import normalize_plan_text
from pysail.testing.spark.utils.sql import escape_sql_identifier, escape_sql_string_literal

pytestmark = pytest.mark.spark(skip_if_jvm=True, reason="Requires Sail's lakehouse readers")


@pytest.fixture(params=["delta", "iceberg"])
def lake_table(spark, tmp_path, request):
    path = tmp_path / request.param
    location = escape_sql_string_literal(str(path))
    spark.sql(f"CREATE TABLE hidden_columns (id INT) USING {request.param} LOCATION '{location}'").collect()
    try:
        spark.sql("INSERT INTO hidden_columns VALUES (10), (20)").collect()
        yield request.param, path
    finally:
        spark.sql("DROP TABLE IF EXISTS hidden_columns").collect()


def test_metadata_visibility(spark, lake_table):
    # Spark 4.1.4 + Iceberg 1.11.0 and Spark 4.2.0 + Delta 4.4.1.
    fmt, path = lake_table
    table = f"{fmt}.`{escape_sql_identifier(str(path))}`"
    field = "_metadata.file_name" if fmt == "delta" else "_file"
    projection = spark.sql(
        f"SELECT t.*, t.{field.upper()} AS location FROM {table} t WHERE {field} IS NOT NULL ORDER BY id"  # noqa: S608
    )
    assert projection.columns == ["id", "location"]
    assert not projection.schema["location"].nullable
    rows = projection.collect()
    assert [row.id for row in rows] == [10, 20]
    assert all(row.location.endswith(".parquet") for row in rows)
    assert spark.sql(f"SELECT * FROM hidden_columns ORDER BY {field}").columns == ["id"]  # noqa: S608
    assert spark.table("hidden_columns").columns == ["id"]
    assert spark.sql(
        f"SELECT * FROM (SELECT {field} AS f FROM hidden_columns) q"  # noqa: S608
    ).columns == ["f"]
    assert spark.sql(
        f"SELECT a.{field} = b.{field} FROM hidden_columns a JOIN hidden_columns b ON a.id = b.id"  # noqa: S608
    ).collect() == [(True,), (True,)]
    with pytest.raises(Exception, match="ambiguous attribute"):
        spark.sql(f"SELECT {field} FROM hidden_columns a JOIN hidden_columns b ON a.id = b.id").collect()  # noqa: S608
    with pytest.raises(Exception, match="cannot resolve attribute"):
        spark.sql(f"WITH c AS (SELECT * FROM hidden_columns) SELECT {field} FROM c").collect()  # noqa: S608
    counts = spark.sql(
        f"SELECT id, count(*) OVER w AS n FROM hidden_columns WINDOW w AS (PARTITION BY {field}) ORDER BY id"  # noqa: S608
    ).collect()
    assert counts == [(row.id, sum(r.location == row.location for r in rows)) for row in rows]
    root = field.split(".")[0]
    assert spark.sql(
        f"SELECT {root} FROM hidden_columns a CROSS JOIN (SELECT 'user' AS {root}) b"  # noqa: S608
    ).collect() == [("user",), ("user",)]
    if fmt == "iceberg":
        with pytest.raises(Exception, match="cannot resolve attribute"):
            spark.sql("SELECT _pos FROM hidden_columns a(x)").collect()
        with pytest.raises(Exception, match="cannot resolve attribute"):
            spark.sql("SELECT _pos FROM (SELECT * FROM hidden_columns) q").collect()
    else:
        with pytest.raises(Exception, match="cannot resolve wildcard"):
            spark.sql("SELECT _metadata.* FROM hidden_columns").collect()
        for name in ["row_index", "row_id", "row_commit_version"]:
            with pytest.raises(Exception, match="cannot resolve attribute"):
                spark.sql(f"SELECT _metadata.{name} FROM hidden_columns").collect()  # noqa: S608
        assert spark.sql("SELECT x, a._metadata.file_name FROM hidden_columns a(x) ORDER BY x").collect() == rows
        assert spark.sql(
            "SELECT q._metadata.file_name FROM (SELECT id FROM hidden_columns) q ORDER BY id"
        ).collect() == [(r.location,) for r in rows]


def test_metadata_values(spark, lake_table):
    fmt, path = lake_table
    data = {}
    for file in path.rglob("*.parquet"):
        for pos, row_id in enumerate(pq.ParquetFile(file).read(columns=["id"]).column(0).to_pylist()):
            data[row_id] = file, pos
    assert sorted(data) == [10, 20]
    if fmt == "iceberg":
        rows = spark.sql("SELECT id, _file, _pos, _spec_id FROM hidden_columns ORDER BY id").collect()
        assert [(r.id, url2pathname(urlparse(r["_file"]).path), r["_pos"], r["_spec_id"]) for r in rows] == [
            (row_id, str(file), pos, 0) for row_id, (file, pos) in sorted(data.items())
        ]
        assert spark.sql("SELECT * FROM hidden_columns WHERE _pos = 0 ORDER BY id").collect() == [
            Row(id=row_id) for row_id, (_, pos) in sorted(data.items()) if pos == 0
        ]
    else:
        result = spark.sql("SELECT id, _metadata FROM hidden_columns ORDER BY id")
        assert result.schema["_metadata"].dataType.fieldNames() == [
            "file_path",
            "file_name",
            "file_size",
            "file_block_start",
            "file_block_length",
            "file_modification_time",
        ]
        rows = result.collect()
        assert [row.id for row in rows] == [10, 20]
        for row in rows:
            file, _ = data[row.id]
            metadata = row["_metadata"]
            assert url2pathname(urlparse(metadata.file_path).path) == str(file)
            assert metadata.file_name == file.name
            assert metadata.file_size == metadata.file_block_length == file.stat().st_size
            assert metadata.file_block_start == 0
            assert isinstance(metadata.file_modification_time, datetime)


def test_delta_row_tracking_metadata_visibility(spark, tmp_path):
    # Spark 4.3.0 + Delta 4.5.0 resolve these fields against the requested snapshot.
    path = tmp_path / "tracked"
    location = escape_sql_string_literal(str(path))
    spark.sql(
        f"CREATE TABLE tracked (id BIGINT, row_id BIGINT) USING delta LOCATION '{location}' "
        "TBLPROPERTIES ('delta.enableRowTracking' = 'true')"
    ).collect()
    try:
        spark.sql("INSERT INTO tracked VALUES (10, 100), (20, 200)").collect()
        frame = spark.table("tracked")
        assert frame.columns == ["id", "row_id"]
        assert frame.select("*").orderBy("id").collect() == [(10, 100), (20, 200)]
        result = spark.sql("SELECT t.row_id, t._metadata FROM tracked t ORDER BY id")
        fields = result.schema["_metadata"].dataType
        assert fields.fieldNames()[-2:] == ["row_id", "row_commit_version"]
        for name in ["row_id", "row_commit_version"]:
            assert fields[name].dataType == LongType()
            assert not fields[name].nullable
        rows = result.collect()
        assert [(r.row_id, r["_metadata"].row_id, r["_metadata"].row_commit_version) for r in rows] == [
            (100, 0, 1),
            (200, 1, 1),
        ]
        assert all(r["_metadata"].file_name.endswith(".parquet") for r in rows)
        assert spark.sql(
            "SELECT q.m.row_id FROM (SELECT _metadata AS m FROM tracked) q WHERE q.m.row_commit_version = 1 ORDER BY 1"
        ).collect() == [(0,), (1,)]

        spark.sql("ALTER TABLE tracked SET TBLPROPERTIES ('delta.enableRowTracking' = 'false')").collect()
        with pytest.raises(Exception, match="cannot resolve attribute"):
            spark.sql("SELECT _metadata.row_id FROM tracked").collect()
        assert spark.table("tracked").columns == ["id", "row_id"]
        old = spark.read.format("delta").option("versionAsOf", 1).load(str(path))
        assert old.select("_metadata.row_id", "_metadata.row_commit_version").orderBy("row_id").collect() == [
            (0, 1),
            (1, 1),
        ]
    finally:
        spark.sql("DROP TABLE IF EXISTS tracked").collect()


def test_metadata_collision(spark, tmp_path):
    path = escape_sql_string_literal(str(tmp_path / "data"))
    spark.sql(f"CREATE TABLE hidden_collision USING delta LOCATION '{path}' AS SELECT 'user' AS _metadata").collect()
    try:
        assert spark.sql("SELECT *, _metadata FROM hidden_collision").collect() == [("user", "user")]
        with pytest.raises(Exception, match="cannot resolve attribute"):
            spark.sql("SELECT _metadata.file_name FROM hidden_collision").collect()
    finally:
        spark.sql("DROP TABLE IF EXISTS hidden_collision").collect()


def test_metadata_projection(spark, lake_table, snapshot):
    fmt, _ = lake_table
    field = "_metadata.file_size" if fmt == "delta" else "_pos"
    plan = spark.sql(f"EXPLAIN EXTENDED SELECT {field} FROM hidden_columns").first()[0]  # noqa: S608
    assert snapshot == normalize_plan_text(plan)
    if fmt == "delta":
        nested = spark.sql(
            "EXPLAIN EXTENDED SELECT q.m.file_size FROM (SELECT _metadata AS m FROM hidden_columns) q"
        ).first()[0]
        assert "file_size" in nested
        assert "file_block_start" not in nested
        dead_physical = (
            spark.sql(
                "EXPLAIN EXTENDED SELECT q.m.file_size FROM (SELECT _metadata AS m, _metadata.file_block_start AS unused FROM hidden_columns) q"
            )
            .first()[0]
            .split("== Physical Plan ==")[1]
        )
        assert "file_size" in dead_physical
        assert "file_block_start" not in dead_physical
        # The outer sort recovers a column missing from the projection.
        query = """
            SELECT q.m.file_size FROM (SELECT _metadata AS m FROM hidden_columns) q
            WHERE q.m.file_size > 0 ORDER BY q.m.file_name
        """
        assert (
            spark.sql(query).collect()
            == spark.sql("SELECT _metadata.file_size FROM hidden_columns ORDER BY _metadata.file_name").collect()
        )
        physical = spark.sql(f"EXPLAIN EXTENDED {query}").first()[0].split("== Physical Plan ==")[1]
        assert "file_name" in physical
        assert "file_size" in physical
        assert "file_block_start" not in physical
        correlated = spark.sql("""
            SELECT a.m.file_size FROM (SELECT _metadata AS m FROM hidden_columns) a
            WHERE EXISTS (SELECT 1 FROM hidden_columns b WHERE b._metadata.file_name = a.m.file_name)
        """)
        assert sorted(correlated.collect()) == sorted(spark.sql(query).collect())
        shadowed = spark.sql(
            "EXPLAIN EXTENDED SELECT _metadata FROM hidden_columns a CROSS JOIN (SELECT 1 AS _metadata) b"
        ).first()[0]
        assert "file_metadata=" not in shadowed
        whole = spark.sql("SELECT *, m.file_size FROM (SELECT _metadata AS m FROM hidden_columns) q").collect()
        assert all(row.m.file_name.endswith(".parquet") and row.file_size == row.m.file_size for row in whole)


def test_metadata_in_refreshed_view(spark, lake_table):
    fmt, _ = lake_table
    field = "_metadata.file_path" if fmt == "delta" else "_file"
    spark.sql(
        f"CREATE TEMP VIEW metadata_view AS SELECT id, {field} AS path FROM hidden_columns"  # noqa: S608
    ).collect()
    try:
        spark.sql("INSERT INTO hidden_columns VALUES (30)").collect()
        rows = spark.sql("SELECT * FROM metadata_view ORDER BY id").collect()
        assert [row.id for row in rows] == [10, 20, 30]
        assert all(row.path.endswith(".parquet") for row in rows)
        assert rows[0].path != rows[2].path
    finally:
        spark.sql("DROP VIEW IF EXISTS metadata_view").collect()


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/apache/iceberg/blob/apache-iceberg-1.11.0/spark/v4.1/spark/src/test/java/org/apache/iceberg/spark/source/TestSparkMetadataColumns.java#L277-L294
def test_iceberg_reserved_metadata_name(spark, tmp_path):
    path = escape_sql_string_literal(str(tmp_path / "data"))
    spark.sql(
        f"CREATE TABLE iceberg_collision USING iceberg LOCATION '{path}' AS SELECT 1 AS id, 'user' AS _file"
    ).collect()
    try:
        assert spark.sql("SELECT id, _pos FROM iceberg_collision").collect() == [(1, 0)]
        with pytest.raises(Exception, match="names reserved for Iceberg metadata columns"):
            spark.sql("SELECT * FROM iceberg_collision").collect()
    finally:
        spark.sql("DROP TABLE IF EXISTS iceberg_collision").collect()


# SPDX-SnippetEnd


def test_metadata_and_lateral_aliases(spark, lake_table):
    fmt, _ = lake_table
    if fmt == "iceberg":
        positions = spark.sql("SELECT id, _pos FROM hidden_columns ORDER BY id").collect()
        assert spark.sql("SELECT id AS _pos, _pos FROM hidden_columns ORDER BY id").collect() == positions
        assert spark.sql("SELECT a.id, (SELECT a._pos) AS p FROM hidden_columns a ORDER BY id").collect() == positions
    else:
        assert spark.sql("SELECT id AS _metadata, _metadata FROM hidden_columns ORDER BY id").collect() == [
            (10, 10),
            (20, 20),
        ]
        assert (
            spark.sql(
                "SELECT named_struct('file_size', 123) AS _metadata, _metadata.file_size FROM hidden_columns"
            ).collect()
            == [(Row(file_size=123), 123)] * 2
        )
        files = spark.sql("SELECT _metadata.file_name FROM hidden_columns ORDER BY id").collect()
        assert spark.sql("SELECT _metadata.file_name FROM hidden_columns _metadata ORDER BY id").collect() == files
        assert spark.sql(
            "SELECT id AS _metadata, t._metadata.file_name FROM hidden_columns t ORDER BY id"
        ).collect() == [(10, files[0][0]), (20, files[1][0])]
        with pytest.raises(Exception, match="cannot resolve attribute"):
            spark.sql(
                "SELECT id FROM hidden_columns a WHERE EXISTS (SELECT 1 WHERE a._metadata.file_size > 0)"
            ).collect()


def test_metadata_expression_inputs(spark, lake_table):
    fmt, _ = lake_table
    field = "_pos" if fmt == "iceberg" else "_metadata.file_size"
    expected = spark.sql(f"SELECT id, {field} FROM hidden_columns ORDER BY id").collect()  # noqa: S608
    assert spark.sql(
        f"SELECT id FROM hidden_columns a WHERE EXISTS (SELECT 1 FROM hidden_columns b WHERE a.{field} = b.{field}) ORDER BY id"  # noqa: S608
    ).collect() == [(10,), (20,)]
    assert (
        spark.sql(
            f"SELECT * FROM hidden_columns LATERAL VIEW explode(array({field})) AS p ORDER BY id"  # noqa: S608
        ).collect()
        == expected
    )
    assert spark.sql(f"SELECT id, IDENTIFIER('{field}') FROM hidden_columns ORDER BY id").collect() == expected  # noqa: S608
    with pytest.raises(Exception, match="cannot resolve attribute"):
        spark.sql(f"SELECT a.{field} FROM hidden_columns a JOIN hidden_columns b USING (id)").collect()  # noqa: S608
    with pytest.raises(Exception, match="cannot resolve attribute"):
        spark.sql(f"SELECT a.{field} FROM hidden_columns a NATURAL JOIN hidden_columns b").collect()  # noqa: S608
    frame = spark.table("hidden_columns")
    assert frame.withColumn("my", f.col(field)).orderBy("id").collect() == expected
    assert frame.select("id").select("id", field).orderBy("id").collect() == expected
    assert frame.repartition(2, field).orderBy("id").collect() == [(10,), (20,)]


def test_computed_metadata_and_outer_references(spark, lake_table):
    fmt, _ = lake_table
    field = "_pos" if fmt == "iceberg" else "_metadata.file_size"
    expected = spark.sql(f"SELECT id, {field} FROM hidden_columns ORDER BY id").collect()  # noqa: S608
    assert spark.sql(f"SELECT id, IDENTIFIER('' || '{field}') FROM hidden_columns ORDER BY id").collect() == expected  # noqa: S608
    assert (
        spark.sql("SELECT id, IDENTIFIER(:field) FROM hidden_columns ORDER BY id", args={"field": field}).collect()
        == expected
    )
    assert spark.sql(
        f"SELECT id FROM hidden_columns WHERE EXISTS (SELECT 1 FROM (SELECT 1) b WHERE {field} > 0) ORDER BY id"  # noqa: S608
    ).collect() == [(row.id,) for row in expected if row[1] > 0]
    if fmt == "iceberg":
        assert spark.sql("SELECT id, (SELECT _pos) FROM hidden_columns ORDER BY id").collect() == expected
        assert (
            spark.sql("SELECT x.*, p FROM hidden_columns x, LATERAL (SELECT x._pos AS p) v ORDER BY id").collect()
            == expected
        )


def test_outer_user_column_shadows_metadata(spark, lake_table):
    fmt, _ = lake_table
    if fmt == "iceberg":
        column, field = "99 AS _pos", "_pos"
    else:
        column, field = "named_struct('file_size', 99) AS _metadata", "_metadata.file_size"

    # The unqualified outer reference binds to the visible column from b.
    source = f"hidden_columns a CROSS JOIN (SELECT {column}) b"
    predicate = f"EXISTS (SELECT 1 FROM (SELECT 1 AS k) r WHERE {field} = 99)"  # noqa: S608
    assert spark.sql(f"SELECT id FROM {source} WHERE {predicate} ORDER BY id").collect() == [(10,), (20,)]  # noqa: S608
    # Spark resolves a visible outer attribute before local file-source
    # metadata. A local Iceberg connector column takes precedence instead.
    shadow = f"(SELECT {column}) q"
    for ref, present in [(field, fmt == "delta"), (f"q.{field}", True), (f"b.{field}", False)]:
        query = f"SELECT * FROM {shadow} WHERE EXISTS (SELECT 1 FROM hidden_columns b WHERE {ref} = 99)"  # noqa: S608
        assert bool(spark.sql(query).collect()) is present
    # Two visible columns with different origins remain ambiguous.
    with pytest.raises(Exception, match="ambiguous outer attribute"):
        spark.sql(f"SELECT id FROM {source} CROSS JOIN (SELECT {column}) c WHERE {predicate}").collect()  # noqa: S608


def test_metadata_across_dataframe_projections(spark, lake_table):
    fmt, _ = lake_table
    field = "_pos" if fmt == "iceberg" else "_metadata.file_size"
    frame = spark.table("hidden_columns")
    expected = frame.select("id", field).orderBy("id").collect()
    assert frame.toDF("x").select("x", field).orderBy("x").collect() == expected
    assert frame.withColumnRenamed("id", "x").select("x", field).orderBy("x").collect() == expected
    assert frame.withColumn("y", f.lit(1)).drop("y").select("id", field).orderBy("id").collect() == expected
    assert frame.drop("missing").select("id", field).orderBy("id").collect() == expected
    assert frame.alias("q").select("q.id", f"q.{field}").orderBy("id").collect() == expected
    projected = frame.select("id").alias("q")
    filtered_projected = frame.select("id").filter("id > 0").alias("q")
    filtered = frame.filter("id > 0").alias("q")
    ordered = frame.orderBy("id").alias("q")
    limited = frame.limit(2).alias("q")
    if fmt == "iceberg":
        # SPARK-34923. Connector metadata does not cross an alias of a non-relation operator.
        for candidate in (projected, filtered_projected, filtered, ordered, limited):
            with pytest.raises(Exception, match="cannot resolve attribute"):
                candidate.select("q._pos").collect()
    else:
        for candidate in (projected, filtered_projected, filtered, ordered, limited):
            assert candidate.select("q.id", "q._metadata.file_size").orderBy("id").collect() == expected


def test_metadata_distinct(spark, lake_table):
    fmt, _ = lake_table
    # Write the same id into a second file, which has a different file name
    # but the same file_block_start. DISTINCT must use the correct keys.
    spark.sql("INSERT INTO hidden_columns VALUES (10)").collect()
    field = "_file" if fmt == "iceberg" else "_metadata.file_name"
    source = f"hidden_columns WHERE {field} IS NOT NULL"
    assert spark.sql(f"SELECT DISTINCT id FROM {source} ORDER BY id").collect() == [(10,), (20,)]  # noqa: S608
    assert spark.sql(f"SELECT count(DISTINCT id) FROM {source}").collect() == [(2,)]  # noqa: S608
    assert spark.sql(
        f"SELECT id FROM {source} UNION SELECT id FROM {source} ORDER BY id"  # noqa: S608
    ).collect() == [(10,), (20,)]
    frame = spark.table("hidden_columns")
    filtered = frame.filter(f"{field} IS NOT NULL")
    assert filtered.distinct().orderBy("id").collect() == [(10,), (20,)]
    assert filtered.dropDuplicates(["id"]).orderBy("id").collect() == [(10,), (20,)]
    if fmt == "delta":
        assert spark.sql(
            "SELECT q._metadata FROM (SELECT DISTINCT id AS _metadata FROM hidden_columns) q ORDER BY 1"
        ).collect() == [(10,), (20,)]
        assert spark.sql("""
            SELECT _metadata.file_name FROM (SELECT DISTINCT id FROM hidden_columns) q
            CROSS JOIN (SELECT named_struct('file_name','user') AS _metadata) b
        """).collect() == [("user",), ("user",)]
        assert spark.sql("""
            SELECT id FROM (SELECT DISTINCT id FROM hidden_columns) q
            WHERE EXISTS (SELECT 1 FROM hidden_columns b WHERE _metadata.file_name IS NOT NULL)
            ORDER BY id
        """).collect() == [(10,), (20,)]
        # Spark SQL includes the full referenced metadata struct in the keys.
        assert spark.sql("""
            SELECT id, q._metadata.file_block_start FROM (SELECT DISTINCT id FROM hidden_columns) q
            ORDER BY id
        """).collect() == [(10, 0), (10, 0), (20, 0)]
        # DataFrame.distinct() uses only the visible columns.
        assert frame.distinct().select("id", "_metadata.file_name").count() == 2
        assert frame.selectExpr("id AS _metadata").distinct().select("_metadata").count() == 2
        assert frame.select().distinct().select("_metadata.file_name").count() == 1
        assert frame.filter("1 = 0").select().distinct().select("_metadata.file_name").count() == 0


@pytest.mark.parametrize("lake_table", ["delta"], indirect=True)
def test_delta_outer_metadata_after_child_binding(spark, lake_table):
    spark.sql("INSERT INTO hidden_columns VALUES (30)").collect()
    _, path = lake_table
    assert len(list(path.glob("*.parquet"))) >= 2
    # Binding a file field in a completed child makes its metadata available
    # to correlated subqueries. Expressions in the same WHERE are peers.
    child = "(SELECT id FROM hidden_columns WHERE _metadata.file_size > 0) q"
    exists = "EXISTS (SELECT 1 FROM hidden_columns b WHERE _metadata.file_name <> b._metadata.file_name)"
    assert (
        spark.sql(
            f"SELECT id FROM hidden_columns WHERE _metadata.file_size > 0 AND {exists}"  # noqa: S608
        ).collect()
        == []
    )
    assert spark.sql(f"SELECT id FROM {child} WHERE {exists} ORDER BY id").collect() == [(10,), (20,), (30,)]  # noqa: S608
    assert (
        spark.sql(
            f"SELECT id, (SELECT q._metadata.file_size) FROM {child} ORDER BY id"  # noqa: S608
        ).collect()
        == spark.sql("SELECT id, _metadata.file_size FROM hidden_columns ORDER BY id").collect()
    )


@pytest.mark.parametrize("lake_table", ["delta"], indirect=True)
def test_delta_metadata_window_and_union(spark, lake_table):
    _, path = lake_table
    spark.sql("INSERT INTO hidden_columns VALUES (30)").collect()
    files = list(path.glob("*.parquet"))
    sizes = sorted(file.stat().st_size for file in files for _ in range(pq.ParquetFile(file).metadata.num_rows))

    def physical(query):
        return spark.sql(f"EXPLAIN EXTENDED {query}").first()[0].split("== Physical Plan ==")[1]

    window = """
        SELECT m.file_size, row_number() OVER (ORDER BY m.file_name, id) AS rn
        FROM (SELECT _metadata AS m, id FROM hidden_columns) q
    """
    rows = spark.sql(window).collect()
    assert sorted(row.file_size for row in rows) == sizes
    assert sorted(row.rn for row in rows) == [1, 2, 3]
    plan = physical(window)
    assert "file_name" in plan
    assert "file_size" in plan
    assert "file_block_start" not in plan

    union = """
        SELECT x.m.file_size FROM (
            SELECT _metadata AS m FROM hidden_columns
            UNION ALL SELECT _metadata AS other FROM hidden_columns
        ) x
    """
    assert sorted(row.file_size for row in spark.sql(union).collect()) == sorted(sizes * 2)
    plan = physical(union)
    assert "file_size" in plan
    assert "file_name" not in plan
    assert "file_block_start" not in plan

    # UNION DISTINCT compares entire structs, including the distinct file paths.
    distinct = union.replace("UNION ALL", "UNION").replace("file_size", "file_block_start")
    assert spark.sql(distinct).collect() == [(0,)] * len(files)
    assert "file_path" in physical(distinct)

    # The second branch produces a user struct that cannot be pruned in place.
    mixed = """
        SELECT x.m.file_size FROM (
            SELECT _metadata AS m FROM hidden_columns
            UNION ALL SELECT named_struct(
                'file_path','user.path', 'file_name','user', 'file_size',88L,
                'file_block_start',0L, 'file_block_length',88L,
                'file_modification_time',TIMESTAMP'2020-01-01 00:00:00'
            )
        ) x
    """
    assert sorted(row.file_size for row in spark.sql(mixed).collect()) == sorted([*sizes, 88])


def test_metadata_python_udtf_lateral_view(spark, lake_table):
    fmt, _ = lake_table
    field = "_pos" if fmt == "iceberg" else "_metadata.file_size"
    expected = spark.sql(f"SELECT id, {field} FROM hidden_columns ORDER BY id").collect()  # noqa: S608

    @udtf(returnType="p: bigint")
    class EchoUdtf:
        def eval(self, value):
            yield (value,)

    spark.udtf.register("echo_metadata_udtf", EchoUdtf)
    result = spark.sql(
        f"SELECT * FROM hidden_columns LATERAL VIEW echo_metadata_udtf({field}) AS p ORDER BY id"  # noqa: S608
    )
    assert result.columns == ["id", "p"]
    assert result.collect() == expected
    explicit = spark.sql(
        f"SELECT id, {field} AS m, p FROM hidden_columns LATERAL VIEW echo_metadata_udtf({field}) AS p ORDER BY id"  # noqa: S608
    )
    assert explicit.columns == ["id", "m", "p"]
    assert explicit.collect() == [(row[0], row[1], row[1]) for row in expected]


def test_metadata_correlated_subquery_cte_and_dataframe(spark, lake_table):
    fmt, _ = lake_table
    if fmt == "iceberg":
        expected = spark.sql("SELECT id, _pos FROM hidden_columns ORDER BY id").collect()
        assert spark.sql("""
            SELECT id FROM hidden_columns a
            WHERE EXISTS (
                WITH c AS (SELECT 1 FROM hidden_columns b WHERE b._pos = a._pos)
                SELECT 1 FROM c
            )
            ORDER BY id
        """).collect() == [(10,), (20,)]
        frame = spark.table("hidden_columns").alias("a")
        if hasattr(frame, "exists") and hasattr(f.col("a._pos"), "outer"):
            assert frame.where(spark.range(1).where(f.col("a._pos").outer() >= 0).exists()).orderBy("id").collect() == [
                (10,),
                (20,),
            ]
            assert (
                frame.select(
                    "id",
                    spark.table("hidden_columns")
                    .where(f.col("_pos") == f.col("a._pos").outer())
                    .agg(f.max("_pos"))
                    .scalar()
                    .alias("p"),
                )
                .orderBy("id")
                .collect()
                == expected
            )
    else:
        assert spark.sql("""
            SELECT id FROM (SELECT id FROM hidden_columns WHERE _metadata.file_size > 0) a
            WHERE EXISTS (
                WITH c AS (SELECT 1 FROM hidden_columns b WHERE b._metadata.file_size = a._metadata.file_size)
                SELECT 1 FROM c
            )
            ORDER BY id
        """).collect() == [(10,), (20,)]


def test_iceberg_avro_ignores_unused_metadata_hint(spark, tmp_path):
    source_dir = tmp_path / "avro_source"
    source_dir.mkdir(parents=True, exist_ok=True)
    avro_schema = IcebergSchema(NestedField(1, "id", IntegerType(), required=False))
    with AvroOutputFile(PyArrowFileIO().new_output(str(source_dir / "part.avro")), avro_schema, "row") as writer:
        writer.write_block([Record(10), Record(20)])

    table_dir = tmp_path / "iceberg_avro_meta"
    table_loc = escape_sql_string_literal(str(table_dir))
    src_loc = escape_sql_identifier(str(source_dir))
    spark.sql(f"CREATE TABLE iceberg_avro_meta (id INT) USING iceberg LOCATION '{table_loc}'").collect()
    try:
        spark.sql(f"CALL system.add_files(table => 'iceberg_avro_meta', source_table => 'avro.`{src_loc}`')").collect()
        assert spark.sql(
            "SELECT id, _pos FROM iceberg_avro_meta CROSS JOIN (SELECT 123 AS _pos) b ORDER BY id"
        ).collect() == [(10, 123), (20, 123)]
        with pytest.raises(Exception, match="Avro"):
            spark.sql("SELECT id, _pos FROM iceberg_avro_meta").collect()
    finally:
        spark.sql("DROP TABLE IF EXISTS iceberg_avro_meta").collect()


def test_metadata_column_api(spark, lake_table):
    fmt, _ = lake_table
    frame = spark.table("hidden_columns")
    if not hasattr(frame, "metadataColumn"):
        pytest.skip("PySpark client does not support DataFrame.metadataColumn")

    if fmt == "iceberg":
        expected = spark.sql("SELECT id, _pos FROM hidden_columns ORDER BY id").collect()
        assert frame.select("id", frame.metadataColumn("_pos")).orderBy("id").collect() == expected
        aliased = frame.alias("a")
        assert aliased.select("a.id", aliased.metadataColumn("_pos")).orderBy("id").collect() == expected
        shadowed = frame.withColumn("_pos", f.lit(99))
        assert shadowed.select(
            "id",
            f.col("_pos").alias("user_pos"),
            shadowed.metadataColumn("_pos").alias("meta_pos"),
        ).orderBy("id").collect() == [(row[0], 99, row[1]) for row in expected]
    else:
        expected = spark.sql("SELECT id, _metadata.file_name FROM hidden_columns ORDER BY id").collect()
        assert (
            frame.select("id", frame.metadataColumn("_metadata").getField("file_name")).orderBy("id").collect()
            == expected
        )
        aliased = frame.alias("a")
        assert (
            aliased.select("a.id", aliased.metadataColumn("_metadata").getField("file_name")).orderBy("id").collect()
            == expected
        )
        shadowed = frame.withColumn("_metadata", f.lit("user"))
        assert shadowed.select(
            "id",
            f.col("_metadata").alias("user_meta"),
            shadowed.metadataColumn("_metadata").getField("file_name").alias("meta_file"),
        ).orderBy("id").collect() == [(row[0], "user", row[1]) for row in expected]
