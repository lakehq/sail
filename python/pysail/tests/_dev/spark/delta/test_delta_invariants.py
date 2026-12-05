# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: S608

"""Integration tests for Delta TableFeature::Invariants (nested NOT NULL, delta.invariants, Variant, and errors)."""

from __future__ import annotations

import json
import uuid
from typing import TYPE_CHECKING

import pytest
from pyspark.sql import Row

from pysail.testing.spark.utils.sql import escape_sql_identifier, escape_sql_string_literal
from pysail.tests._dev.spark.delta.utils import _commits, _temp_delta_table

if TYPE_CHECKING:
    from pathlib import Path


def _write_empty_delta_table(
    path: Path,
    schema_fields: list[dict],
    *,
    reader_features: list[str] | None = None,
    writer_features: list[str] | None = None,
) -> None:
    log_dir = path / "_delta_log"
    log_dir.mkdir(parents=True, exist_ok=True)

    protocol: dict = {
        "minReaderVersion": 3 if reader_features else 1,
        "minWriterVersion": 7,
        "writerFeatures": writer_features if writer_features is not None else ["invariants"],
    }
    if reader_features:
        protocol["readerFeatures"] = reader_features

    schema = {"type": "struct", "fields": schema_fields}
    actions = [
        {
            "commitInfo": {
                "timestamp": 0,
                "operation": "CREATE TABLE",
                "operationParameters": {},
                "isBlindAppend": True,
            }
        },
        {"protocol": protocol},
        {
            "metaData": {
                "id": str(uuid.uuid4()),
                "format": {"provider": "parquet", "options": {}},
                "schemaString": json.dumps(schema, separators=(",", ":")),
                "partitionColumns": [],
                "configuration": {},
                "createdTime": 0,
            }
        },
    ]
    with (log_dir / "00000000000000000000.json").open("w", encoding="utf-8") as f:
        for action in actions:
            f.write(json.dumps(action, separators=(",", ":")))
            f.write("\n")


def test_nested_struct_not_null_enforced_across_all_write_paths(spark, tmp_path: Path):
    """Delta nested NOT NULL on `top.key` rejects both `top = struct(NULL, ...)` and `top = NULL`."""
    path = tmp_path / "nested_not_null"
    loc = escape_sql_string_literal(str(path))
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    nested_nn_err = r"DELTA_NOT_NULL_CONSTRAINT_VIOLATED.*top\.key"

    with _temp_delta_table(
        spark,
        "delta_nested_nn",
        (
            f"CREATE TABLE {{name}} ("
            "id INT NOT NULL, "
            "top STRUCT<key: STRING NOT NULL, val: INT>"
            f") USING delta LOCATION '{loc}'"
        ),
    ) as table:
        # 1. INSERT INTO (catalog table & path table): valid rows succeed.
        spark.sql(f"INSERT INTO {table} VALUES (1, named_struct('key', 'a', 'val', 10))").collect()
        spark.sql(f"INSERT INTO {target} VALUES (2, named_struct('key', 'b', 'val', 20))").collect()

        # INSERT INTO rejects top-level NULL, parent struct NULL (`top IS NULL`), and nested field NULL.
        commits_before = _commits(path)
        with pytest.raises(Exception, match="DELTA_NOT_NULL_CONSTRAINT_VIOLATED"):
            spark.sql(f"INSERT INTO {table} VALUES (NULL, named_struct('key', 'x', 'val', 1))").collect()
        with pytest.raises(Exception, match=nested_nn_err):
            spark.sql(f"INSERT INTO {table} VALUES (3, CAST(NULL AS STRUCT<key: STRING, val: INT>))").collect()
        with pytest.raises(Exception, match=nested_nn_err):
            spark.sql(f"INSERT INTO {table} VALUES (3, named_struct('key', CAST(NULL AS STRING), 'val', 30))").collect()
        assert _commits(path) == commits_before

        # 2. Standalone .save(path): valid passes, parent struct NULL and nested field NULL fail.
        valid_df = spark.createDataFrame([(3, Row(key="c", val=30))], "id INT, top STRUCT<key: STRING, val: INT>")
        valid_df.write.format("delta").mode("append").save(str(path))

        commits_before = _commits(path)
        null_parent_df = spark.createDataFrame([(4, None)], "id INT, top STRUCT<key: STRING, val: INT>")
        with pytest.raises(Exception, match=nested_nn_err):
            null_parent_df.write.format("delta").mode("append").save(str(path))
        null_child_df = spark.createDataFrame([(4, Row(key=None, val=40))], "id INT, top STRUCT<key: STRING, val: INT>")
        with pytest.raises(Exception, match=nested_nn_err):
            null_child_df.write.format("delta").mode("append").save(str(path))
        # Also verify nested NOT NULL is still enforced under mergeSchema=true!
        null_child_merge_df = spark.createDataFrame(
            [(4, Row(key=None, val=40), "extra")], "id INT, top STRUCT<key: STRING, val: INT>, note STRING"
        )
        with pytest.raises(Exception, match=nested_nn_err):
            null_child_merge_df.write.format("delta").mode("append").option("mergeSchema", "true").save(str(path))
        assert _commits(path) == commits_before

        # 3. UPDATE: valid passes, setting `top = NULL` or `top.key = NULL` fails.
        spark.sql(f"UPDATE {table} SET top = named_struct('key', 'a2', 'val', 11) WHERE id = 1").collect()
        commits_before = _commits(path)
        with pytest.raises(Exception, match=nested_nn_err):
            spark.sql(f"UPDATE {table} SET top = NULL WHERE id = 1").collect()
        with pytest.raises(Exception, match=nested_nn_err):
            spark.sql(
                f"UPDATE {table} SET top = named_struct('key', CAST(NULL AS STRING), 'val', 11) WHERE id = 1"
            ).collect()
        assert _commits(path) == commits_before

        # 4. MERGE: valid update/insert passes; violations in MATCHED and NOT MATCHED fail.
        spark.sql(
            f"MERGE INTO {table} t "
            "USING (SELECT 2 AS id, named_struct('key', 'b2', 'val', 22) AS top "
            "       UNION ALL SELECT 4 AS id, named_struct('key', 'd', 'val', 40) AS top) s "
            "ON t.id = s.id "
            "WHEN MATCHED THEN UPDATE SET t.top = s.top "
            "WHEN NOT MATCHED THEN INSERT (id, top) VALUES (s.id, s.top)"
        ).collect()

        commits_before = _commits(path)
        with pytest.raises(Exception, match=nested_nn_err):
            spark.sql(
                f"MERGE INTO {table} t "
                "USING (SELECT 1 AS id, CAST(NULL AS STRUCT<key: STRING, val: INT>) AS top) s "
                "ON t.id = s.id "
                "WHEN MATCHED THEN UPDATE SET t.top = s.top"
            ).collect()
        with pytest.raises(Exception, match=nested_nn_err):
            spark.sql(
                f"MERGE INTO {table} t "
                "USING (SELECT 5 AS id, CAST(NULL AS STRUCT<key: STRING, val: INT>) AS top) s "
                "ON t.id = s.id "
                "WHEN NOT MATCHED THEN INSERT (id, top) VALUES (s.id, s.top)"
            ).collect()
        with pytest.raises(Exception, match=nested_nn_err):
            spark.sql(
                f"MERGE INTO {table} t "
                "USING (SELECT 5 AS id, named_struct('key', CAST(NULL AS STRING), 'val', 50) AS top) s "
                "ON t.id = s.id "
                "WHEN NOT MATCHED THEN INSERT (id, top) VALUES (s.id, s.top)"
            ).collect()
        assert _commits(path) == commits_before

        rows = spark.table(table).orderBy("id").collect()
        assert rows == [
            Row(id=1, top=Row(key="a2", val=11)),
            Row(id=2, top=Row(key="b2", val=22)),
            Row(id=3, top=Row(key="c", val=30)),
            Row(id=4, top=Row(key="d", val=40)),
        ]


def test_top_level_and_nested_delta_invariants_enforced_across_all_write_paths(spark, tmp_path: Path):
    """Top-level and nested struct `delta.invariants` JSON rules are enforced across INSERT, save, UPDATE, and MERGE."""
    path = tmp_path / "delta_invariants_exprs"
    _write_empty_delta_table(
        path,
        [
            {"name": "id", "type": "integer", "nullable": False, "metadata": {}},
            {
                "name": "score",
                "type": "integer",
                "nullable": True,
                "metadata": {"delta.invariants": json.dumps({"expression": {"expression": "score > 0"}})},
            },
            {
                "name": "top",
                "type": {
                    "type": "struct",
                    "fields": [
                        {"name": "key", "type": "string", "nullable": True, "metadata": {}},
                        {
                            "name": "limit",
                            "type": "integer",
                            "nullable": True,
                            "metadata": {
                                "delta.invariants": json.dumps({"expression": {"expression": "top.limit < 100"}})
                            },
                        },
                    ],
                },
                "nullable": True,
                "metadata": {},
            },
        ],
    )
    loc = escape_sql_string_literal(str(path))
    with _temp_delta_table(
        spark,
        "delta_expr_invariants",
        f"CREATE TABLE {{name}} USING delta LOCATION '{loc}'",
    ) as table:
        # 1. INSERT INTO: valid passes; top-level and nested violations (including NULL) fail.
        spark.sql(f"INSERT INTO {table} VALUES (1, 10, named_struct('key', 'a', 'limit', 50))").collect()
        commits_before = _commits(path)
        for bad_values in [
            "(2, 0, named_struct('key', 'b', 'limit', 50))",
            "(2, NULL, named_struct('key', 'b', 'limit', 50))",
            "(2, 10, named_struct('key', 'b', 'limit', 100))",
            "(2, 10, named_struct('key', 'b', 'limit', CAST(NULL AS INT)))",
            "(2, 10, CAST(NULL AS STRUCT<key: STRING, limit: INT>))",
        ]:
            with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
                spark.sql(f"INSERT INTO {table} VALUES {bad_values}").collect()
        assert _commits(path) == commits_before

        # 2. Standalone .save(path): valid passes; violations fail (with and without mergeSchema=true).
        valid_df = spark.createDataFrame(
            [(2, 20, Row(key="b", limit=60))], "id INT, score INT, top STRUCT<key: STRING, limit: INT>"
        )
        valid_df.write.format("delta").mode("append").save(str(path))

        commits_before = _commits(path)
        bad_nested_df = spark.createDataFrame(
            [(3, 30, Row(key="c", limit=150))], "id INT, score INT, top STRUCT<key: STRING, limit: INT>"
        )
        with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
            bad_nested_df.write.format("delta").mode("append").save(str(path))
        bad_merge_df = spark.createDataFrame(
            [(3, -1, Row(key="c", limit=10), "extra")],
            "id INT, score INT, top STRUCT<key: STRING, limit: INT>, extra STRING",
        )
        with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
            bad_merge_df.write.format("delta").mode("append").option("mergeSchema", "true").save(str(path))
        assert _commits(path) == commits_before

        # 3. UPDATE: valid passes; top-level and nested invariant violations fail.
        spark.sql(f"UPDATE {table} SET score = 15, top = named_struct('key', 'a2', 'limit', 25) WHERE id = 1").collect()
        commits_before = _commits(path)
        with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
            spark.sql(f"UPDATE {table} SET score = -5 WHERE id = 1").collect()
        with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
            spark.sql(f"UPDATE {table} SET top = named_struct('key', 'a2', 'limit', 200) WHERE id = 1").collect()
        assert _commits(path) == commits_before

        # 4. MERGE: valid passes; MATCHED update and NOT MATCHED insert violations fail.
        spark.sql(
            f"MERGE INTO {table} t "
            "USING (SELECT 2 AS id, 25 AS score, named_struct('key', 'b2', 'limit', 75) AS top "
            "       UNION ALL SELECT 3 AS id, 30 AS score, named_struct('key', 'c', 'limit', 80) AS top) s "
            "ON t.id = s.id "
            "WHEN MATCHED THEN UPDATE SET t.score = s.score, t.top = s.top "
            "WHEN NOT MATCHED THEN INSERT (id, score, top) VALUES (s.id, s.score, s.top)"
        ).collect()
        commits_before = _commits(path)
        with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
            spark.sql(
                f"MERGE INTO {table} t "
                "USING (SELECT 1 AS id, 10 AS score, named_struct('key', 'bad', 'limit', 100) AS top) s "
                "ON t.id = s.id "
                "WHEN MATCHED THEN UPDATE SET t.top = s.top"
            ).collect()
        with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
            spark.sql(
                f"MERGE INTO {table} t "
                "USING (SELECT 4 AS id, 0 AS score, named_struct('key', 'd', 'limit', 10) AS top) s "
                "ON t.id = s.id "
                "WHEN NOT MATCHED THEN INSERT (id, score, top) VALUES (s.id, s.score, s.top)"
            ).collect()
        assert _commits(path) == commits_before

        assert spark.table(table).orderBy("id").collect() == [
            Row(id=1, score=15, top=Row(key="a2", limit=25)),
            Row(id=2, score=25, top=Row(key="b2", limit=75)),
            Row(id=3, score=30, top=Row(key="c", limit=80)),
        ]


@pytest.mark.spark(version=">=4", reason="Uses VARIANT SQL functions")
def test_invariants_do_not_recurse_into_nullable_variant_storage_struct(spark, tmp_path: Path):
    """Nullable VARIANT column alongside nested NOT NULL & delta.invariants accepts NULL values cleanly."""
    path = tmp_path / "invariants_with_variant"
    _write_empty_delta_table(
        path,
        [
            {"name": "id", "type": "integer", "nullable": False, "metadata": {}},
            {
                "name": "top",
                "type": {
                    "type": "struct",
                    "fields": [
                        {"name": "key", "type": "string", "nullable": False, "metadata": {}},
                        {
                            "name": "val",
                            "type": "integer",
                            "nullable": True,
                            "metadata": {"delta.invariants": json.dumps({"expression": {"expression": "top.val > 0"}})},
                        },
                    ],
                },
                "nullable": True,
                "metadata": {},
            },
            {"name": "payload", "type": "variant", "nullable": True, "metadata": {}},
        ],
        reader_features=["variantType"],
        writer_features=["invariants", "variantType"],
    )
    loc = escape_sql_string_literal(str(path))
    with _temp_delta_table(
        spark,
        "delta_invariants_variant",
        f"CREATE TABLE {{name}} USING delta LOCATION '{loc}'",
    ) as table:
        # INSERT with NULL VARIANT and non-NULL VARIANT must succeed.
        spark.sql(
            f"INSERT INTO {table} VALUES "
            "(1, named_struct('key', 'a', 'val', 10), CAST(NULL AS VARIANT)), "
            "(2, named_struct('key', 'b', 'val', 20), parse_json('{\"k\": 1}'))"
        ).collect()
        # Single-row INSERT with CAST(NULL AS VARIANT) must also succeed.
        spark.sql(
            f"INSERT INTO {table} VALUES (3, named_struct('key', 'c', 'val', 30), CAST(NULL AS VARIANT))"
        ).collect()

        # Standalone .save(path) with NULL VARIANT must succeed.
        df = spark.sql("SELECT 4 AS id, named_struct('key', 'd', 'val', 40) AS top, CAST(NULL AS VARIANT) AS payload")
        df.write.format("delta").mode("append").save(str(path))

        # UPDATE setting VARIANT to NULL must succeed.
        spark.sql(f"UPDATE {table} SET payload = CAST(NULL AS VARIANT) WHERE id = 2").collect()

        # MERGE inserting NULL VARIANT must succeed.
        spark.sql(
            f"MERGE INTO {table} t "
            "USING (SELECT 5 AS id, named_struct('key', 'e', 'val', 50) AS top, CAST(NULL AS VARIANT) AS payload) s "
            "ON t.id = s.id "
            "WHEN NOT MATCHED THEN INSERT (id, top, payload) VALUES (s.id, s.top, s.payload)"
        ).collect()

        # Meanwhile nested NOT NULL and nested delta.invariants on `top` remain strictly enforced.
        commits_before = _commits(path)
        with pytest.raises(Exception, match=r"DELTA_NOT_NULL_CONSTRAINT_VIOLATED.*top\.key"):
            spark.sql(
                f"INSERT INTO {table} VALUES (6, CAST(NULL AS STRUCT<key: STRING, val: INT>), CAST(NULL AS VARIANT))"
            ).collect()
        with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
            spark.sql(
                f"INSERT INTO {table} VALUES (6, named_struct('key', 'f', 'val', 0), CAST(NULL AS VARIANT))"
            ).collect()
        assert _commits(path) == commits_before

        rows = spark.sql(
            f"SELECT id, top.key AS key, top.val AS val, to_json(payload) AS pj FROM {table} ORDER BY id"
        ).collect()
        assert rows == [
            Row(id=1, key="a", val=10, pj=None),
            Row(id=2, key="b", val=20, pj=None),
            Row(id=3, key="c", val=30, pj=None),
            Row(id=4, key="d", val=40, pj=None),
            Row(id=5, key="e", val=50, pj=None),
        ]


def test_invariants_do_not_recurse_into_array_or_map_elements(spark, tmp_path: Path):
    """Matching Delta `Invariants.getFromSchema(..., checkComplexTypes = false)`, ARRAY/MAP children are skipped."""
    path = tmp_path / "invariants_complex_types"
    _write_empty_delta_table(
        path,
        [
            {"name": "id", "type": "integer", "nullable": False, "metadata": {}},
            {
                "name": "items",
                "type": {
                    "type": "array",
                    "elementType": {
                        "type": "struct",
                        "fields": [
                            {"name": "name", "type": "string", "nullable": True, "metadata": {}},
                            {
                                "name": "tag",
                                "type": "string",
                                "nullable": True,
                                "metadata": {
                                    "delta.invariants": json.dumps({"expression": {"expression": "tag = 'ignored'"}})
                                },
                            },
                        ],
                    },
                    "containsNull": True,
                },
                "nullable": True,
                "metadata": {},
            },
            {
                "name": "mapping",
                "type": {
                    "type": "map",
                    "keyType": "string",
                    "valueType": {
                        "type": "struct",
                        "fields": [
                            {
                                "name": "v",
                                "type": "integer",
                                "nullable": True,
                                "metadata": {"delta.invariants": json.dumps({"expression": {"expression": "v > 999"}})},
                            }
                        ],
                    },
                    "valueContainsNull": True,
                },
                "nullable": True,
                "metadata": {},
            },
        ],
    )
    spark.sql(
        f"INSERT INTO delta.`{escape_sql_identifier(str(path))}` "
        "VALUES (1, array(named_struct('name', 'x', 'tag', 'other')), map('k', named_struct('v', 1)))"
    ).collect()
    rows = spark.read.format("delta").load(str(path)).collect()
    assert len(rows) == 1
    assert rows[0].id == 1


@pytest.mark.parametrize(
    "raw_invariant",
    [
        pytest.param("not-valid-json", id="invalid-json"),
        pytest.param("{}", id="empty-object"),
        pytest.param('{"unknown": 1}', id="unknown-key"),
        pytest.param('{"expression": null}', id="null-expression"),
        pytest.param('{"expression": {"expression": 42}}', id="non-string-expression"),
        pytest.param('"score > 0"', id="raw-json-string"),
    ],
)
@pytest.mark.parametrize("level", ["top-level", "nested"])
def test_malformed_or_unrecognized_delta_invariants_rejected(spark, tmp_path: Path, raw_invariant: str, level: str):
    """Malformed or unrecognized `delta.invariants` metadata raises an explicit error instead of being ignored."""
    path = tmp_path / f"bad_invariant_{level}_{uuid.uuid4().hex[:8]}"
    if level == "nested":
        schema_fields = [
            {"name": "id", "type": "integer", "nullable": True, "metadata": {}},
            {
                "name": "top",
                "type": {
                    "type": "struct",
                    "fields": [
                        {
                            "name": "score",
                            "type": "integer",
                            "nullable": True,
                            "metadata": {"delta.invariants": raw_invariant},
                        }
                    ],
                },
                "nullable": True,
                "metadata": {},
            },
        ]
        valid_row_df = spark.createDataFrame([(1, Row(score=10))], "id INT, top STRUCT<score: INT>")
        insert_values = "(1, named_struct('score', 10))"
        update_sql = "SET top = named_struct('score', 20) WHERE id = 1"
        merge_using = "SELECT 1 AS id, named_struct('score', 20) AS top"
        merge_insert = "(id, top) VALUES (s.id, s.top)"
    else:
        schema_fields = [
            {"name": "id", "type": "integer", "nullable": True, "metadata": {}},
            {
                "name": "score",
                "type": "integer",
                "nullable": True,
                "metadata": {"delta.invariants": raw_invariant},
            },
        ]
        valid_row_df = spark.createDataFrame([(1, 10)], "id INT, score INT")
        insert_values = "(1, 10)"
        update_sql = "SET score = 20 WHERE id = 1"
        merge_using = "SELECT 1 AS id, 20 AS score"
        merge_insert = "(id, score) VALUES (s.id, s.score)"

    _write_empty_delta_table(path, schema_fields)
    commits_before = _commits(path)

    # Standalone .save(path) must reject malformed/unrecognized invariant.
    with pytest.raises(Exception, match="DELTA_UNRECOGNIZED_INVARIANT"):
        valid_row_df.write.format("delta").mode("append").save(str(path))

    loc = escape_sql_string_literal(str(path))
    with _temp_delta_table(
        spark,
        "delta_bad_invariant",
        f"CREATE TABLE {{name}} USING delta LOCATION '{loc}'",
    ) as table:
        with pytest.raises(Exception, match="DELTA_UNRECOGNIZED_INVARIANT"):
            spark.sql(f"INSERT INTO {table} VALUES {insert_values}").collect()
        with pytest.raises(Exception, match="DELTA_UNRECOGNIZED_INVARIANT"):
            spark.sql(f"UPDATE {table} {update_sql}").collect()
        with pytest.raises(Exception, match="DELTA_UNRECOGNIZED_INVARIANT"):
            spark.sql(
                f"MERGE INTO {table} t USING ({merge_using}) s ON t.id = s.id "
                f"WHEN NOT MATCHED THEN INSERT {merge_insert}"
            ).collect()

    assert _commits(path) == commits_before
