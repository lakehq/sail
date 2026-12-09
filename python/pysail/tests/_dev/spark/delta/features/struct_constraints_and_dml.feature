# SPDX-License-Identifier: Apache-2.0

Feature: Delta Lake Nested Struct NOT NULL Constraints, Container Alignment, and Row-Level DML

  Rule: Nested STRUCT NOT NULL constraints are enforced at every depth including NULL ancestor structs

    Background:
      Given variable location for temporary directory delta_nested_struct_not_null
      Given final statement
        """
        DROP TABLE IF EXISTS delta_nested_struct_not_null_tbl
        """
      Given statement template
        """
        CREATE TABLE delta_nested_struct_not_null_tbl (
          id INT,
          s STRUCT<inner: STRUCT<x: INT NOT NULL, y: INT>, tag: STRING>
        )
        USING DELTA
        LOCATION {{ location.sql }}
        """

    Scenario: INSERT enforces nested leaf NOT NULL when leaf, intermediate struct, or outer parent struct is NULL
      Given statement
        """
        INSERT INTO delta_nested_struct_not_null_tbl VALUES
          (1, named_struct('inner', named_struct('x', 10, 'y', CAST(NULL AS INT)), 'tag', 'ok'))
        """
      Given statement with error DELTA_NOT_NULL_CONSTRAINT_VIOLATED.*column: s\.inner\.x
        """
        INSERT INTO delta_nested_struct_not_null_tbl VALUES
          (2, named_struct('inner', named_struct('x', CAST(NULL AS INT), 'y', 20), 'tag', 'null_leaf'))
        """
      Given statement with error DELTA_NOT_NULL_CONSTRAINT_VIOLATED.*column: s\.inner\.x
        """
        INSERT INTO delta_nested_struct_not_null_tbl VALUES
          (3, named_struct('inner', CAST(NULL AS STRUCT<x: INT, y: INT>), 'tag', 'null_intermediate'))
        """
      Given statement with error DELTA_NOT_NULL_CONSTRAINT_VIOLATED.*column: s\.inner\.x
        """
        INSERT INTO delta_nested_struct_not_null_tbl VALUES
          (4, CAST(NULL AS STRUCT<inner: STRUCT<x: INT, y: INT>, tag: STRING>))
        """
      When query
        """
        SELECT id, s.inner.x AS x, s.inner.y AS y, s.tag AS tag
        FROM delta_nested_struct_not_null_tbl
        ORDER BY id
        """
      Then query result ordered
        | id | x  | y    | tag |
        | 1  | 10 | NULL | ok  |

    Scenario: UPDATE and MERGE enforce nested STRUCT NOT NULL on untyped NULL and nullable-child struct expressions
      Given statement
        """
        INSERT INTO delta_nested_struct_not_null_tbl VALUES
          (1, named_struct('inner', named_struct('x', 10, 'y', 1), 'tag', 'initial'))
        """
      Given statement
        """
        UPDATE delta_nested_struct_not_null_tbl
        SET s = named_struct(
          'tag', 'reordered_update',
          'inner', named_struct('y', 2, 'x', CASE WHEN id > 0 THEN 25 ELSE CAST(NULL AS INT) END)
        )
        WHERE id = 1
        """
      Given statement with error DELTA_NOT_NULL_CONSTRAINT_VIOLATED.*column: s\.inner\.x
        """
        UPDATE delta_nested_struct_not_null_tbl
        SET s = NULL
        WHERE id = 1
        """
      Given statement with error DELTA_NOT_NULL_CONSTRAINT_VIOLATED.*column: s\.inner\.x
        """
        UPDATE delta_nested_struct_not_null_tbl
        SET s = named_struct(
          'inner', named_struct('x', CASE WHEN id = 1 THEN CAST(NULL AS INT) ELSE 99 END, 'y', 3),
          'tag', 'runtime_null_leaf'
        )
        WHERE id = 1
        """
      Given statement
        """
        MERGE INTO delta_nested_struct_not_null_tbl AS t
        USING (SELECT 1 AS id) AS src
        ON t.id = src.id
        WHEN MATCHED THEN UPDATE SET
          t.s = named_struct(
            'tag', 'merged_ok',
            'inner', named_struct('y', 4, 'x', CASE WHEN src.id = 1 THEN 50 ELSE CAST(NULL AS INT) END)
          )
        """
      Given statement with error DELTA_NOT_NULL_CONSTRAINT_VIOLATED.*column: s\.inner\.x
        """
        MERGE INTO delta_nested_struct_not_null_tbl AS t
        USING (SELECT 1 AS id) AS src
        ON t.id = src.id
        WHEN MATCHED THEN UPDATE SET t.s = NULL
        """
      Given statement
        """
        UPDATE delta_nested_struct_not_null_tbl
        SET s.inner.x = CASE WHEN id = 1 THEN 77 ELSE CAST(NULL AS INT) END
        WHERE id = 1
        """
      Given statement with error DELTA_NOT_NULL_CONSTRAINT_VIOLATED.*column: s\.inner\.x
        """
        UPDATE delta_nested_struct_not_null_tbl
        SET s.inner.x = NULL
        WHERE id = 1
        """
      When query
        """
        SELECT id, s.inner.x AS x, s.inner.y AS y, s.tag AS tag
        FROM delta_nested_struct_not_null_tbl
        """
      Then query result ordered
        | id | x  | y | tag       |
        | 1  | 77 | 4 | merged_ok |

  Rule: INSERT BY NAME, container struct alignment, and VARIANT boundary safety

    Background:
      Given variable location for temporary directory delta_container_dml
      Given final statement
        """
        DROP TABLE IF EXISTS delta_container_dml_tbl
        """
      Given statement template
        """
        CREATE TABLE delta_container_dml_tbl (
          id INT,
          st STRUCT<a: BIGINT, b: STRING>,
          arr ARRAY<STRUCT<k: STRING, n: BIGINT>>,
          mp MAP<STRING, STRUCT<u: BIGINT, w: STRING>>,
          v VARIANT
        )
        USING DELTA
        LOCATION {{ location.sql }}
        """

    Scenario: INSERT BY NAME aligns nested Struct, Array of Struct, and Map of Struct by field name while preserving VARIANT
      Given statement
        """
        INSERT INTO delta_container_dml_tbl BY NAME
        SELECT
          parse_json('{"hello": 7}') AS v,
          map('first', named_struct('w', 'val1', 'u', 100)) AS mp,
          array(named_struct('n', 42, 'k', 'item')) AS arr,
          named_struct('b', 'alpha', 'a', 9) AS st,
          1 AS id
        """
      Given statement with error INCOMPATIBLE_DATA_FOR_TABLE\.CANNOT_SAFELY_CAST
        """
        INSERT INTO delta_container_dml_tbl
        SELECT
          2 AS id,
          parse_json('{"a": 1, "b": "x"}') AS st,
          array(named_struct('k', 'item', 'n', 1L)) AS arr,
          map('first', named_struct('u', 1L, 'w', 'v')) AS mp,
          parse_json('1') AS v
        """
      Given statement with error INCOMPATIBLE_DATA_FOR_TABLE\.CANNOT_SAFELY_CAST
        """
        INSERT INTO delta_container_dml_tbl
        SELECT
          3 AS id,
          named_struct('a', 1L, 'b', 'x') AS st,
          array(named_struct('k', 'item', 'n', 1L)) AS arr,
          map('first', named_struct('u', 1L, 'w', 'v')) AS mp,
          named_struct('value', X'01', 'metadata', X'010000') AS v
        """
      Given statement with error Cannot update nested field .* because .* is not a struct
        """
        UPDATE delta_container_dml_tbl
        SET v.value = X'00'
        WHERE id = 1
        """
      Given statement
        """
        UPDATE delta_container_dml_tbl
        SET st = NULL, arr = NULL, mp = NULL, v = NULL
        WHERE id = 1
        """
      When query
        """
        SELECT id, st IS NULL AS st_null, arr IS NULL AS arr_null, mp IS NULL AS mp_null, v IS NULL AS v_null
        FROM delta_container_dml_tbl
        """
      Then query result ordered
        | id | st_null | arr_null | mp_null | v_null |
        | 1  | true    | true     | true    | true   |

  Rule: Non-ASCII Locale.ROOT case-insensitive identifier matching across INSERT, UPDATE, and MERGE

    Scenario: Non-ASCII column and struct field names fold with Locale.ROOT in INSERT BY NAME, UPDATE, and MERGE
      Given variable location for temporary directory delta_unicode_dml
      Given final statement
        """
        DROP TABLE IF EXISTS delta_unicode_dml_tbl
        """
      Given statement template
        """
        CREATE TABLE delta_unicode_dml_tbl (
          id INT,
          `Éclair` STRING,
          meta STRUCT<`Über`: INT>
        )
        USING DELTA
        LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_unicode_dml_tbl BY NAME
        SELECT 1 AS id, 'choux' AS `éclair`, named_struct('über', 7) AS meta
        """
      Given statement
        """
        UPDATE delta_unicode_dml_tbl
        SET `éclair` = 'glazed', meta.`über` = 11
        WHERE id = 1
        """
      Given statement
        """
        MERGE INTO delta_unicode_dml_tbl AS t
        USING (SELECT 1 AS id, 'filled' AS val, 19 AS num) AS s
        ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET
          t.`ÉCLAIR` = s.val,
          t.meta = named_struct('ÜBER', s.num)
        """
      When query
        """
        SELECT id, `éclair` AS pastry, meta.`über` AS score
        FROM delta_unicode_dml_tbl
        """
      Then query result ordered
        | id | pastry | score |
        | 1  | filled | 19    |

    Scenario: Constrained table aligns partial-case and subset non-null named_struct writes without dropping fields to NULL
      Given variable location for temporary directory delta_constrained_partial_struct
      Given final statement
        """
        DROP TABLE IF EXISTS t_constrained_partial_struct
        """
      Given statement template
        """
        CREATE TABLE t_constrained_partial_struct (
          id INT,
          s STRUCT<a: STRING NOT NULL, b: STRING>
        )
        USING DELTA
        LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO t_constrained_partial_struct BY NAME
        SELECT named_struct('B', 'from_b', 'a', 'from_a') AS s, 1 AS id
        """
      Given append query to catalog delta table t_constrained_partial_struct
        """
        SELECT 2 AS id, named_struct('A', 'only_a') AS s
        """
      Given append query to catalog delta table t_constrained_partial_struct fails with DELTA_NOT_NULL_CONSTRAINT_VIOLATED.*column: s\.a
        """
        SELECT 3 AS id, named_struct('B', 'only_b') AS s
        """
      When query
        """
        SELECT id, s.a AS sa, s.b AS sb
        FROM t_constrained_partial_struct
        ORDER BY id
        """
      Then query result ordered
        | id | sa     | sb     |
        | 1  | from_a | from_b |
        | 2  | only_a | NULL   |

    Scenario: Nested TIMESTAMP and TIMESTAMP_NTZ convert wall-clock values in session timeZone
      Given variable location for temporary directory delta_tz_containers
      Given config spark.sql.session.timeZone = America/Los_Angeles
      Given final statement
        """
        DROP TABLE IF EXISTS delta_tz_containers_tbl
        """
      Given statement template
        """
        CREATE TABLE delta_tz_containers_tbl (
          id INT,
          s STRUCT<to_ltz: TIMESTAMP, to_ntz: TIMESTAMP_NTZ>
        )
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES (
          'delta.feature.timestampNtz' = 'supported',
          'delta.minReaderVersion' = '3',
          'delta.minWriterVersion' = '7'
        )
        """
      Given statement
        """
        INSERT INTO delta_tz_containers_tbl
        SELECT 1, named_struct(
          'to_ltz', TIMESTAMP_NTZ '2024-01-15 12:00:00',
          'to_ntz', TIMESTAMP '2024-01-15 20:00:00Z'
        )
        """
      When query
        """
        SELECT
          CAST(s.to_ltz AS STRING) AS ltz_local,
          CAST(s.to_ntz AS STRING) AS ntz_wall
        FROM delta_tz_containers_tbl
        """
      Then query result ordered
        | ltz_local           | ntz_wall            |
        | 2024-01-15 12:00:00 | 2024-01-15 12:00:00 |
