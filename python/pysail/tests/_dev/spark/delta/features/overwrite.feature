# SPDX-License-Identifier: Apache-2.0

Feature: Delta Lake Overwrite

  Rule: Conditional overwrite resolves mapped data columns

    Scenario Outline: REPLACE WHERE preserves rows across mapped scan modes
      Given variable location for temporary directory delta_mapped_replace_where
      Given final statement
        """
        DROP TABLE IF EXISTS delta_mapped_replace_where
        """
      Given statement template
        """
        CREATE TABLE delta_mapped_replace_where (day INT, id BIGINT, value BIGINT)
        USING DELTA PARTITIONED BY (day) LOCATION {{ location.sql }}
        OPTIONS (metadataAsDataRead '<metadata_scan>')
        TBLPROPERTIES (
          'delta.columnMapping.mode' = '<mapping_mode>',
          'delta.dataSkippingNumIndexedCols' = '<indexed_columns>'
        )
        """
      Given statement
        """
        INSERT INTO delta_mapped_replace_where VALUES (0, 1, 10), (0, 100, 1000)
        """
      Given statement
        """
        INSERT INTO delta_mapped_replace_where VALUES (NULL, 2, 20), (NULL, 200, 2000)
        """
      Given statement
        """
        INSERT INTO delta_mapped_replace_where VALUES (2, 300, 3000)
        """
      Given statement
        """
        INSERT INTO delta_mapped_replace_where REPLACE WHERE id < 50
        SELECT * FROM VALUES (2, 10, -10), (2, 20, -20) AS s(day, id, value)
        """
      Then delta log latest commit info contains
        | path                     | value       |
        | operation                | "WRITE"     |
        | operationParameters.mode | "Overwrite" |
      When query template
        """
        SELECT id, day, value FROM delta.`{{ location.string }}` ORDER BY id
        """
      Then query result collected ordered
        | id  | day  | value |
        | 10  | 2    | -10   |
        | 20  | 2    | -20   |
        | 100 | 0    | 1000  |
        | 200 | NULL | 2000  |
        | 300 | 2    | 3000  |
      When query
        """
        SELECT id, day, value FROM delta_mapped_replace_where ORDER BY id
        """
      Then query result collected ordered
        | id  | day  | value |
        | 10  | 2    | -10   |
        | 20  | 2    | -20   |
        | 100 | 0    | 1000  |
        | 200 | NULL | 2000  |
        | 300 | 2    | 3000  |

      Examples:
        | mapping_mode | indexed_columns | metadata_scan |
        | name         | 32              | false         |
        | name         | 0               | false         |
        | name         | 32              | true          |
        | id           | 32              | false         |
        | id           | 32              | true          |

  Rule: Overwrite and conditional overwrite (REPLACE WHERE)
    Background:
      Given variable location for temporary directory delta_overwrite
      Given final statement
        """
        DROP TABLE IF EXISTS delta_overwrite_basic
        """
      Given statement template
        """
        CREATE TABLE delta_overwrite_basic (
          id BIGINT,
          category STRING,
          value BIGINT
        )
        USING DELTA LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_overwrite_basic
        SELECT * FROM VALUES
          (1, 'A', 10),
          (2, 'B', 20),
          (3, 'A', 30),
          (4, 'B', 40)
        AS tab(id, category, value)
        """

    @sail-bug
    Scenario: Conditional overwrite rejects a non-deterministic predicate before writing
      When query
        """
        INSERT INTO delta_overwrite_basic
        REPLACE WHERE rand(0) > 0.5 AND id > 0
        SELECT * FROM VALUES (5, 'A', 100) AS tab(id, category, value)
        """
      Then query error Non-deterministic expressions are not allowed in OVERWRITE conditions
      When query
        """
        SELECT id, category, value FROM delta_overwrite_basic ORDER BY id
        """
      Then query result ordered
        | id | category | value |
        | 1  | A        | 10    |
        | 2  | B        | 20    |
        | 3  | A        | 30    |
        | 4  | B        | 40    |

    Scenario: EXPLAIN plan for conditional overwrite (REPLACE WHERE category = 'A')
      When query
        """
        EXPLAIN
        INSERT INTO delta_overwrite_basic
        REPLACE WHERE category = 'A'
        SELECT * FROM VALUES
          (5, 'A', 100),
          (6, 'A', 200)
        AS tab(id, category, value)
        """
      Then query plan matches snapshot

    Scenario: Conditional overwrite keeps non-matching rows (REPLACE WHERE)
      Given statement
        """
        INSERT INTO delta_overwrite_basic
        REPLACE WHERE category = 'A'
        SELECT * FROM VALUES
          (5, 'A', 100),
          (6, 'A', 200)
        AS tab(id, category, value)
        """
      Then delta log latest commit info matches snapshot
      When query
        """
        SELECT id, category, value FROM delta_overwrite_basic ORDER BY id
        """
      Then query result ordered
        | id | category | value |
        | 2  | B        | 20    |
        | 4  | B        | 40    |
        | 5  | A        | 100   |
        | 6  | A        | 200   |

    Scenario: EXPLAIN plan for full conditional overwrite (REPLACE WHERE id >= CAST(0 AS BIGINT))
      When query
        """
        EXPLAIN
        INSERT INTO delta_overwrite_basic
        REPLACE WHERE id >= CAST(0 AS BIGINT)
        SELECT * FROM VALUES
          (10, 'C', 999),
          (11, 'D', 111)
        AS tab(id, category, value)
        """
      Then query plan matches snapshot

    Scenario: Conditional overwrite can replace all rows (REPLACE WHERE id >= CAST(0 AS BIGINT))
      Given statement
        """
        INSERT INTO delta_overwrite_basic
        REPLACE WHERE id >= CAST(0 AS BIGINT)
        SELECT * FROM VALUES
          (10, 'C', 999),
          (11, 'D', 111)
        AS tab(id, category, value)
        """
      Then delta log latest commit info matches snapshot
      When query
        """
        SELECT id, category, value FROM delta_overwrite_basic ORDER BY id
        """
      Then query result ordered
        | id | category | value |
        | 10 | C        | 999   |
        | 11 | D        | 111   |

  Rule: Schema overwrite can change partition metadata
    Background:
      Given variable location for temporary directory delta_overwrite_partition_schema
      Given final statement
        """
        DROP TABLE IF EXISTS delta_overwrite_partition_schema
        """

    Scenario: CREATE OR REPLACE TABLE updates Delta partition columns
      Given statement template
        """
        CREATE TABLE delta_overwrite_partition_schema
        USING DELTA
        PARTITIONED BY (id)
        LOCATION {{ location.sql }}
        AS SELECT * FROM VALUES
          (1, 'Alice'),
          (2, 'Bob')
        AS t(id, name)
        """
      Given statement template
        """
        CREATE OR REPLACE TABLE delta_overwrite_partition_schema
        USING DELTA
        PARTITIONED BY (name)
        OPTIONS (overwriteSchema 'true')
        LOCATION {{ location.sql }}
        AS SELECT * FROM VALUES
          (1, 'Alice'),
          (2, 'Bob')
        AS t(id, name)
        """
      Then delta log latest effective protocol and metadata contains
        | path                      | value    |
        | metaData.partitionColumns | ["name"] |
      When query
        """
        SELECT id, name FROM delta_overwrite_partition_schema ORDER BY id
        """
      Then query result ordered
        | id | name  |
        | 1  | Alice |
        | 2  | Bob   |

    Scenario: CREATE OR REPLACE TABLE can remove Delta partition columns
      Given statement template
        """
        CREATE TABLE delta_overwrite_partition_schema
        USING DELTA
        PARTITIONED BY (name)
        LOCATION {{ location.sql }}
        AS SELECT * FROM VALUES
          (1, 'Alice'),
          (2, 'Bob')
        AS t(id, name)
        """
      Given statement template
        """
        CREATE OR REPLACE TABLE delta_overwrite_partition_schema
        USING DELTA
        OPTIONS (overwriteSchema 'true')
        LOCATION {{ location.sql }}
        AS SELECT * FROM VALUES
          (3, 'Carol'),
          (4, 'Dave')
        AS t(id, name)
        """
      Then delta log latest effective protocol and metadata contains
        | path                      | value |
        | metaData.partitionColumns | []    |
      When query
        """
        SELECT id, name FROM delta_overwrite_partition_schema ORDER BY id
        """
      Then query result ordered
        | id | name  |
        | 3  | Carol |
        | 4  | Dave  |

  Rule: Query-derived schemas normalize to nullable while explicit DDL preserves NOT NULL and validates unmapped names

    Scenario: CTAS stores nullable top-level and nested struct fields while explicit DDL preserves NOT NULL
      Given variable location for temporary directory delta_ctas_as_nullable
      Given variable location_ddl for temporary directory delta_ddl_not_null
      Given final statement
        """
        DROP TABLE IF EXISTS delta_ctas_as_nullable
        """
      Given final statement
        """
        DROP TABLE IF EXISTS delta_ddl_not_null
        """
      Given statement template
        """
        CREATE TABLE delta_ctas_as_nullable
        USING DELTA
        LOCATION {{ location.sql }}
        AS SELECT 1 AS id, named_struct('a', 2, 'b', 'hello') AS payload
        """
      Then delta log first commit protocol and metadata contains
        | path                                                  | value |
        | metaData.schemaString.fields[0].nullable              | true  |
        | metaData.schemaString.fields[1].nullable              | true  |
        | metaData.schemaString.fields[1].type.fields[0].nullable | true |
        | metaData.schemaString.fields[1].type.fields[1].nullable | true |
      Given statement template
        """
        CREATE TABLE delta_ddl_not_null (
          id INT NOT NULL,
          payload STRUCT<a: INT NOT NULL> NOT NULL
        )
        USING DELTA
        LOCATION {{ location_ddl.sql }}
        """
      Given statement
        """
        INSERT INTO delta_ddl_not_null VALUES (1, named_struct('a', 10))
        """
      When query
        """
        SELECT id, payload.a AS a FROM delta_ddl_not_null
        """
      Then query result ordered
        | id | a  |
        | 1  | 10 |

    Scenario: Unmapped Delta tables reject invalid characters in column names across CREATE, mergeSchema, and overwriteSchema
      Given variable location for temporary directory delta_unmapped_invalid_chars
      Given variable location_valid for temporary directory delta_unmapped_evolve_invalid_chars
      Given final statement
        """
        DROP TABLE IF EXISTS delta_unmapped_invalid_chars
        """
      Given final statement
        """
        DROP TABLE IF EXISTS delta_unmapped_valid
        """
      Given statement template with error DELTA_INVALID_CHARACTERS_IN_COLUMN_NAMES
        """
        CREATE TABLE delta_unmapped_invalid_chars (
          `bad col` INT
        )
        USING DELTA
        LOCATION {{ location.sql }}
        """
      Given statement template
        """
        CREATE TABLE delta_unmapped_valid (
          id INT
        )
        USING DELTA
        LOCATION {{ location_valid.sql }}
        """
      Given statement
        """
        INSERT INTO delta_unmapped_valid VALUES (1)
        """
      Given append query to delta table in location_valid with mergeSchema fails with DELTA_INVALID_CHARACTERS_IN_COLUMN_NAMES
        """
        SELECT 2 AS id, 3 AS `bad col`
        """
      Given overwrite query to delta table in location_valid with overwriteSchema fails with DELTA_INVALID_CHARACTERS_IN_COLUMN_NAMES
        """
        SELECT 1 AS `bad col`
        """
      When query
        """
        SELECT id FROM delta_unmapped_valid
        """
      Then query result ordered
        | id |
        | 1  |

    Scenario: Plain (1, 2) tables auto-upgrade VariantType on mergeSchema and overwriteSchema while variantType-preview is preserved
      Given variable location for temporary directory delta_plain_variant_upgrade_merge
      Given variable loc_ovw for temporary directory delta_plain_variant_upgrade_ovw
      Given variable loc_prev for temporary directory delta_preview_variant_preserve
      Given final statement
        """
        DROP TABLE IF EXISTS delta_plain_variant_merge_tbl
        """
      Given final statement
        """
        DROP TABLE IF EXISTS delta_plain_variant_ovw_tbl
        """
      Given final statement
        """
        DROP TABLE IF EXISTS delta_preview_variant_tbl
        """
      Given statement template
        """
        CREATE TABLE delta_plain_variant_merge_tbl (id INT)
        USING DELTA
        LOCATION {{ location.sql }}
        """
      Then delta log first commit protocol and metadata contains
        | path                      | value |
        | protocol.minReaderVersion | 1     |
        | protocol.minWriterVersion | 2     |
      Given append query to delta table in location with mergeSchema
        """
        SELECT 1 AS id, parse_json('{"m":1}') AS v
        """
      Then delta log latest effective protocol and metadata contains
        | path                      | value           |
        | protocol.minReaderVersion | 3               |
        | protocol.minWriterVersion | 7               |
        | protocol.readerFeatures   | ["variantType"] |
      When query template
        """
        SELECT id, to_json(v) AS vj FROM delta.`{{ location.string }}`
        """
      Then query result ordered
        | id | vj      |
        | 1  | {"m":1} |
      Given statement template
        """
        CREATE TABLE delta_plain_variant_ovw_tbl (id INT)
        USING DELTA
        LOCATION {{ loc_ovw.sql }}
        """
      Given overwrite query to delta table in loc_ovw with overwriteSchema
        """
        SELECT 2 AS id, parse_json('{"o":2}') AS v
        """
      When query template
        """
        SELECT id, to_json(v) AS vj FROM delta.`{{ loc_ovw.string }}`
        """
      Then query result ordered
        | id | vj      |
        | 2  | {"o":2} |
      Given statement template
        """
        CREATE TABLE delta_preview_variant_tbl (id INT, v1 VARIANT)
        USING DELTA
        LOCATION {{ loc_prev.sql }}
        TBLPROPERTIES ('delta.feature.variantType-preview' = 'supported')
        """
      Given append query to delta table in loc_prev with mergeSchema
        """
        SELECT 1 AS id, parse_json('1') AS v1, parse_json('2') AS v2
        """
      When query template
        """
        SELECT id, to_json(v1) AS j1, to_json(v2) AS j2 FROM delta.`{{ loc_prev.string }}`
        """
      Then query result ordered
        | id | j1 | j2 |
        | 1  | 1  | 2  |

    Scenario: Appending non-nullable literals with mergeSchema evolves nullable fields and reads NULL for prior rows
      Given variable location for temporary directory delta_merge_literal_null_unmapped
      Given variable loc_cm for temporary directory delta_merge_literal_null_cm
      Given final statement
        """
        DROP TABLE IF EXISTS delta_merge_literal_unmapped_tbl
        """
      Given final statement
        """
        DROP TABLE IF EXISTS delta_merge_literal_cm_tbl
        """
      Given statement template
        """
        CREATE TABLE delta_merge_literal_unmapped_tbl (id INT)
        USING DELTA
        LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_merge_literal_unmapped_tbl VALUES (1)
        """
      Given append query to delta table in location with mergeSchema
        """
        SELECT 2 AS id, 99 AS b, named_struct('k', 7) AS s
        """
      Then delta log latest effective protocol and metadata contains
        | path                                                   | value |
        | metaData.schemaString.fields[1].nullable               | true  |
        | metaData.schemaString.fields[2].nullable               | true  |
        | metaData.schemaString.fields[2].type.fields[0].nullable | true |
      When query template
        """
        SELECT id, b, s.k AS sk FROM delta.`{{ location.string }}` ORDER BY id
        """
      Then query result ordered
        | id | b    | sk   |
        | 1  | NULL | NULL |
        | 2  | 99   | 7    |
      Given statement template
        """
        CREATE TABLE delta_merge_literal_cm_tbl (id INT)
        USING DELTA
        LOCATION {{ loc_cm.sql }}
        TBLPROPERTIES ('delta.columnMapping.mode' = 'name')
        """
      Given statement
        """
        INSERT INTO delta_merge_literal_cm_tbl VALUES (1)
        """
      Given append query to delta table in loc_cm with mergeSchema
        """
        SELECT 2 AS id, 99 AS b, named_struct('k', 7) AS s
        """
      When query template
        """
        SELECT id, b, s.k AS sk FROM delta.`{{ loc_cm.string }}` ORDER BY id
        """
      Then query result ordered
        | id | b    | sk   |
        | 1  | NULL | NULL |
        | 2  | 99   | 7    |

