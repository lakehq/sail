# SPDX-License-Identifier: Apache-2.0

Feature: Delta Lake CHECK Constraints

  Rule: CHECK constraints are enforced on writes

    Background:
      Given variable location for temporary directory delta_check_constraints
      Given final statement
        """
        DROP TABLE IF EXISTS delta_check_constraints_test
        """

    Scenario: INSERT rejects false and null CHECK constraint results
      Given statement template
        """
        CREATE TABLE delta_check_constraints_test (
          id INT,
          value STRING
        )
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES ('delta.constraints.positive_id' = 'id > 0')
        """
      Given statement
        """
        INSERT INTO delta_check_constraints_test VALUES (1, 'ok')
        """
      Given statement with error DELTA_VIOLATE_CONSTRAINT_WITH_VALUES
        """
        INSERT INTO delta_check_constraints_test VALUES (0, 'bad')
        """
      Given statement with error DELTA_VIOLATE_CONSTRAINT_WITH_VALUES
        """
        INSERT INTO delta_check_constraints_test VALUES (NULL, 'bad')
        """
      When query
        """
        SELECT id, value FROM delta_check_constraints_test ORDER BY id
        """
      Then query result ordered
        | id | value |
        | 1  | ok    |

    Scenario: ADD CONSTRAINT validates existing data and enforces future writes
      Given statement template
        """
        CREATE TABLE delta_check_constraints_test (
          id INT,
          value STRING
        )
        USING DELTA
        LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_check_constraints_test VALUES (1, 'ok')
        """
      Given statement
        """
        ALTER TABLE delta_check_constraints_test
        ADD CONSTRAINT positive_id CHECK (id > 0)
        """
      Given statement with error DELTA_VIOLATE_CONSTRAINT_WITH_VALUES
        """
        INSERT INTO delta_check_constraints_test VALUES (0, 'bad')
        """
      Then delta log latest effective protocol and metadata matches snapshot for paths
        | path                                                   |
        | protocol.minWriterVersion                              |
        | metaData.configuration['delta.constraints.positive_id'] |

    Scenario: ADD CONSTRAINT rejects existing violating data
      Given statement template
        """
        CREATE TABLE delta_check_constraints_test (
          id INT,
          value STRING
        )
        USING DELTA
        LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_check_constraints_test VALUES (0, 'bad')
        """
      Given statement with error DELTA_NEW_CHECK_CONSTRAINT_VIOLATION
        """
        ALTER TABLE delta_check_constraints_test
        ADD CONSTRAINT positive_id CHECK (id > 0)
        """
      When query
        """
        SELECT id, value FROM delta_check_constraints_test
        """
      Then query result ordered
        | id | value |
        | 0  | bad   |

    Scenario: ADD CONSTRAINT canonicalizes names and rejects case-insensitive duplicates
      Given statement template
        """
        CREATE TABLE delta_check_constraints_test (
          id INT,
          value STRING
        )
        USING DELTA
        LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_check_constraints_test VALUES (1, 'existing')
        """
      Given statement
        """
        ALTER TABLE delta_check_constraints_test
        ADD CONSTRAINT ÄRule_ID CHECK (id > 0)
        """
      Then delta log latest effective protocol and metadata contains
        | path                   | value                                            |
        | metaData.configuration | {"delta.constraints.ärule_id":"id > 0"}       |
      Given statement with error already exists
        """
        ALTER TABLE delta_check_constraints_test
        ADD CONSTRAINT äRULE_id CHECK (id > 1)
        """

    Scenario: Direct mutation of delta.constraints table properties is rejected
      Given statement template
        """
        CREATE TABLE delta_check_constraints_test (
          id INT,
          value STRING
        )
        USING DELTA
        LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_check_constraints_test VALUES (1, 'ok')
        """
      Given statement with error DELTA_ADD_CONSTRAINTS
        """
        ALTER TABLE delta_check_constraints_test
        SET TBLPROPERTIES ('delta.constraints.positive_id' = 'id > 0')
        """

    Scenario: NOT NULL constraints reject nulls and persist non-nullable schema
      Given statement template
        """
        CREATE TABLE delta_check_constraints_test (
          id INT NOT NULL,
          value STRING
        )
        USING DELTA
        LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_check_constraints_test VALUES (1, 'ok')
        """
      Given statement with error DELTA_NOT_NULL_CONSTRAINT_VIOLATED
        """
        INSERT INTO delta_check_constraints_test VALUES (NULL, 'bad')
        """
      Then delta log first commit protocol and metadata matches snapshot for paths
        | path                                    |
        | protocol.minWriterVersion               |
        | metaData.schemaString.fields[0].name    |
        | metaData.schemaString.fields[0].nullable |

  Rule: CHECK constraints are recorded in Delta protocol metadata

    Background:
      Given variable location for temporary directory delta_check_constraints_metadata
      Given final statement
        """
        DROP TABLE IF EXISTS delta_check_constraints_metadata_test
        """

    Scenario: First commit contains the legacy CHECK constraints writer protocol and constraint property
      Given statement template
        """
        CREATE TABLE delta_check_constraints_metadata_test (
          id INT,
          value STRING
        )
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES ('delta.constraints.positive_id' = 'id > 0')
        """
      Given statement
        """
        INSERT INTO delta_check_constraints_metadata_test VALUES (1, 'ok')
        """
      Then delta log first commit protocol and metadata matches snapshot for paths
        | path                                                   |
        | protocol.minWriterVersion                              |
        | metaData.configuration['delta.constraints.positive_id'] |

  Rule: MERGE respects CHECK constraints

    Background:
      Given variable location for temporary directory delta_check_constraints_merge
      Given final statement
        """
        DROP TABLE IF EXISTS delta_check_constraints_merge_test
        """
      Given statement template
        """
        CREATE TABLE delta_check_constraints_merge_test (
          id INT,
          value STRING
        )
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES ('delta.constraints.positive_id' = 'id > 0')
        """
      Given statement
        """
        INSERT INTO delta_check_constraints_merge_test VALUES (1, 'existing')
        """

    Scenario: MERGE insert branch rejects rows that violate CHECK constraints
      Given statement
        """
        CREATE OR REPLACE TEMP VIEW src_check_constraints_merge AS
        SELECT * FROM VALUES
          (0, 'bad')
        AS src(id, value)
        """
      When query
        """
        MERGE INTO delta_check_constraints_merge_test AS t
        USING src_check_constraints_merge AS s
        ON t.id = s.id
        WHEN NOT MATCHED THEN INSERT *
        """
      Then query error DELTA_VIOLATE_CONSTRAINT_WITH_VALUES

  Rule: MERGE respects NOT NULL constraints

    Background:
      Given variable location for temporary directory delta_not_null_merge
      Given final statement
        """
        DROP TABLE IF EXISTS delta_not_null_merge_test
        """
      Given statement template
        """
        CREATE TABLE delta_not_null_merge_test (
          id INT NOT NULL,
          value STRING
        )
        USING DELTA
        LOCATION {{ location.sql }}
        """

    Scenario: MERGE inserts valid rows into a table with a NOT NULL column
      Given statement
        """
        CREATE OR REPLACE TEMP VIEW src_delta_not_null_merge AS
        SELECT 1 AS id, 'valid' AS value
        """
      Given statement
        """
        MERGE INTO delta_not_null_merge_test AS t
        USING src_delta_not_null_merge AS s
        ON t.id = s.id
        WHEN NOT MATCHED THEN INSERT (id, value) VALUES (s.id, s.value)
        """
      When query
        """
        SELECT id, value FROM delta_not_null_merge_test
        """
      Then query result ordered
        | id | value |
        | 1  | valid |

    Scenario: MERGE rejects null values for non-nullable target columns
      Given statement
        """
        CREATE OR REPLACE TEMP VIEW src_delta_not_null_merge AS
        SELECT CAST(NULL AS INT) AS id, 'invalid' AS value
        """
      When query
        """
        MERGE INTO delta_not_null_merge_test AS t
        USING src_delta_not_null_merge AS s
        ON t.id = s.id
        WHEN NOT MATCHED THEN INSERT (id, value) VALUES (s.id, s.value)
        """
      Then query error DELTA_NOT_NULL_CONSTRAINT_VIOLATED.*column: id

  Rule: Partitioned MERGE resolves non-leading NOT NULL columns

    Background:
      Given variable location for temporary directory delta_partitioned_not_null_merge
      Given final statement
        """
        DROP TABLE IF EXISTS delta_partitioned_not_null_merge
        """
      Given final statement
        """
        DROP VIEW IF EXISTS src_delta_partitioned_not_null_merge
        """
      Given statement template
        """
        CREATE TABLE delta_partitioned_not_null_merge (
          day INT,
          id BIGINT NOT NULL,
          value BIGINT
        )
        USING DELTA PARTITIONED BY (day) LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_partitioned_not_null_merge VALUES (0, 1, 10), (1, 2, 20)
        """
      Given statement
        """
        CREATE TEMP VIEW src_delta_partitioned_not_null_merge AS
        SELECT * FROM VALUES
          (1, CAST(1 AS BIGINT), CAST(100 AS BIGINT)),
          (2, CAST(3 AS BIGINT), CAST(300 AS BIGINT)) AS s(day, id, value)
        """

    Scenario: MERGE collects its result while updating partitions and inserting NOT NULL rows
      When query
        """
        MERGE INTO delta_partitioned_not_null_merge AS t
        USING src_delta_partitioned_not_null_merge AS s
        ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET day = s.day, value = s.value
        WHEN NOT MATCHED THEN INSERT (day, id, value) VALUES (s.day, s.id, s.value)
        """
      Then query result collected
        | num_affected_rows | num_updated_rows | num_deleted_rows | num_inserted_rows |
        | 2                 | 1                | 0                | 1                 |
      Then delta log latest commit info contains
        | path                                   | value   |
        | operation                              | "MERGE" |
        | operationMetrics.numTargetRowsUpdated   | 1       |
        | operationMetrics.numTargetRowsInserted  | 1       |
      When query
        """
        SELECT id, day, value FROM delta_partitioned_not_null_merge ORDER BY id
        """
      Then query result collected ordered
        | id | day | value |
        | 1  | 1   | 100   |
        | 2  | 1   | 20    |
        | 3  | 2   | 300   |

    Scenario: MERGE rejects a null update using the visible target name and preserves rows
      When query
        """
        MERGE INTO delta_partitioned_not_null_merge AS t
        USING src_delta_partitioned_not_null_merge AS s
        ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET id = CAST(NULL AS BIGINT), value = s.value
        WHEN NOT MATCHED THEN INSERT (day, id, value) VALUES (s.day, s.id, s.value)
        """
      Then query error DELTA_NOT_NULL_CONSTRAINT_VIOLATED.*column: id
      When query
        """
        SELECT id, day, value FROM delta_partitioned_not_null_merge ORDER BY id
        """
      Then query result collected ordered
        | id | day | value |
        | 1  | 0   | 10    |
        | 2  | 1   | 20    |

  Rule: CHECK constraints can be removed

    Background:
      Given variable location for temporary directory delta_drop_constraint
      Given final statement
        """
        DROP TABLE IF EXISTS delta_check_constraints_test
        """

    Scenario: DROP CONSTRAINT removes enforcement and respects IF EXISTS
      Given statement template
        """
        CREATE TABLE delta_check_constraints_test (id INT) USING DELTA
        LOCATION {{ location.sql }}
        """
      Given statement
        """
        ALTER TABLE delta_check_constraints_test ADD CONSTRAINT positive_id CHECK (id > 0)
        """
      Given statement with error DELTA_VIOLATE_CONSTRAINT_WITH_VALUES
        """
        INSERT INTO delta_check_constraints_test VALUES (-1)
        """
      Given statement
        """
        ALTER TABLE delta_check_constraints_test DROP CONSTRAINT POSITIVE_ID
        """
      Given statement
        """
        INSERT INTO delta_check_constraints_test VALUES (-1)
        """
      Given statement
        """
        ALTER TABLE delta_check_constraints_test DROP CONSTRAINT IF EXISTS positive_id
        """
      Given statement with error does not exist
        """
        ALTER TABLE delta_check_constraints_test DROP CONSTRAINT positive_id
        """
      When query
        """
        SELECT id FROM delta_check_constraints_test
        """
      Then query result
        | id |
        | -1 |

  Rule: Reserved constraint names, NULL existing rows, and dependent type evolution

    Scenario: ADD CONSTRAINT rejects reserved __CHAR_VARCHAR_STRING_LENGTH_CHECK__ and existing NULL evaluations
      Given variable location for temporary directory delta_check_reserved_and_null
      Given final statement
        """
        DROP TABLE IF EXISTS delta_check_reserved_and_null
        """
      Given statement template
        """
        CREATE TABLE delta_check_reserved_and_null (
          id INT,
          amount INT
        )
        USING DELTA
        LOCATION {{ location.sql }}
        """
      Given statement with error (?i)__CHAR_VARCHAR_STRING_LENGTH_CHECK__
        """
        ALTER TABLE delta_check_reserved_and_null
        ADD CONSTRAINT __char_varchar_string_length_check__ CHECK (id > 0)
        """
      Given statement
        """
        INSERT INTO delta_check_reserved_and_null VALUES (1, NULL)
        """
      Given statement with error DELTA_NEW_CHECK_CONSTRAINT_VIOLATION
        """
        ALTER TABLE delta_check_reserved_and_null
        ADD CONSTRAINT amount_positive CHECK (amount > 0)
        """

    Scenario: mergeSchema widens unreferenced columns on tables with CHECK constraints
      Given variable location for temporary directory delta_check_merge_type_evo
      Given final statement
        """
        DROP TABLE IF EXISTS delta_check_merge_type_evo
        """
      Given statement template
        """
        CREATE TABLE delta_check_merge_type_evo (
          checked_id INT,
          free_val INT
        )
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES (
          'delta.enableTypeWidening' = 'true',
          'delta.constraints.chk_id' = 'checked_id > 0'
        )
        """
      Given statement
        """
        INSERT INTO delta_check_merge_type_evo VALUES (1, 10)
        """
      Given append query to delta table in location with mergeSchema
        """
        SELECT 2 AS checked_id, CAST(3000000000 AS BIGINT) AS free_val
        """
      Then delta log latest effective protocol and metadata contains
        | path                                 | value  |
        | metaData.schemaString.fields[1].type | "long" |
      When query template
        """
        SELECT checked_id, free_val FROM delta.`{{ location.string }}` ORDER BY checked_id
        """
      Then query result ordered
        | checked_id | free_val   |
        | 1          | 10         |
        | 2          | 3000000000 |
