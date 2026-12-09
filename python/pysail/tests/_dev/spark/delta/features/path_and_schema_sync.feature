# SPDX-License-Identifier: Apache-2.0

Feature: Delta Lake Direct Path SQL DML, Catalog Precedence, and Authoritative Schema/Property Refresh

  Rule: Direct SQL path syntax delta.`/path` supports SELECT, INSERT, UPDATE, DELETE, MERGE, and TRUNCATE and raises PATH_NOT_FOUND when absent

    Background:
      Given variable location for temporary directory delta_sql_direct_path
      Given variable missing for temporary directory delta_sql_missing_path

    Scenario: Direct path DML enforces constraints and mutates data on delta.`/path`
      Given statement template
        """
        CREATE TABLE delta_direct_path_seed (
          id INT NOT NULL,
          label STRING
        )
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES ('delta.constraints.positive_id' = 'id > 0')
        """
      Given statement
        """
        DROP TABLE delta_direct_path_seed
        """
      Given statement template
        """
        INSERT INTO delta.`{{ location.string }}` VALUES (1, 'a'), (2, 'b')
        """
      Given statement template with error DELTA_NOT_NULL_CONSTRAINT_VIOLATED
        """
        INSERT INTO delta.`{{ location.string }}` VALUES (NULL, 'null_id')
        """
      Given statement template with error DELTA_VIOLATE_CONSTRAINT_WITH_VALUES
        """
        INSERT INTO delta.`{{ location.string }}` VALUES (0, 'zero_id')
        """
      Given statement template
        """
        UPDATE delta.`{{ location.string }}` SET label = 'b_updated' WHERE id = 2
        """
      Given statement template
        """
        DELETE FROM delta.`{{ location.string }}` WHERE id = 1
        """
      Given statement template
        """
        MERGE INTO delta.`{{ location.string }}` AS t
        USING (SELECT 2 AS id, 'b_merged' AS label UNION ALL SELECT 3 AS id, 'c_new' AS label) AS s
        ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET t.label = s.label
        WHEN NOT MATCHED THEN INSERT (id, label) VALUES (s.id, s.label)
        """
      When query template
        """
        SELECT id, label FROM delta.`{{ location.string }}` ORDER BY id
        """
      Then query result ordered
        | id | label    |
        | 2  | b_merged |
        | 3  | c_new    |
      Given statement template
        """
        INSERT OVERWRITE delta.`{{ location.string }}` VALUES (9, 'overwritten')
        """
      When query template
        """
        SELECT id, label FROM delta.`{{ location.string }}`
        """
      Then query result ordered
        | id | label       |
        | 9  | overwritten |
      Given statement template
        """
        TRUNCATE TABLE delta.`{{ location.string }}`
        """
      When query template
        """
        SELECT count(*) AS cnt FROM delta.`{{ location.string }}`
        """
      Then query result ordered
        | cnt |
        | 0   |

    Scenario: Missing delta.`/path` raises PATH_NOT_FOUND across SELECT, INSERT, UPDATE, DELETE, MERGE, and TRUNCATE
      When query template
        """
        SELECT * FROM delta.`{{ missing.string }}`
        """
      Then query error PATH_NOT_FOUND
      Given statement template with error PATH_NOT_FOUND
        """
        INSERT INTO delta.`{{ missing.string }}` VALUES (1)
        """
      Given statement template with error PATH_NOT_FOUND
        """
        INSERT OVERWRITE delta.`{{ missing.string }}` VALUES (1)
        """
      Given statement template with error PATH_NOT_FOUND
        """
        UPDATE delta.`{{ missing.string }}` SET id = 2
        """
      Given statement template with error PATH_NOT_FOUND
        """
        DELETE FROM delta.`{{ missing.string }}` WHERE id = 1
        """
      Given statement template with error PATH_NOT_FOUND
        """
        MERGE INTO delta.`{{ missing.string }}` AS t
        USING (SELECT 1 AS id) AS s
        ON t.id = s.id
        WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)
        """
      Given statement template with error PATH_NOT_FOUND
        """
        TRUNCATE TABLE delta.`{{ missing.string }}`
        """

  Rule: Non-path 2-part delta.<table_name> resolves against the catalog first without treating bare identifiers as filesystem paths

    Scenario: Catalog database named delta takes precedence for delta.tbl across reads and DML
      Given variable db_location for temporary directory delta_shadow_db_loc
      Given final statement
        """
        DROP DATABASE IF EXISTS delta CASCADE
        """
      Given statement template
        """
        CREATE DATABASE delta LOCATION {{ db_location.sql }}
        """
      Given statement
        """
        CREATE TABLE delta.shadowed_tbl (id INT, note STRING) USING DELTA
        """
      Given statement
        """
        INSERT INTO delta.shadowed_tbl VALUES (1, 'seed'), (2, 'keep')
        """
      Given statement
        """
        UPDATE delta.shadowed_tbl SET note = 'updated' WHERE id = 1
        """
      Given statement
        """
        DELETE FROM delta.shadowed_tbl WHERE id = 2
        """
      Given statement
        """
        MERGE INTO delta.shadowed_tbl AS t
        USING (SELECT 3 AS id, 'merged' AS note) AS s
        ON t.id = s.id
        WHEN NOT MATCHED THEN INSERT (id, note) VALUES (s.id, s.note)
        """
      When query
        """
        SELECT id, note FROM delta.shadowed_tbl ORDER BY id
        """
      Then query result ordered
        | id | note    |
        | 1  | updated |
        | 3  | merged  |
      Given statement
        """
        TRUNCATE TABLE delta.shadowed_tbl
        """
      When query
        """
        SELECT count(*) AS cnt FROM delta.shadowed_tbl
        """
      Then query result ordered
        | cnt |
        | 0   |
      When query
        """
        SELECT * FROM delta.nonexistent_catalog_tbl
        """
      Then query error (?i)not found
      Given statement with error (?i)not found
        """
        TRUNCATE TABLE delta.nonexistent_catalog_tbl
        """

  Rule: Authoritative _delta_log properties govern INSERT, UPDATE, MERGE, and ADD CONSTRAINT after DROP CONSTRAINT

    Scenario: Dropped CHECK constraint is never resurrected from stale catalog properties on INSERT, UPDATE, MERGE, or ADD CONSTRAINT
      Given variable location for temporary directory delta_authoritative_props
      Given final statement
        """
        DROP TABLE IF EXISTS delta_authoritative_props_tbl
        """
      Given statement template
        """
        CREATE TABLE delta_authoritative_props_tbl (
          id INT,
          amount INT
        )
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES ('delta.constraints.pos_amount' = 'amount > 0')
        """
      Given statement
        """
        INSERT INTO delta_authoritative_props_tbl VALUES (1, 10)
        """
      Given statement
        """
        ALTER TABLE delta_authoritative_props_tbl DROP CONSTRAINT pos_amount
        """
      Given statement
        """
        INSERT INTO delta_authoritative_props_tbl VALUES (2, -5)
        """
      Given statement
        """
        UPDATE delta_authoritative_props_tbl SET amount = -20 WHERE id = 1
        """
      Given statement
        """
        MERGE INTO delta_authoritative_props_tbl AS t
        USING (SELECT 2 AS id, -50 AS amount UNION ALL SELECT 3 AS id, -99 AS amount) AS s
        ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET t.amount = s.amount
        WHEN NOT MATCHED THEN INSERT (id, amount) VALUES (s.id, s.amount)
        """
      When query
        """
        SELECT id, amount FROM delta_authoritative_props_tbl ORDER BY id
        """
      Then query result ordered
        | id | amount |
        | 1  | -20    |
        | 2  | -50    |
        | 3  | -99    |
      Given statement
        """
        UPDATE delta_authoritative_props_tbl SET amount = 100
        """
      Given statement
        """
        ALTER TABLE delta_authoritative_props_tbl ADD CONSTRAINT pos_amount CHECK (amount > 0)
        """
      Given statement with error DELTA_VIOLATE_CONSTRAINT_WITH_VALUES
        """
        INSERT INTO delta_authoritative_props_tbl VALUES (4, 0)
        """

    Scenario: Direct path CREATE TABLE, CTAS, INSERT BY NAME, and REPLACE WHERE work while bare 2-part delta.tbl fails as missing schema
      Given variable direct_ddl for temporary directory delta_direct_create_ddl
      Given variable direct_ctas for temporary directory delta_direct_create_ctas
      Given statement with error (?i)(SCHEMA_NOT_FOUND|schema.*delta|database.*delta|not found)
        """
        CREATE TABLE delta.bare_non_path_tbl (id INT) USING DELTA
        """
      Given statement with error (?i)(SCHEMA_NOT_FOUND|schema.*delta|database.*delta|not found)
        """
        CREATE TABLE delta.bare_non_path_pq (id INT) USING PARQUET
        """
      Given statement with error (?i)(TABLE_OR_VIEW_NOT_FOUND|not found)
        """
        INSERT INTO delta.bare_non_path_tbl VALUES (1)
        """
      Given statement template
        """
        CREATE TABLE delta.`{{ direct_ddl.string }}` (id INT, tag STRING) USING DELTA
        """
      Given statement template
        """
        INSERT INTO delta.`{{ direct_ddl.string }}` BY NAME
        SELECT 'first' AS tag, 10 AS id
        """
      Given statement template
        """
        INSERT INTO delta.`{{ direct_ddl.string }}`
        REPLACE WHERE id = 10
        SELECT 10 AS id, 'replaced' AS tag
        """
      When query template
        """
        SELECT id, tag FROM delta.`{{ direct_ddl.string }}`
        """
      Then query result ordered
        | id | tag      |
        | 10 | replaced |
      Given statement template
        """
        CREATE TABLE delta.`{{ direct_ctas.string }}`
        USING DELTA
        AS SELECT 1 AS id, 'seed' AS tag
        """
      When query template
        """
        SELECT id, tag FROM delta.`{{ direct_ctas.string }}`
        """
      Then query result ordered
        | id | tag  |
        | 1  | seed |

    Scenario: Case-sensitive ALTER COLUMN TYPE and SET or DROP DEFAULT reject wrong-case names without mutating _delta_log
      Given variable location for temporary directory delta_cs_alter_atomicity
      Given config spark.sql.caseSensitive = true
      Given final statement
        """
        DROP TABLE IF EXISTS delta_cs_alter_tbl
        """
      Given statement template
        """
        CREATE TABLE delta_cs_alter_tbl (
          Id INT DEFAULT 5
        )
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES (
          'delta.enableTypeWidening' = 'true',
          'delta.feature.allowColumnDefaults' = 'supported'
        )
        """
      Given statement with error (?i)(cannot resolve|does not exist|not found|Id|id)
        """
        ALTER TABLE delta_cs_alter_tbl ALTER COLUMN id TYPE BIGINT
        """
      Given statement with error (?i)(cannot resolve|does not exist|not found|Id|id)
        """
        ALTER TABLE delta_cs_alter_tbl ALTER COLUMN id SET DEFAULT 9
        """
      Given statement with error (?i)(cannot resolve|does not exist|not found|Id|id)
        """
        ALTER TABLE delta_cs_alter_tbl ALTER COLUMN id DROP DEFAULT
        """
      Then delta log latest effective protocol and metadata contains
        | path                                 | value     |
        | metaData.schemaString.fields[0].type | "integer" |
      Given statement
        """
        ALTER TABLE delta_cs_alter_tbl ALTER COLUMN Id TYPE BIGINT
        """
      Given statement
        """
        ALTER TABLE delta_cs_alter_tbl ALTER COLUMN Id SET DEFAULT 9
        """
      Given statement
        """
        INSERT INTO delta_cs_alter_tbl VALUES (DEFAULT)
        """
      When query
        """
        SELECT Id FROM delta_cs_alter_tbl
        """
      Then query result ordered
        | Id |
        | 9  |
