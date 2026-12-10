# SPDX-License-Identifier: Apache-2.0

Feature: Unity Catalog table operations

  Background:
    Given variable storage for temporary directory unity_external
    Given statement
      """
      CREATE SCHEMA IF NOT EXISTS unity_table_test
      """
    Given final statement
      """
      DROP SCHEMA IF EXISTS unity_table_test CASCADE
      """

  Scenario: Create a table with complex column types
    Given statement template
      """
      CREATE TABLE unity_table_test.t1 (
        foo STRING,
        bar ARRAY<STRUCT<a: STRING, b: INT>> NOT NULL COMMENT 'meow',
        baz MAP<STRING, INT>,
        mew STRUCT<a: STRING, b: INT>
      )
      USING delta
      COMMENT 'peow'
      LOCATION '{{ storage.file_uri }}/custom/path/meow'
      """
    When query
      """
      SHOW TABLES IN unity_table_test LIKE 't1'
      """
    Then query result
      | database                           | tableName | isTemporary |
      | sail_test_catalog.unity_table_test | t1        | false       |

  Scenario: Create duplicate table fails
    Given statement template
      """
      CREATE TABLE unity_table_test.dup_t (id INT)
      USING delta
      LOCATION '{{ storage.file_uri }}/dup_test'
      """
    Given statement template with error .*
      """
      CREATE TABLE unity_table_test.dup_t (id INT)
      USING delta
      LOCATION '{{ storage.file_uri }}/dup_test2'
      """

  Scenario: Create table with IF NOT EXISTS does not raise error
    Given statement template
      """
      CREATE TABLE unity_table_test.ine_t (id INT)
      USING delta
      COMMENT 'original'
      LOCATION '{{ storage.file_uri }}/ine_test'
      """
    Given statement template
      """
      CREATE TABLE IF NOT EXISTS unity_table_test.ine_t (id INT)
      USING delta
      COMMENT 'new comment'
      LOCATION '{{ storage.file_uri }}/ine_test2'
      """
    When query
      """
      SHOW TABLES IN unity_table_test LIKE 'ine_t'
      """
    Then query result
      | database                           | tableName | isTemporary |
      | sail_test_catalog.unity_table_test | ine_t     | false       |

  Scenario: Create a partitioned table
    Given statement template
      """
      CREATE TABLE unity_table_test.t2 (
        foo STRING,
        bar INT NOT NULL COMMENT 'meow',
        baz BOOLEAN
      )
      USING delta
      COMMENT 'test table'
      PARTITIONED BY (baz)
      LOCATION '{{ storage.file_uri }}/custom/path/meow2'
      TBLPROPERTIES (owner = 'mr. meow', team = 'data-eng')
      """
    When query
      """
      SHOW TABLES IN unity_table_test LIKE 't2'
      """
    Then query result
      | database                           | tableName | isTemporary |
      | sail_test_catalog.unity_table_test | t2        | false       |

  Scenario: Describe existing table shows columns
    Given statement template
      """
      CREATE TABLE unity_table_test.get_t (
        foo STRING,
        bar INT NOT NULL COMMENT 'meow',
        baz BOOLEAN
      )
      USING delta
      COMMENT 'test table'
      PARTITIONED BY (baz)
      LOCATION '{{ storage.file_uri }}/custom/path/get_test'
      TBLPROPERTIES (owner = 'mr. meow', team = 'data-eng')
      """
    When query
      """
      SHOW TABLES IN unity_table_test LIKE 'get_t'
      """
    Then query result
      | database                           | tableName | isTemporary |
      | sail_test_catalog.unity_table_test | get_t     | false       |

  Scenario: Describe non-existent table raises error
    When query
      """
      DESCRIBE TABLE unity_table_test.nonexistent_t
      """
    Then query error .*

  Scenario: List tables in a schema
    Given statement template
      """
      CREATE TABLE unity_table_test.list_t1 (id INT)
      USING delta
      LOCATION '{{ storage.file_uri }}/list_t1'
      """
    Given statement template
      """
      CREATE TABLE unity_table_test.list_t2 (id INT)
      USING delta
      LOCATION '{{ storage.file_uri }}/list_t2'
      """
    When query
      """
      SHOW TABLES IN unity_table_test
      """
    Then query result
      | database                           | tableName | isTemporary |
      | sail_test_catalog.unity_table_test | list_t1   | false       |
      | sail_test_catalog.unity_table_test | list_t2   | false       |

  Scenario: List tables in empty schema returns no rows
    Given statement
      """
      CREATE SCHEMA IF NOT EXISTS empty_table_schema_unity
      """
    Given final statement
      """
      DROP SCHEMA IF EXISTS empty_table_schema_unity
      """
    When query
      """
      SHOW TABLES IN empty_table_schema_unity
      """
    Then query result
      | database | tableName | isTemporary |

  Scenario: Drop existing table removes it
    Given statement template
      """
      CREATE TABLE unity_table_test.drop_me (id INT)
      USING delta
      LOCATION '{{ storage.file_uri }}/drop_me'
      """
    Given final statement
      """
      DROP TABLE IF EXISTS unity_table_test.drop_me
      """
    Given statement
      """
      DROP TABLE unity_table_test.drop_me
      """
    When query
      """
      DESCRIBE TABLE unity_table_test.drop_me
      """
    Then query error .*

  Scenario: Drop non-existent table fails
    Given statement with error .*
      """
      DROP TABLE unity_table_test.nonexistent_drop_t
      """

  Scenario: Drop non-existent table with IF EXISTS does not raise error
    Given statement
      """
      DROP TABLE IF EXISTS unity_table_test.nonexistent_drop_t
      """

  Scenario: Describe table shows column metadata and comment
    Given statement template
      """
      CREATE TABLE unity_table_test.describe_t (
        foo STRING,
        bar INT NOT NULL COMMENT 'meow',
        baz BOOLEAN
      )
      USING delta
      COMMENT 'test table'
      PARTITIONED BY (baz)
      LOCATION '{{ storage.file_uri }}/custom/path/describe_test'
      TBLPROPERTIES (owner = 'mr. meow', team = 'data-eng')
      """
    When query
      """
      DESCRIBE TABLE unity_table_test.describe_t
      """
    Then query result has row where "col_name" is "foo"
    Then query result has row where "col_name" is "bar"
    Then query result has row where "col_name" is "baz"
    Then query result row where "col_name" is "foo" has "data_type" equal to "string"
    Then query result row where "col_name" is "bar" has "data_type" equal to "int"
    Then query result row where "col_name" is "baz" has "data_type" equal to "boolean"
    Then query result row where "col_name" is "bar" has "comment" equal to "meow"

  Scenario: Describe table shows complex column types
    Given statement template
      """
      CREATE TABLE unity_table_test.describe_complex_t (
        foo STRING,
        bar ARRAY<STRUCT<a: STRING, b: INT>> NOT NULL COMMENT 'meow',
        baz MAP<STRING, INT>,
        mew STRUCT<a: STRING, b: INT>
      )
      USING delta
      COMMENT 'peow'
      LOCATION '{{ storage.file_uri }}/custom/path/describe_complex'
      """
    When query
      """
      DESCRIBE TABLE unity_table_test.describe_complex_t
      """
    Then query result has row where "col_name" is "foo"
    Then query result has row where "col_name" is "bar"
    Then query result has row where "col_name" is "baz"
    Then query result has row where "col_name" is "mew"
    Then query result row where "col_name" is "bar" has "data_type" containing "array"
    Then query result row where "col_name" is "bar" has "data_type" containing "struct"
    Then query result row where "col_name" is "baz" has "data_type" containing "map"
    Then query result row where "col_name" is "mew" has "data_type" containing "struct"
    Then query result row where "col_name" is "bar" has "comment" equal to "meow"

  Scenario: Create table with storage OPTIONS
    Given statement template
      """
      CREATE TABLE unity_table_test.opts_t (
        foo STRING,
        bar INT,
        baz BOOLEAN
      )
      USING delta
      COMMENT 'with options'
      PARTITIONED BY (baz)
      OPTIONS (key1 = 'value1')
      LOCATION '{{ storage.file_uri }}/custom/path/opts'
      TBLPROPERTIES (owner = 'mr. meow', team = 'data-eng')
      """
    When query
      """
      SHOW TABLES IN unity_table_test LIKE 'opts_t'
      """
    Then query result
      | database                           | tableName | isTemporary |
      | sail_test_catalog.unity_table_test | opts_t    | false       |

  Scenario: Create table with primitive numeric and boolean types
    Given statement template
      """
      CREATE TABLE unity_table_test.prim_num_t (
        c_int INT,
        c_bigint BIGINT,
        c_float FLOAT,
        c_double DOUBLE,
        c_bool BOOLEAN
      )
      USING delta
      LOCATION '{{ storage.file_uri }}/custom/path/prim_num'
      """
    When query
      """
      DESCRIBE TABLE unity_table_test.prim_num_t
      """
    Then query result row where "col_name" is "c_int" has "data_type" equal to "int"
    Then query result row where "col_name" is "c_bigint" has "data_type" equal to "bigint"
    Then query result row where "col_name" is "c_float" has "data_type" equal to "float"
    Then query result row where "col_name" is "c_double" has "data_type" equal to "double"
    Then query result row where "col_name" is "c_bool" has "data_type" equal to "boolean"

  Scenario: Create table with string, binary, and decimal types
    Given statement template
      """
      CREATE TABLE unity_table_test.prim_str_t (
        c_str STRING,
        c_bin BINARY,
        c_dec DECIMAL(10, 2)
      )
      USING delta
      LOCATION '{{ storage.file_uri }}/custom/path/prim_str'
      """
    When query
      """
      DESCRIBE TABLE unity_table_test.prim_str_t
      """
    Then query result row where "col_name" is "c_str" has "data_type" equal to "string"
    Then query result row where "col_name" is "c_bin" has "data_type" equal to "binary"
    Then query result row where "col_name" is "c_dec" has "data_type" containing "decimal"

  Scenario: Create table with date and timestamp types
    Given statement template
      """
      CREATE TABLE unity_table_test.prim_time_t (
        c_date DATE,
        c_ts TIMESTAMP
      )
      USING delta
      LOCATION '{{ storage.file_uri }}/custom/path/prim_time'
      """
    When query
      """
      DESCRIBE TABLE unity_table_test.prim_time_t
      """
    Then query result row where "col_name" is "c_date" has "data_type" equal to "date"
    Then query result row where "col_name" is "c_ts" has "data_type" containing "timestamp"

  Scenario: Dropping one table does not affect sibling tables
    Given statement template
      """
      CREATE TABLE unity_table_test.sib_a (id INT)
      USING delta
      LOCATION '{{ storage.file_uri }}/sib_a'
      """
    Given statement template
      """
      CREATE TABLE unity_table_test.sib_b (id INT)
      USING delta
      LOCATION '{{ storage.file_uri }}/sib_b'
      """
    Given statement
      """
      DROP TABLE unity_table_test.sib_a
      """
    When query
      """
      SHOW TABLES IN unity_table_test LIKE 'sib_a'
      """
    Then query result
      | database | tableName | isTemporary |
    When query
      """
      SHOW TABLES IN unity_table_test LIKE 'sib_b'
      """
    Then query result
      | database                           | tableName | isTemporary |
      | sail_test_catalog.unity_table_test | sib_b     | false       |

  Scenario: Table operations with dashes in the schema and table names
    Given statement
      """
      CREATE SCHEMA IF NOT EXISTS `dash-table-schema-unity`
      """
    Given final statement
      """
      DROP SCHEMA IF EXISTS `dash-table-schema-unity` CASCADE
      """
    Given statement template
      """
      CREATE TABLE `dash-table-schema-unity`.`dash-table` (id INT)
      USING delta
      LOCATION '{{ storage.file_uri }}/dash_table'
      """
    Given statement
      """
      INSERT INTO `dash-table-schema-unity`.`dash-table` VALUES (1), (2)
      """
    When query
      """
      SELECT id FROM `dash-table-schema-unity`.`dash-table` ORDER BY id
      """
    Then query result ordered
      | id |
      | 1  |
      | 2  |
    When query
      """
      SHOW TABLES IN `dash-table-schema-unity`
      """
    Then query result
      | database                                    | tableName  | isTemporary |
      | sail_test_catalog.`dash-table-schema-unity` | dash-table | false       |
    Given statement
      """
      DROP TABLE `dash-table-schema-unity`.`dash-table`
      """
    When query
      """
      SHOW TABLES IN `dash-table-schema-unity`
      """
    Then query result
      | database | tableName | isTemporary |

  Scenario: External Delta table reads and VERSION AS OF use authoritative Delta log after schema evolution
    Given Unity Catalog Delta REST API is available
    Given statement template
      """
      CREATE TABLE unity_table_test.ext_evolve_t (
        id INT COMMENT 'pk'
      )
      USING delta
      LOCATION '{{ storage.file_uri }}/ext_evolve_t'
      """
    Given statement
      """
      INSERT INTO unity_table_test.ext_evolve_t VALUES (1)
      """
    Given statement
      """
      ALTER TABLE unity_table_test.ext_evolve_t ADD COLUMNS (tag STRING COMMENT 'evolved tag')
      """
    Given statement
      """
      INSERT INTO unity_table_test.ext_evolve_t VALUES (2, 'v2')
      """
    When query
      """
      SELECT id, tag FROM unity_table_test.ext_evolve_t ORDER BY id
      """
    Then query result ordered
      | id | tag  |
      | 1  | NULL |
      | 2  | v2   |
    When query
      """
      SELECT id FROM unity_table_test.ext_evolve_t VERSION AS OF 1 ORDER BY id
      """
    Then query result ordered
      | id |
      | 1  |
    When query
      """
      DESCRIBE TABLE unity_table_test.ext_evolve_t
      """
    Then query result ordered
      | col_name | data_type | comment     |
      | id       | int       | pk          |
      | tag      | string    | evolved tag |

  Scenario: Registering existing external Delta directory syncs non-trailing partitions, comments, and properties
    Given Unity Catalog Delta REST API is available
    Given statement template
      """
      CREATE TABLE unity_table_test.ext_reg_seed (
        p STRING COMMENT 'partition col',
        id INT COMMENT 'id col'
      )
      USING delta
      PARTITIONED BY (p)
      COMMENT 'seeded external delta'
      LOCATION '{{ storage.file_uri }}/ext_reg_shared'
      TBLPROPERTIES ('custom.seed' = 'from_log', 'custom.override' = 'log_wins')
      """
    Given statement
      """
      INSERT INTO unity_table_test.ext_reg_seed VALUES ('east', 10), ('west', 20)
      """
    Given statement template
      """
      CREATE TABLE unity_table_test.ext_reg_inferred
      USING delta
      OPTIONS ('custom.override' = 'from_option', 'custom.opt_only' = 'kept')
      LOCATION '{{ storage.file_uri }}/ext_reg_shared'
      """
    When query
      """
      SELECT p, id FROM unity_table_test.ext_reg_inferred ORDER BY id
      """
    Then query result ordered
      | p    | id |
      | east | 10 |
      | west | 20 |
    When query
      """
      DESCRIBE TABLE unity_table_test.ext_reg_inferred
      """
    Then query result ordered
      | col_name | data_type | comment       |
      | p        | string    | partition col |
      | id       | int       | id col        |
    When query
      """
      DESCRIBE TABLE EXTENDED unity_table_test.ext_reg_inferred
      """
    Then query result row where "col_name" is "Comment" has "data_type" equal to "seeded external delta"
    Then query result row where "col_name" is "Table Properties" has "data_type" containing "custom.seed=from_log"
    Then query result row where "col_name" is "Table Properties" has "data_type" containing "custom.override=log_wins"
    Given statement template with error (?i)different schema
      """
      CREATE TABLE unity_table_test.ext_reg_mismatch (
        p STRING,
        id INT
      )
      USING delta
      PARTITIONED BY (p)
      LOCATION '{{ storage.file_uri }}/ext_reg_shared'
      """
    Given statement template
      """
      CREATE TABLE unity_table_test.ext_reg_explicit (
        p STRING COMMENT 'partition col',
        id INT COMMENT 'id col'
      )
      USING delta
      PARTITIONED BY (p)
      OPTIONS ('custom.override' = 'from_option', 'custom.opt_only' = 'kept')
      LOCATION '{{ storage.file_uri }}/ext_reg_shared'
      """
    When query
      """
      DESCRIBE TABLE EXTENDED unity_table_test.ext_reg_explicit
      """
    Then query result row where "col_name" is "Comment" has "data_type" equal to "seeded external delta"
    Then query result row where "col_name" is "Table Properties" has "data_type" containing "custom.seed=from_log"
    Then query result row where "col_name" is "Table Properties" has "data_type" containing "custom.override=log_wins"

  Scenario: External column-mapped Delta DROP, RENAME, FIRST, DML, user metadata, and mergeSchema subset overwrite
    Given Unity Catalog Delta REST API is available
    Given statement template
      """
      CREATE TABLE unity_table_test.ext_cm_dml_t (
        id INT,
        obsolete STRING,
        label STRING
      )
      USING delta
      LOCATION '{{ storage.file_uri }}/ext_cm_dml_t'
      TBLPROPERTIES ('delta.columnMapping.mode' = 'name')
      """
    Given statement
      """
      INSERT INTO unity_table_test.ext_cm_dml_t VALUES (1, 'drop_me', 'alpha')
      """
    Given statement
      """
      ALTER TABLE unity_table_test.ext_cm_dml_t DROP COLUMN obsolete
      """
    Given statement
      """
      ALTER TABLE unity_table_test.ext_cm_dml_t RENAME COLUMN label TO title
      """
    Given statement
      """
      ALTER TABLE unity_table_test.ext_cm_dml_t ALTER COLUMN title FIRST
      """
    Given statement
      """
      INSERT INTO unity_table_test.ext_cm_dml_t VALUES ('beta', 2)
      """
    Given statement
      """
      UPDATE unity_table_test.ext_cm_dml_t SET title = 'alpha_v2' WHERE id = 1
      """
    Given statement
      """
      MERGE INTO unity_table_test.ext_cm_dml_t AS t
      USING (
        SELECT 2 AS id, 'beta_v2' AS title
        UNION ALL
        SELECT 3 AS id, 'gamma' AS title
      ) AS s
      ON t.id = s.id
      WHEN MATCHED THEN UPDATE SET t.title = s.title
      WHEN NOT MATCHED THEN INSERT (title, id) VALUES (s.title, s.id)
      """
    When query
      """
      SELECT title, id FROM unity_table_test.ext_cm_dml_t ORDER BY id
      """
    Then query result ordered
      | title    | id |
      | alpha_v2 | 1  |
      | beta_v2  | 2  |
      | gamma    | 3  |
    When query
      """
      DESCRIBE TABLE unity_table_test.ext_cm_dml_t
      """
    Then query result ordered
      | col_name | data_type | comment |
      | title    | string    | NULL    |
      | id       | int       | NULL    |
    Given Delta directory ext_meta_notnull in storage is seeded with NOT NULL struct fields and user field metadata
    Given statement template
      """
      CREATE TABLE unity_table_test.ext_meta_notnull
      USING delta
      LOCATION '{{ storage.file_uri }}/ext_meta_notnull'
      """
    Then Unity Catalog table unity_table_test.ext_meta_notnull preserves user field metadata on column note
    Given overwrite external Unity Catalog Delta table unity_table_test.ext_meta_notnull with mergeSchema subset
    Then Unity Catalog table unity_table_test.ext_meta_notnull preserves user field metadata on column note
    When query
      """
      SELECT id, s.a AS sa, s.b AS sb, note FROM unity_table_test.ext_meta_notnull
      """
    Then query result ordered
      | id | sa | sb   | note |
      | 10 | 99 | NULL | NULL |
