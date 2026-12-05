# SPDX-License-Identifier: Apache-2.0

Feature: Unity Catalog Delta API and catalog-managed edge cases

  Scenario: SHOW SCHEMAS and SHOW TABLES follow multi-page tokens including an empty intermediate page
    Given Unity Catalog returns paginated schemas for catalog "main"
    When query
      """
      SHOW SCHEMAS
      """
    Then query result ordered
      | name        | catalog | description | locationUri |
      | main.page_a | sail    | NULL        | NULL        |
      | main.page_b | sail    | NULL        | NULL        |
      | main.page_c | sail    | NULL        | NULL        |
    Given Unity Catalog returns paginated tables for schema "main.page_a"
    When query
      """
      SHOW TABLES IN page_a
      """
    Then query result ordered
      | database    | tableName | isTemporary |
      | main.page_a | tbl_one   | false       |
      | main.page_a | tbl_two   | false       |

  Scenario: CREATE SCHEMA IF NOT EXISTS succeeds on 400 SCHEMA_ALREADY_EXISTS
    Given statement
      """
      CREATE SCHEMA IF NOT EXISTS bdd_existing_schema
      """
    Given statement
      """
      CREATE SCHEMA IF NOT EXISTS bdd_existing_schema
      """
    When query
      """
      SHOW SCHEMAS LIKE 'main.bdd_existing_schema'
      """
    Then query result
      | name                     | catalog | description | locationUri |
      | main.bdd_existing_schema | sail    | NULL        | NULL        |

  Scenario: CREATE TABLE IF NOT EXISTS succeeds idempotently on 409 AlreadyExistsException
    Given statement
      """
      CREATE SCHEMA IF NOT EXISTS bdd_idemp
      """
    Given statement
      """
      CREATE TABLE bdd_idemp.t_exists (id INT, val STRING) USING delta
      """
    Given statement
      """
      INSERT INTO bdd_idemp.t_exists VALUES (1, 'keep')
      """
    Given statement
      """
      CREATE TABLE IF NOT EXISTS bdd_idemp.t_exists (id INT, val STRING) USING delta
      """
    When query
      """
      SELECT id, val FROM bdd_idemp.t_exists
      """
    Then query result ordered
      | id | val  |
      | 1  | keep |

  Scenario: GEOGRAPHY column succeeds for Delta tables and SHOW TABLES but fails for Parquet tables
    Given Unity Catalog has GEOGRAPHY Delta and Parquet tables in schema "main.bdd_geo"
    When query
      """
      SHOW TABLES IN bdd_geo
      """
    Then query result
      | database     | tableName   | isTemporary |
      | main.bdd_geo | geo_delta   | false       |
      | main.bdd_geo | geo_parquet | false       |
    When query
      """
      SELECT id, label FROM bdd_geo.geo_delta ORDER BY id
      """
    Then query result ordered
      | id | label |
      | 1  | point |
    When query
      """
      SELECT * FROM bdd_geo.geo_parquet
      """
    Then query error (?i)GEOGRAPHY|unsupported|unknown

  Scenario: VARIANT columns work top-level and nested with column mapping on Delta REST API
    Given statement
      """
      CREATE SCHEMA IF NOT EXISTS bdd_variant
      """
    Given statement
      """
      CREATE TABLE bdd_variant.t_var (
        id INT,
        v VARIANT,
        nested STRUCT<inner_v: VARIANT, tag: STRING>
      )
      USING delta
      TBLPROPERTIES ('delta.columnMapping.mode' = 'name')
      """
    Given statement
      """
      INSERT INTO bdd_variant.t_var
      SELECT
        1 AS id,
        parse_json('{"k":42}') AS v,
        named_struct('inner_v', parse_json('[1,2]'), 'tag', 'ok') AS nested
      """
    When query
      """
      SELECT id, to_json(v) AS vj, to_json(nested.inner_v) AS iv, nested.tag AS tag
      FROM bdd_variant.t_var
      """
    Then query result ordered
      | id | vj       | iv    | tag |
      | 1  | {"k":42} | [1,2] | ok  |

  Scenario Outline: Non-table Unity Catalog objects are refused for SELECT and INSERT
    Given Unity Catalog has non-table object "<name>" of type "<object_type>" in schema "main.bdd_nontable"
    When query
      """
      SELECT * FROM bdd_nontable.<name>
      """
    Then query error (?i)cannot be read or written as a table|not supported
    When query
      """
      INSERT INTO bdd_nontable.<name> VALUES (1)
      """
    Then query error (?i)cannot be read or written as a table|not supported

    Examples:
      | name        | object_type       |
      | obj_view    | VIEW              |
      | obj_mv      | MATERIALIZED_VIEW |
      | obj_stream  | STREAMING_TABLE   |
      | obj_metric  | METRIC_VIEW       |
      | obj_foreign | FOREIGN           |

  Scenario: Unknown FUTURE_TABLE_TYPE is treated as external and readable from storage
    Given Unity Catalog has a FUTURE_TABLE_TYPE Delta table "future_tbl" in schema "main.bdd_future"
    When query
      """
      SELECT id, val FROM bdd_future.future_tbl ORDER BY id
      """
    Then query result ordered
      | id | val    |
      | 7  | future |

  Scenario: ALTER TABLE ADD CONSTRAINT is refused for catalog-managed tables before storage reads
    Given Unity Catalog has a catalog-managed table "cm_unreadable" with no storage log and a non-catalog-managed table "non_cm_tbl" in schema "main.bdd_constraint"
    When query
      """
      ALTER TABLE bdd_constraint.cm_unreadable ADD CONSTRAINT pos CHECK (id > 0)
      """
    Then query error (?i)catalog-managed|constraint|not supported
    When query
      """
      ALTER TABLE bdd_constraint.non_cm_tbl ADD CONSTRAINT pos CHECK (id > 0)
      """
    Then query result
      | value |
      | true  |

  Scenario: TIMESTAMP AS OF and VERSION AS OF read across unpublished ratified staged commits
    Given Unity Catalog has a catalog-managed table "tt_tbl" with unpublished staged commits v1 and v2 in schema "main.bdd_tt"
    When query
      """
      SELECT id, val FROM bdd_tt.tt_tbl TIMESTAMP AS OF '2023-11-14T22:13:30Z' ORDER BY id
      """
    Then query result ordered
      | id | val |
      | 1  | v0  |
      | 2  | v1  |
    When query
      """
      SELECT id, val FROM bdd_tt.tt_tbl VERSION AS OF 1 ORDER BY id
      """
    Then query result ordered
      | id | val |
      | 1  | v0  |
      | 2  | v1  |
    When query
      """
      SELECT id, val FROM bdd_tt.tt_tbl ORDER BY id
      """
    Then query result ordered
      | id | val |
      | 1  | v0  |
      | 2  | v1  |
      | 3  | v2  |

  Scenario: Managed and external Delta table REPLACE enforces location, table ID, format, and property rules
    Given statement
      """
      CREATE SCHEMA IF NOT EXISTS bdd_replace
      """
    Given statement
      """
      CREATE TABLE bdd_replace.m_tbl (id INT, val STRING)
      USING delta
      COMMENT 'old managed'
      TBLPROPERTIES ('custom.keep' = 'no')
      """
    Given statement
      """
      INSERT INTO bdd_replace.m_tbl VALUES (1, 'old')
      """
    When query
      """
      CREATE OR REPLACE TABLE bdd_replace.m_tbl (id INT)
      USING delta
      LOCATION 's3://uc-bucket/warehouse/other/loc'
      """
    Then query error (?i)does not support REPLACE with LOCATION|managed Delta table
    When query
      """
      CREATE OR REPLACE TABLE bdd_replace.m_tbl (id INT)
      USING delta
      TBLPROPERTIES ('io.unitycatalog.tableId' = '00000000-0000-0000-0000-000000000000')
      """
    Then query error (?i)cannot change table property|tableId
    When query
      """
      CREATE OR REPLACE TABLE bdd_replace.m_tbl (id INT)
      USING parquet
      """
    Then query error (?i)supports REPLACE for Delta tables only|not supported
    Given statement
      """
      CREATE OR REPLACE TABLE bdd_replace.m_tbl
      USING delta
      COMMENT 'new managed'
      OPTIONS ('custom.case' = 'from_option')
      TBLPROPERTIES ('CUSTOM.CASE' = 'from_tblprop', 'delta.enableRowTracking' = 'true')
      AS SELECT 10 AS id, 'replaced' AS val
      """
    When query
      """
      SELECT id, val FROM bdd_replace.m_tbl
      """
    Then query result ordered
      | id | val      |
      | 10 | replaced |
    Then Unity Catalog managed table "main.bdd_replace.m_tbl" retained its table ID and has property "CUSTOM.CASE" equal to "from_tblprop"

  Scenario: Clustered managed Delta table with row tracking sends domain metadata and filters derived properties
    Given statement
      """
      CREATE SCHEMA IF NOT EXISTS bdd_cluster
      """
    Given statement
      """
      CREATE TABLE bdd_cluster.c_tbl (id INT, name STRING)
      USING delta
      COMMENT 'clustered table'
      TBLPROPERTIES ('delta.feature.clustering' = 'supported')
      """
    Given statement
      """
      INSERT INTO bdd_cluster.c_tbl VALUES (1, 'a'), (2, 'b')
      """
    Given statement
      """
      CREATE TABLE bdd_cluster.rt_tbl
      USING delta
      TBLPROPERTIES ('delta.enableRowTracking' = 'true')
      AS SELECT 1 AS id, 'a' AS name
      UNION ALL SELECT 2 AS id, 'b' AS name
      """
    When query
      """
      SELECT id, name FROM bdd_cluster.c_tbl ORDER BY id
      """
    Then query result ordered
      | id | name |
      | 1  | a    |
      | 2  | b    |
    Then Unity Catalog create requests for "c_tbl" and "rt_tbl" carried clustering and row tracking domain metadata without derived properties
