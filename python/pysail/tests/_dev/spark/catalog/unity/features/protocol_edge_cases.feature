# SPDX-License-Identifier: Apache-2.0

Feature: Unity Catalog protocol edge cases against real Unity Catalog servers

  Scenario: SHOW SCHEMAS and SHOW TABLES follow multi-page tokens including an empty intermediate page
    Given real Unity Catalog paginated schemas and tables are prepared in "bdd_page"
    When query
      """
      SHOW SCHEMAS LIKE 'sail_test_catalog.bdd_page_*'
      """
    Then query result ordered
      | name                       | catalog | description | locationUri |
      | sail_test_catalog.bdd_page_a | sail    | NULL        | NULL        |
      | sail_test_catalog.bdd_page_b | sail    | NULL        | NULL        |
      | sail_test_catalog.bdd_page_c | sail    | NULL        | NULL        |
    Then Unity Catalog proxy served all 3 paginated schema pages
    When query
      """
      SHOW TABLES IN bdd_page_a
      """
    Then query result ordered
      | database                   | tableName | isTemporary |
      | sail_test_catalog.bdd_page_a | tbl_one   | false       |
      | sail_test_catalog.bdd_page_a | tbl_two   | false       |
    Then Unity Catalog proxy served all 3 paginated table pages

  Scenario: CREATE SCHEMA IF NOT EXISTS succeeds on 400 SCHEMA_ALREADY_EXISTS
    Given real Unity Catalog schema "bdd_existing_schema" exists and proxy rewrites duplicate creation to 400 SCHEMA_ALREADY_EXISTS
    Given statement
      """
      CREATE SCHEMA IF NOT EXISTS bdd_existing_schema
      """
    When query
      """
      SHOW SCHEMAS LIKE 'sail_test_catalog.bdd_existing_schema'
      """
    Then query result
      | name                                  | catalog | description | locationUri |
      | sail_test_catalog.bdd_existing_schema | sail    | NULL        | NULL        |
    Then Unity Catalog proxy observed 400 SCHEMA_ALREADY_EXISTS rewrite

  Scenario: GEOGRAPHY column succeeds for Delta tables and SHOW TABLES and non-CM REPLACE, but fails for Parquet tables
    Given real Unity Catalog Delta, non-CM managed Delta, and Parquet tables with proxied GEOGRAPHY column exist in schema "bdd_geo"
    When query
      """
      SHOW TABLES IN bdd_geo
      """
    Then query result
      | database                  | tableName       | isTemporary |
      | sail_test_catalog.bdd_geo | geo_delta       | false       |
      | sail_test_catalog.bdd_geo | geo_ncm_managed | false       |
      | sail_test_catalog.bdd_geo | geo_parquet     | false       |
    When query
      """
      SELECT id, label FROM bdd_geo.geo_delta ORDER BY id
      """
    Then query result ordered
      | id | label |
      | 1  | point |
    Given statement
      """
      CREATE OR REPLACE TABLE bdd_geo.geo_ncm_managed USING delta AS SELECT 5 AS id
      """
    When query
      """
      SELECT id FROM bdd_geo.geo_ncm_managed ORDER BY id
      """
    Then query result ordered
      | id |
      | 5  |
    When query
      """
      SELECT * FROM bdd_geo.geo_parquet
      """
    Then query error (?i)GEOGRAPHY|unsupported|unknown

  Scenario Outline: Non-table Unity Catalog objects are refused for SELECT and INSERT
    Given real Unity Catalog table "<name>" in schema "bdd_nontable" has proxied table_type "<object_type>"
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
    Given real Unity Catalog external Delta table "future_tbl" in schema "bdd_future" has proxied table_type "FUTURE_TABLE_TYPE"
    When query
      """
      SELECT id, val FROM bdd_future.future_tbl ORDER BY id
      """
    Then query result ordered
      | id | val    |
      | 7  | future |
