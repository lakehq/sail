# SPDX-License-Identifier: Apache-2.0

Feature: Iceberg REST vended credentials across S3, GCS, and Azure

  Scenario: S3 vended credentials support full Iceberg DDL and DML with zero ambient credentials
    Given statement
      """
      CREATE NAMESPACE IF NOT EXISTS sail.bdd_s3
      """
    Given final statement
      """
      DROP NAMESPACE IF EXISTS sail.bdd_s3 CASCADE
      """
    Given statement
      """
      CREATE TABLE sail.bdd_s3.items (id BIGINT, name STRING) USING iceberg
      """
    Given statement
      """
      INSERT INTO sail.bdd_s3.items VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma')
      """
    Given statement
      """
      UPDATE sail.bdd_s3.items SET name = 'beta_updated' WHERE id = 2
      """
    Given statement
      """
      DELETE FROM sail.bdd_s3.items WHERE id = 3
      """
    When query
      """
      SELECT id, name FROM sail.bdd_s3.items ORDER BY id
      """
    Then query result ordered
      | id | name         |
      | 1  | alpha        |
      | 2  | beta_updated |

  Scenario: GCS vended credentials support gs and gcs table locations
    Given statement
      """
      CREATE NAMESPACE IF NOT EXISTS sail.bdd_gcs
      """
    Given final statement
      """
      DROP NAMESPACE IF EXISTS sail.bdd_gcs CASCADE
      """
    Given statement
      """
      CREATE TABLE sail.bdd_gcs.t_gs (id BIGINT, v STRING) USING iceberg
      LOCATION 'gs://gcs-bucket/warehouse/bdd_gcs/t_gs'
      """
    Given statement
      """
      INSERT INTO sail.bdd_gcs.t_gs VALUES (10, 'from_gs'), (20, 'second')
      """
    Given statement
      """
      CREATE TABLE sail.bdd_gcs.t_gcs (id BIGINT, v STRING) USING iceberg
      LOCATION 'gcs://gcs-bucket/warehouse/bdd_gcs/t_gcs'
      """
    Given statement
      """
      INSERT INTO sail.bdd_gcs.t_gcs VALUES (30, 'from_gcs')
      """
    When query
      """
      SELECT id, v FROM sail.bdd_gcs.t_gs
      UNION ALL
      SELECT id, v FROM sail.bdd_gcs.t_gcs
      ORDER BY id
      """
    Then query result ordered
      | id | v        |
      | 10 | from_gs  |
      | 20 | second   |
      | 30 | from_gcs |

  Scenario: Azure ADLS and WASB vended SAS credentials support abfss and wasbs tables
    Given statement
      """
      CREATE NAMESPACE IF NOT EXISTS sail.bdd_az
      """
    Given final statement
      """
      DROP NAMESPACE IF EXISTS sail.bdd_az CASCADE
      """
    Given statement
      """
      CREATE TABLE sail.bdd_az.t_abfs (id BIGINT, label STRING) USING iceberg
      LOCATION 'abfss://azcont@testacct.dfs.core.windows.net/warehouse/bdd_az/t_abfs'
      """
    Given statement
      """
      INSERT INTO sail.bdd_az.t_abfs VALUES (1, 'adls_row')
      """
    Given statement
      """
      CREATE TABLE sail.bdd_az.t_wasb (id BIGINT, label STRING) USING iceberg
      LOCATION 'wasbs://azcont@testacct.blob.core.windows.net/warehouse/bdd_az/t_wasb'
      """
    Given statement
      """
      INSERT INTO sail.bdd_az.t_wasb VALUES (2, 'wasb_row')
      """
    When query
      """
      SELECT id, label FROM sail.bdd_az.t_abfs
      UNION ALL
      SELECT id, label FROM sail.bdd_az.t_wasb
      ORDER BY id
      """
    Then query result ordered
      | id | label    |
      | 1  | adls_row |
      | 2  | wasb_row |

  Scenario: Staged CTAS and REPLACE TABLE succeed with vended credentials
    Given statement
      """
      CREATE NAMESPACE IF NOT EXISTS sail.bdd_replace
      """
    Given final statement
      """
      DROP NAMESPACE IF EXISTS sail.bdd_replace CASCADE
      """
    Given statement
      """
      CREATE TABLE sail.bdd_replace.staged USING iceberg AS
      SELECT 1 AS id, 'initial' AS v UNION ALL SELECT 2 AS id, 'two' AS v
      """
    When query
      """
      SELECT id, v FROM sail.bdd_replace.staged ORDER BY id
      """
    Then query result ordered
      | id | v       |
      | 1  | initial |
      | 2  | two     |
    Given statement
      """
      REPLACE TABLE sail.bdd_replace.staged USING iceberg AS
      SELECT 99 AS id, 'replaced' AS v
      """
    When query
      """
      SELECT id, v FROM sail.bdd_replace.staged
      """
    Then query result
      | id | v        |
      | 99 | replaced |

  Scenario: Branches, snapshot procedures, and RENAME TABLE work with vended credentials
    Given statement
      """
      CREATE NAMESPACE IF NOT EXISTS sail.bdd_ops
      """
    Given final statement
      """
      DROP NAMESPACE IF EXISTS sail.bdd_ops CASCADE
      """
    Given statement
      """
      CREATE TABLE sail.bdd_ops.src (id BIGINT) USING iceberg
      """
    Given statement
      """
      INSERT INTO sail.bdd_ops.src VALUES (1)
      """
    Given statement
      """
      INSERT INTO sail.bdd_ops.src VALUES (2)
      """
    Given statement
      """
      ALTER TABLE sail.bdd_ops.src CREATE BRANCH dev_branch
      """
    When query
      """
      SELECT COUNT(*) AS cnt FROM sail.bdd_ops.src.snapshots
      """
    Then query result
      | cnt |
      | 2   |
    Given statement
      """
      ALTER TABLE sail.bdd_ops.src RENAME TO sail.bdd_ops.dst
      """
    When query
      """
      SELECT id FROM sail.bdd_ops.dst ORDER BY id
      """
    Then query result ordered
      | id |
      | 1  |
      | 2  |

  Scenario: Raw spaces, UTF-8, and percent-encoded table locations work with vended credentials
    Given statement
      """
      CREATE NAMESPACE IF NOT EXISTS sail.bdd_paths
      """
    Given final statement
      """
      DROP NAMESPACE IF EXISTS sail.bdd_paths CASCADE
      """
    Given statement
      """
      CREATE TABLE sail.bdd_paths.t_space (id BIGINT) USING iceberg
      LOCATION 's3://test-bucket/warehouse/my table space'
      """
    Given statement
      """
      INSERT INTO sail.bdd_paths.t_space VALUES (7)
      """
    Given statement
      """
      CREATE TABLE sail.bdd_paths.t_utf8 (id BIGINT) USING iceberg
      LOCATION 's3://test-bucket/warehouse/café_table'
      """
    Given statement
      """
      INSERT INTO sail.bdd_paths.t_utf8 VALUES (8)
      """
    Given statement
      """
      CREATE TABLE sail.bdd_paths.t_pct (id BIGINT) USING iceberg
      LOCATION 's3://test-bucket/warehouse/literal%20pct'
      """
    Given statement
      """
      INSERT INTO sail.bdd_paths.t_pct VALUES (9)
      """
    When query
      """
      SELECT id FROM sail.bdd_paths.t_space
      UNION ALL
      SELECT id FROM sail.bdd_paths.t_utf8
      UNION ALL
      SELECT id FROM sail.bdd_paths.t_pct
      ORDER BY id
      """
    Then query result ordered
      | id |
      | 7  |
      | 8  |
      | 9  |

  Scenario: Inserting into an Iceberg REST view fails cleanly
    Given statement
      """
      CREATE NAMESPACE IF NOT EXISTS sail.bdd_views
      """
    Given final statement
      """
      DROP NAMESPACE IF EXISTS sail.bdd_views CASCADE
      """
    Given statement
      """
      CREATE VIEW sail.bdd_views.v1 AS SELECT 1 AS id
      """
    Given statement with error (?i)(view|not supported|cannot|table)
      """
      INSERT INTO sail.bdd_views.v1 VALUES (2)
      """
