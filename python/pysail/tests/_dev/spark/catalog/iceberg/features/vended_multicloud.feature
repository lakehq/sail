# SPDX-License-Identifier: Apache-2.0

Feature: Multi-cloud Iceberg REST vended credentials on GCS and Azure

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
      LOCATION 'gs://gcsbkt/wh/bdd_gcs/t_gs'
      """
    Given statement
      """
      INSERT INTO sail.bdd_gcs.t_gs VALUES (10, 'from_gs'), (20, 'second'), (30, 'to_delete')
      """
    Given statement
      """
      UPDATE sail.bdd_gcs.t_gs SET v = 'second_updated' WHERE id = 20
      """
    Given statement
      """
      DELETE FROM sail.bdd_gcs.t_gs WHERE id = 30
      """
    Given statement
      """
      CREATE TABLE sail.bdd_gcs.t_gcs (id BIGINT, v STRING) USING iceberg
      LOCATION 'gcs://gcsbkt/wh/bdd_gcs/t_gcs'
      """
    Given statement
      """
      INSERT INTO sail.bdd_gcs.t_gcs VALUES (40, 'from_gcs'), (50, 'drop_me')
      """
    Given statement
      """
      UPDATE sail.bdd_gcs.t_gcs SET v = 'from_gcs_updated' WHERE id = 40
      """
    Given statement
      """
      DELETE FROM sail.bdd_gcs.t_gcs WHERE id = 50
      """
    When query
      """
      SELECT id, v FROM sail.bdd_gcs.t_gs
      UNION ALL
      SELECT id, v FROM sail.bdd_gcs.t_gcs
      ORDER BY id
      """
    Then query result ordered
      | id | v                |
      | 10 | from_gs          |
      | 20 | second_updated   |
      | 40 | from_gcs_updated |
    Given statement
      """
      DROP TABLE sail.bdd_gcs.t_gs
      """
    Given statement
      """
      DROP TABLE sail.bdd_gcs.t_gcs
      """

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
      LOCATION 'abfss://azcont@devstoreaccount1.dfs.core.windows.net/wh/bdd_az/t_abfs'
      """
    Given statement
      """
      INSERT INTO sail.bdd_az.t_abfs VALUES (1, 'adls_row'), (2, 'adls_old'), (3, 'adls_del')
      """
    Given statement
      """
      UPDATE sail.bdd_az.t_abfs SET label = 'adls_updated' WHERE id = 2
      """
    Given statement
      """
      DELETE FROM sail.bdd_az.t_abfs WHERE id = 3
      """
    Given statement
      """
      CREATE TABLE sail.bdd_az.t_wasb (id BIGINT, label STRING) USING iceberg
      LOCATION 'wasbs://wasbcont@devstoreaccount1.blob.core.windows.net/wh/bdd_az/t_wasb'
      """
    Given statement
      """
      INSERT INTO sail.bdd_az.t_wasb VALUES (4, 'wasb_row'), (5, 'wasb_del')
      """
    Given statement
      """
      UPDATE sail.bdd_az.t_wasb SET label = 'wasb_updated' WHERE id = 4
      """
    Given statement
      """
      DELETE FROM sail.bdd_az.t_wasb WHERE id = 5
      """
    When query
      """
      SELECT id, label FROM sail.bdd_az.t_abfs
      UNION ALL
      SELECT id, label FROM sail.bdd_az.t_wasb
      ORDER BY id
      """
    Then query result ordered
      | id | label        |
      | 1  | adls_row     |
      | 2  | adls_updated |
      | 4  | wasb_updated |
    Given statement
      """
      DROP TABLE sail.bdd_az.t_abfs
      """
    Given statement
      """
      DROP TABLE sail.bdd_az.t_wasb
      """
