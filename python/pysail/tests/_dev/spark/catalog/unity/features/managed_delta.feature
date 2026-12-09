# SPDX-License-Identifier: Apache-2.0

Feature: Unity Catalog managed Delta table operations

  Background:
    Given statement
      """
      CREATE SCHEMA IF NOT EXISTS unity_table_test
      """
    Given final statement
      """
      DROP SCHEMA IF EXISTS unity_table_test CASCADE
      """

  Scenario: Create managed Delta table without LOCATION uses Unity staging
    Given statement
      """
      CREATE TABLE unity_table_test.managed_sql_create_t (
        id INT,
        name STRING
      )
      USING delta
      """
    When query
      """
      SHOW TABLES IN unity_table_test LIKE 'managed_sql_create_t'
      """
    Then query result
      | database                           | tableName            | isTemporary |
      | sail_test_catalog.unity_table_test | managed_sql_create_t | false       |
    Then Unity Catalog table unity_table_test.managed_sql_create_t is a managed Delta table
    Then Unity Catalog table unity_table_test.managed_sql_create_t storage location is under managed storage root

  Scenario: Managed Delta table created without LOCATION can be read before writes
    Given statement
      """
      CREATE TABLE unity_table_test.managed_sql_empty_read_t (
        id INT,
        name STRING
      )
      USING delta
      """
    Given variable location for table unity_table_test.managed_sql_empty_read_t
    When query
      """
      SELECT id, name FROM unity_table_test.managed_sql_empty_read_t ORDER BY id
      """
    Then query result ordered
      | id | name |
    Then Unity Catalog table unity_table_test.managed_sql_empty_read_t is a managed Delta table
    Then Unity Catalog table unity_table_test.managed_sql_empty_read_t storage location is under managed storage root
    Then Unity Catalog table unity_table_test.managed_sql_empty_read_t table id matches Delta metadata in location
    Then Delta commit for version 0 exists in location
    Then Delta commit for version 0 in location has catalog-managed commit info
    Then Unity Catalog legacy API delta log first commit protocol and metadata contains
      | path                                                   | value                                  |
      | protocol.minReaderVersion                              | 3                                      |
      | protocol.minWriterVersion                              | 7                                      |
      | protocol.readerFeatures                                | ["catalogManaged","vacuumProtocolCheck"] |
      | protocol.writerFeatures                                | ["appendOnly","invariants","catalogManaged","inCommitTimestamp","vacuumProtocolCheck"] |
      | metaData.configuration["delta.enableInCommitTimestamps"] | "true"                                |
    Then Unity Catalog Delta API delta log first commit protocol and metadata contains
      | path                                                      | value |
      | protocol.minReaderVersion                                 | 3     |
      | protocol.minWriterVersion                                 | 7     |
      | protocol.readerFeatures                                   | ["deletionVectors","v2Checkpoint","catalogManaged","vacuumProtocolCheck"] |
      | protocol.writerFeatures                                   | ["inCommitTimestamp","deletionVectors","v2Checkpoint","appendOnly","invariants","catalogManaged","vacuumProtocolCheck"] |
      | metaData.configuration["delta.enableInCommitTimestamps"]  | "true" |
      | metaData.configuration["delta.enableDeletionVectors"]     | "true" |
      | metaData.configuration["delta.checkpointPolicy"]          | "v2"   |

  Scenario: CTAS managed Delta table without LOCATION writes through Unity staging
    Given statement
      """
      CREATE TABLE unity_table_test.managed_ctas_t
      USING delta
      AS SELECT * FROM VALUES
        (1, 'one'),
        (2, 'two')
      AS t(id, name)
      """
    Given variable location for table unity_table_test.managed_ctas_t
    When query
      """
      SELECT id, name FROM unity_table_test.managed_ctas_t ORDER BY id
      """
    Then query result ordered
      | id | name |
      | 1  | one  |
      | 2  | two  |
    Then Unity Catalog table unity_table_test.managed_ctas_t is a managed Delta table
    Then Unity Catalog table unity_table_test.managed_ctas_t storage location is under managed storage root
    Then Unity Catalog table unity_table_test.managed_ctas_t table id matches Delta metadata in location
    Then Delta commit for version 0 exists in location
    Then Delta commit for version 0 in location has catalog-managed commit info
    Then Delta commit for version 0 in location has data and catalog-managed protocol

  Scenario: CTAS managed Delta table with column mapping by name writes the mapped columns
    Given statement
      """
      CREATE TABLE unity_table_test.managed_ctas_mapped_name_t
      USING delta
      PARTITIONED BY (grp)
      TBLPROPERTIES ('delta.columnMapping.mode' = 'name')
      AS SELECT * FROM VALUES
        (1, 'one', 'a'),
        (2, 'two', 'b')
      AS t(id, name, grp)
      """
    Given variable location for table unity_table_test.managed_ctas_mapped_name_t
    When query
      """
      SELECT id, name, grp FROM unity_table_test.managed_ctas_mapped_name_t ORDER BY id
      """
    Then query result ordered
      | id | name | grp |
      | 1  | one  | a   |
      | 2  | two  | b   |
    Then Delta table in location has column mapping name in the metadata and the data files

  Scenario: CTAS managed Delta table with column mapping by id writes the mapped columns
    Given statement
      """
      CREATE TABLE unity_table_test.managed_ctas_mapped_id_t
      USING delta
      PARTITIONED BY (grp)
      TBLPROPERTIES ('delta.columnMapping.mode' = 'id')
      AS SELECT * FROM VALUES
        (1, named_struct('x', 10, 'y', 'p'), 'a'),
        (2, named_struct('x', 20, 'y', 'q'), 'b')
      AS t(id, point, grp)
      """
    Given variable location for table unity_table_test.managed_ctas_mapped_id_t
    When query
      """
      SELECT id, point.x AS x, point.y AS y, grp FROM unity_table_test.managed_ctas_mapped_id_t ORDER BY id
      """
    Then query result ordered
      | id | x  | y | grp |
      | 1  | 10 | p | a   |
      | 2  | 20 | q | b   |
    Then Delta table in location has column mapping id in the metadata and the data files

  Scenario: Managed Delta table created without LOCATION accepts first INSERT
    Given statement
      """
      CREATE TABLE unity_table_test.managed_sql_insert_t (
        id INT,
        name STRING
      )
      USING delta
      """
    Given statement
      """
      INSERT INTO unity_table_test.managed_sql_insert_t VALUES
        (1, 'one'),
        (2, 'two')
      """
    Given variable location for table unity_table_test.managed_sql_insert_t
    When query
      """
      SELECT id, name FROM unity_table_test.managed_sql_insert_t ORDER BY id
      """
    Then query result ordered
      | id | name |
      | 1  | one  |
      | 2  | two  |
    Then Unity Catalog table unity_table_test.managed_sql_insert_t is a managed Delta table
    Then Unity Catalog table unity_table_test.managed_sql_insert_t storage location is under managed storage root
    Then Unity Catalog table unity_table_test.managed_sql_insert_t table id matches Delta metadata in location
    Then Delta commit for version 0 exists in location
    Then Delta commit for version 0 in location has catalog-managed commit info
    Then Unity Catalog Delta commit for table unity_table_test.managed_sql_insert_t version 1 references staged Delta commit in location

  Scenario: Managed Delta table read before first INSERT coordinates the write
    Given statement
      """
      CREATE TABLE unity_table_test.managed_sql_read_insert_t (
        id INT,
        name STRING
      )
      USING delta
      """
    Given variable location for table unity_table_test.managed_sql_read_insert_t
    When query
      """
      SELECT id, name FROM unity_table_test.managed_sql_read_insert_t ORDER BY id
      """
    Then query result ordered
      | id | name |
    Given statement
      """
      INSERT INTO unity_table_test.managed_sql_read_insert_t VALUES
        (1, 'one'),
        (2, 'two')
      """
    When query
      """
      SELECT id, name FROM unity_table_test.managed_sql_read_insert_t ORDER BY id
      """
    Then query result ordered
      | id | name |
      | 1  | one  |
      | 2  | two  |
    Then Unity Catalog table unity_table_test.managed_sql_read_insert_t is a managed Delta table
    Then Unity Catalog table unity_table_test.managed_sql_read_insert_t storage location is under managed storage root
    Then Unity Catalog table unity_table_test.managed_sql_read_insert_t table id matches Delta metadata in location
    Then Delta commit for version 0 in location has catalog-managed commit info
    Then Unity Catalog Delta commit for table unity_table_test.managed_sql_read_insert_t version 1 references staged Delta commit in location

  Scenario: Managed Delta table writes are coordinated by Unity Catalog
    Given Unity Catalog managed Delta table unity_table_test.managed_delta_t exists with id and name columns
    Given final Unity Catalog managed table cleanup for unity_table_test.managed_delta_t
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_t VALUES
        (1, 'one'),
        (2, 'two')
      """
    Given variable location for table unity_table_test.managed_delta_t
    When query
      """
      SELECT id, name FROM unity_table_test.managed_delta_t ORDER BY id
      """
    Then query result
      | id | name |
      | 1  | one  |
      | 2  | two  |
    Then Unity Catalog table unity_table_test.managed_delta_t is a managed Delta table
    Then Unity Catalog table unity_table_test.managed_delta_t table id matches Delta metadata in location
    Then Delta commit for version 0 in location has catalog-managed commit info
    Then Unity Catalog Delta commit for table unity_table_test.managed_delta_t version 1 references staged Delta commit in location
    Then Unity Catalog legacy API delta log first commit protocol and metadata contains
      | path                                                   | value                                      |
      | protocol.minReaderVersion                              | 3                                          |
      | protocol.minWriterVersion                              | 7                                          |
      | protocol.readerFeatures                                | ["catalogManaged","vacuumProtocolCheck"]   |
      | protocol.writerFeatures                                | ["catalogManaged","inCommitTimestamp","vacuumProtocolCheck"] |
      | metaData.configuration["delta.enableInCommitTimestamps"] | "true"                                    |
    Then Unity Catalog Delta API delta log first commit protocol and metadata contains
      | path                                                      | value |
      | protocol.minReaderVersion                                 | 3     |
      | protocol.minWriterVersion                                 | 7     |
      | protocol.readerFeatures                                   | ["catalogManaged","deletionVectors","v2Checkpoint","vacuumProtocolCheck"] |
      | protocol.writerFeatures                                   | ["catalogManaged","deletionVectors","inCommitTimestamp","v2Checkpoint","vacuumProtocolCheck"] |
      | metaData.configuration["delta.enableInCommitTimestamps"]  | "true" |
      | metaData.configuration["delta.enableDeletionVectors"]     | "true" |
      | metaData.configuration["delta.checkpointPolicy"]          | "v2"   |

  Scenario: Managed Delta table reads latest Unity coordinated commits
    Given statement
      """
      CREATE TABLE unity_table_test.managed_delta_multi_commit_t (
        id INT,
        name STRING
      )
      USING delta
      """
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_multi_commit_t VALUES
        (1, 'one')
      """
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_multi_commit_t VALUES
        (2, 'two')
      """
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_multi_commit_t VALUES
        (3, 'three')
      """
    Given variable location for table unity_table_test.managed_delta_multi_commit_t
    When query
      """
      SELECT id, name FROM unity_table_test.managed_delta_multi_commit_t ORDER BY id
      """
    Then query result ordered
      | id | name  |
      | 1  | one   |
      | 2  | two   |
      | 3  | three |
    Then Unity Catalog table unity_table_test.managed_delta_multi_commit_t is a managed Delta table
    Then Unity Catalog table unity_table_test.managed_delta_multi_commit_t storage location is under managed storage root
    Then Unity Catalog table unity_table_test.managed_delta_multi_commit_t table id matches Delta metadata in location
    Then staged Delta commit for version 1 exists in location
    Then staged Delta commit for version 2 exists in location
    Then Unity Catalog Delta commit for table unity_table_test.managed_delta_multi_commit_t version 3 references staged Delta commit in location

  Scenario: INSERT OVERWRITE on managed Delta table is coordinated by Unity Catalog
    Given statement
      """
      CREATE TABLE unity_table_test.managed_delta_overwrite_t (
        id INT,
        name STRING
      )
      USING delta
      """
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_overwrite_t VALUES
        (1, 'old'),
        (2, 'old')
      """
    Given statement
      """
      INSERT OVERWRITE TABLE unity_table_test.managed_delta_overwrite_t VALUES
        (3, 'new'),
        (4, 'new')
      """
    Given variable location for table unity_table_test.managed_delta_overwrite_t
    When query
      """
      SELECT id, name FROM unity_table_test.managed_delta_overwrite_t ORDER BY id
      """
    Then query result ordered
      | id | name |
      | 3  | new  |
      | 4  | new  |
    Then Unity Catalog table unity_table_test.managed_delta_overwrite_t is a managed Delta table
    Then Unity Catalog Delta commit for table unity_table_test.managed_delta_overwrite_t version 2 references staged Delta commit in location

  Scenario: Managed Delta writes use Unity latest version when prior commit is unpublished
    Given statement
      """
      CREATE TABLE unity_table_test.managed_delta_unpublished_latest_t (
        id INT,
        name STRING
      )
      USING delta
      """
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_unpublished_latest_t VALUES
        (1, 'one')
      """
    Given variable location for table unity_table_test.managed_delta_unpublished_latest_t
    Given published Delta commit for version 1 in location is removed
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_unpublished_latest_t VALUES
        (2, 'two')
      """
    Then staged Delta commit for version 1 is published in location
    Then Unity Catalog Delta commit for table unity_table_test.managed_delta_unpublished_latest_t version 2 references staged Delta commit in location

  Scenario: DELETE on managed Delta table uses Unity latest version when prior commit is unpublished
    Given statement
      """
      CREATE TABLE unity_table_test.managed_delta_delete_unpublished_latest_t (
        id INT,
        name STRING
      )
      USING delta
      """
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_delete_unpublished_latest_t VALUES
        (1, 'one'),
        (2, 'two'),
        (3, 'three')
      """
    Given variable location for table unity_table_test.managed_delta_delete_unpublished_latest_t
    Given published Delta commit for version 1 in location is removed
    Given statement
      """
      DELETE FROM unity_table_test.managed_delta_delete_unpublished_latest_t WHERE id = 2
      """
    When query
      """
      SELECT id, name FROM unity_table_test.managed_delta_delete_unpublished_latest_t ORDER BY id
      """
    Then query result ordered
      | id | name  |
      | 1  | one   |
      | 3  | three |
    Then staged Delta commit for version 1 is published in location
    Then Unity Catalog Delta commit for table unity_table_test.managed_delta_delete_unpublished_latest_t version 2 references staged Delta commit in location

  Scenario: Managed Delta named-table reads use Unity ratified commit when it is not published
    Given statement
      """
      CREATE TABLE unity_table_test.managed_delta_read_unpublished_t (
        id INT,
        name STRING
      )
      USING delta
      """
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_read_unpublished_t VALUES
        (1, 'one')
      """
    Given variable location for table unity_table_test.managed_delta_read_unpublished_t
    Given published Delta commit for version 1 in location is removed
    When query
      """
      SELECT id, name FROM unity_table_test.managed_delta_read_unpublished_t ORDER BY id
      """
    Then query result ordered
      | id | name |
      | 1  | one  |
    Then staged Delta commit for version 1 exists in location without published backfill
    Then Unity Catalog Delta commit for table unity_table_test.managed_delta_read_unpublished_t version 1 exists

  Scenario: Managed Delta named-table reads use Unity ratified commit when published commit is corrupted
    Given statement
      """
      CREATE TABLE unity_table_test.managed_delta_corrupt_published_t (
        id INT,
        name STRING
      )
      USING delta
      """
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_corrupt_published_t VALUES
        (1, 'one')
      """
    Given variable location for table unity_table_test.managed_delta_corrupt_published_t
    Given published Delta commit for version 1 in location is invalid JSON
    When query
      """
      SELECT id, name FROM unity_table_test.managed_delta_corrupt_published_t ORDER BY id
      """
    Then query result ordered
      | id | name |
      | 1  | one  |
    Then Unity Catalog Delta commit for table unity_table_test.managed_delta_corrupt_published_t version 1 exists

  Scenario: Managed Delta named-table reads ignore published versions beyond Unity latest
    Given statement
      """
      CREATE TABLE unity_table_test.managed_delta_future_published_t (
        id INT,
        name STRING
      )
      USING delta
      """
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_future_published_t VALUES
        (1, 'one')
      """
    Given variable location for table unity_table_test.managed_delta_future_published_t
    Given published Delta commit for version 2 in location is invalid JSON
    When query
      """
      SELECT id, name FROM unity_table_test.managed_delta_future_published_t ORDER BY id
      """
    Then query result ordered
      | id | name |
      | 1  | one  |
    Then Unity Catalog Delta commit for table unity_table_test.managed_delta_future_published_t version 1 exists

  Scenario: INSERT OVERWRITE on managed Delta table uses Unity ratified commit when published commit is corrupted
    Given statement
      """
      CREATE TABLE unity_table_test.managed_delta_overwrite_corrupt_published_t (
        id INT,
        name STRING
      )
      USING delta
      """
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_overwrite_corrupt_published_t VALUES
        (1, 'old'),
        (2, 'old')
      """
    Given variable location for table unity_table_test.managed_delta_overwrite_corrupt_published_t
    Given published Delta commit for version 1 in location is invalid JSON
    Given statement
      """
      INSERT OVERWRITE TABLE unity_table_test.managed_delta_overwrite_corrupt_published_t VALUES
        (3, 'new'),
        (4, 'new')
      """
    When query
      """
      SELECT id, name FROM unity_table_test.managed_delta_overwrite_corrupt_published_t ORDER BY id
      """
    Then query result ordered
      | id | name |
      | 3  | new  |
      | 4  | new  |
    # Version 1 is not reported as published, since its published commit is not the ratified
    # commit, so version 2 is not published either.
    Then Unity Catalog Delta commit for table unity_table_test.managed_delta_overwrite_corrupt_published_t version 2 references staged Delta commit in location without published backfill

  Scenario: INSERT OVERWRITE on managed Delta table that reads the table uses Unity ratified commit when published commit is corrupted
    Given statement
      """
      CREATE TABLE unity_table_test.managed_delta_self_overwrite_corrupt_published_t (
        id INT,
        name STRING
      )
      USING delta
      """
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_self_overwrite_corrupt_published_t VALUES
        (1, 'old'),
        (2, 'old')
      """
    Given variable location for table unity_table_test.managed_delta_self_overwrite_corrupt_published_t
    Given published Delta commit for version 1 in location is invalid JSON
    Given statement
      """
      INSERT OVERWRITE TABLE unity_table_test.managed_delta_self_overwrite_corrupt_published_t
      SELECT id + 10, 'new' FROM unity_table_test.managed_delta_self_overwrite_corrupt_published_t
      """
    When query
      """
      SELECT id, name FROM unity_table_test.managed_delta_self_overwrite_corrupt_published_t ORDER BY id
      """
    Then query result ordered
      | id | name |
      | 11 | new  |
      | 12 | new  |
    # Version 1 is not reported as published, since its published commit is not the ratified
    # commit, so version 2 is not published either.
    Then Unity Catalog Delta commit for table unity_table_test.managed_delta_self_overwrite_corrupt_published_t version 2 references staged Delta commit in location without published backfill

  Scenario: DELETE on managed Delta table uses Unity ratified commit when published commit is corrupted
    Given statement
      """
      CREATE TABLE unity_table_test.managed_delta_delete_corrupt_published_t (
        id INT,
        name STRING
      )
      USING delta
      """
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_delete_corrupt_published_t VALUES
        (1, 'one'),
        (2, 'two'),
        (3, 'three')
      """
    Given variable location for table unity_table_test.managed_delta_delete_corrupt_published_t
    Given published Delta commit for version 1 in location is invalid JSON
    Given statement
      """
      DELETE FROM unity_table_test.managed_delta_delete_corrupt_published_t WHERE id = 2
      """
    When query
      """
      SELECT id, name FROM unity_table_test.managed_delta_delete_corrupt_published_t ORDER BY id
      """
    Then query result ordered
      | id | name  |
      | 1  | one   |
      | 3  | three |
    # Version 1 is not reported as published, since its published commit is not the ratified
    # commit, so version 2 is not published either.
    Then Unity Catalog Delta commit for table unity_table_test.managed_delta_delete_corrupt_published_t version 2 references staged Delta commit in location without published backfill

  Scenario: MERGE on managed Delta table uses Unity ratified commit when published commit is corrupted
    Given statement
      """
      CREATE TABLE unity_table_test.managed_delta_merge_corrupt_published_t (
        id INT,
        name STRING
      )
      USING delta
      """
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_merge_corrupt_published_t VALUES
        (1, 'one'),
        (2, 'two')
      """
    Given variable location for table unity_table_test.managed_delta_merge_corrupt_published_t
    Given published Delta commit for version 1 in location is invalid JSON
    Given statement
      """
      CREATE OR REPLACE TEMP VIEW managed_delta_merge_corrupt_src AS
      SELECT * FROM VALUES
        (2, 'two updated'),
        (3, 'three')
      AS s(id, name)
      """
    Given statement
      """
      MERGE INTO unity_table_test.managed_delta_merge_corrupt_published_t AS t
      USING managed_delta_merge_corrupt_src AS s
      ON t.id = s.id
      WHEN MATCHED THEN
        UPDATE SET name = s.name
      WHEN NOT MATCHED THEN
        INSERT *
      """
    When query
      """
      SELECT id, name FROM unity_table_test.managed_delta_merge_corrupt_published_t ORDER BY id
      """
    Then query result ordered
      | id | name        |
      | 1  | one         |
      | 2  | two updated |
      | 3  | three       |
    # Version 1 is not reported as published, since its published commit is not the ratified
    # commit, so version 2 is not published either.
    Then Unity Catalog Delta commit for table unity_table_test.managed_delta_merge_corrupt_published_t version 2 references staged Delta commit in location without published backfill

  Scenario: Managed Delta write succeeds when publish backfill fails after Unity ratification
    Given statement
      """
      CREATE TABLE unity_table_test.managed_delta_publish_failure_t (
        id INT,
        name STRING
      )
      USING delta
      """
    Given variable location for table unity_table_test.managed_delta_publish_failure_t
    Given published Delta commit path for version 1 in location is blocked
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_publish_failure_t VALUES
        (1, 'one')
      """
    Then Unity Catalog Delta commit for table unity_table_test.managed_delta_publish_failure_t version 1 references staged Delta commit in location without published backfill
    Then published Delta commit for version 1 in location is a directory
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_publish_failure_t VALUES
        (2, 'two')
      """
    Then Unity Catalog Delta commit for table unity_table_test.managed_delta_publish_failure_t version 2 references staged Delta commit in location without published backfill
    Then published Delta commit for version 1 in location is a directory
    When query
      """
      SELECT id, name FROM unity_table_test.managed_delta_publish_failure_t ORDER BY id
      """
    Then query result ordered
      | id | name |
      | 1  | one  |
      | 2  | two  |

  Scenario: Managed Delta schema merge updates Unity Catalog metadata
    Given statement
      """
      CREATE TABLE unity_table_test.managed_delta_schema_merge_t (
        id INT,
        name STRING
      )
      USING delta
      """
    Given append id, name, and extra rows to Unity Catalog managed Delta table unity_table_test.managed_delta_schema_merge_t with mergeSchema
    Given variable location for table unity_table_test.managed_delta_schema_merge_t
    When query
      """
      SELECT id, name, extra FROM unity_table_test.managed_delta_schema_merge_t ORDER BY id
      """
    Then query result ordered
      | id | name | extra |
      | 1  | one  | new   |
    Then Unity Catalog table unity_table_test.managed_delta_schema_merge_t has columns
      | name  | type_name |
      | id    | INT       |
      | name  | STRING    |
      | extra | STRING    |
    Then Unity Catalog Delta commit for table unity_table_test.managed_delta_schema_merge_t version 1 references staged Delta commit in location

  Scenario: DELETE on managed Delta table is coordinated by Unity Catalog
    Given statement
      """
      CREATE TABLE unity_table_test.managed_delta_delete_t (
        id INT,
        name STRING
      )
      USING delta
      """
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_delete_t VALUES
        (1, 'one'),
        (2, 'two'),
        (3, 'three')
      """
    Given statement
      """
      DELETE FROM unity_table_test.managed_delta_delete_t WHERE id = 2
      """
    Given variable location for table unity_table_test.managed_delta_delete_t
    When query
      """
      SELECT id, name FROM unity_table_test.managed_delta_delete_t ORDER BY id
      """
    Then query result ordered
      | id | name  |
      | 1  | one   |
      | 3  | three |
    Then Unity Catalog table unity_table_test.managed_delta_delete_t is a managed Delta table
    Then Unity Catalog Delta commit for table unity_table_test.managed_delta_delete_t version 2 references staged Delta commit in location

  Scenario: TRUNCATE on managed Delta table is coordinated by Unity Catalog
    Given statement
      """
      CREATE TABLE unity_table_test.managed_delta_truncate_t (
        id INT,
        name STRING
      )
      USING delta
      """
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_truncate_t VALUES
        (1, 'one'),
        (2, 'two')
      """
    Given statement
      """
      TRUNCATE TABLE unity_table_test.managed_delta_truncate_t
      """
    Given variable location for table unity_table_test.managed_delta_truncate_t
    When query
      """
      SELECT id, name FROM unity_table_test.managed_delta_truncate_t ORDER BY id
      """
    Then query result ordered
      | id | name |
    Then Unity Catalog table unity_table_test.managed_delta_truncate_t is a managed Delta table
    Then Unity Catalog Delta commit for table unity_table_test.managed_delta_truncate_t version 2 references staged Delta commit in location
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_truncate_t VALUES (3, 'three')
      """
    When query
      """
      SELECT id, name FROM unity_table_test.managed_delta_truncate_t ORDER BY id
      """
    Then query result ordered
      | id | name  |
      | 3  | three |

  Scenario: UPDATE on managed Delta table is coordinated by Unity Catalog
    Given statement
      """
      CREATE TABLE unity_table_test.managed_delta_update_t (
        id INT,
        name STRING
      )
      USING delta
      """
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_update_t VALUES
        (1, 'one'),
        (2, 'two'),
        (3, 'three')
      """
    Given statement
      """
      UPDATE unity_table_test.managed_delta_update_t
      SET name = concat(name, ' updated')
      WHERE id = 2
      """
    Given variable location for table unity_table_test.managed_delta_update_t
    When query
      """
      SELECT id, name FROM unity_table_test.managed_delta_update_t ORDER BY id
      """
    Then query result ordered
      | id | name        |
      | 1  | one         |
      | 2  | two updated |
      | 3  | three       |
    Then Unity Catalog table unity_table_test.managed_delta_update_t is a managed Delta table
    Then Unity Catalog Delta commit for table unity_table_test.managed_delta_update_t version 2 references staged Delta commit in location

  Scenario: DELETE can infer schema from managed Delta log when catalog columns are empty
    Given Unity Catalog managed Delta table unity_table_test.managed_delta_empty_catalog_schema_t exists with no catalog columns and id and name Delta schema
    Given final Unity Catalog managed table cleanup for unity_table_test.managed_delta_empty_catalog_schema_t
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_empty_catalog_schema_t VALUES
        (1, 'one'),
        (2, 'two'),
        (3, 'three')
      """
    Given statement
      """
      DELETE FROM unity_table_test.managed_delta_empty_catalog_schema_t WHERE id = 2
      """
    When query
      """
      SELECT id, name FROM unity_table_test.managed_delta_empty_catalog_schema_t ORDER BY id
      """
    Then query result ordered
      | id | name  |
      | 1  | one   |
      | 3  | three |

  Scenario: MERGE on managed Delta table is coordinated by Unity Catalog
    Given statement
      """
      CREATE TABLE unity_table_test.managed_delta_merge_t (
        id INT,
        name STRING
      )
      USING delta
      """
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_merge_t VALUES
        (1, 'one'),
        (2, 'two')
      """
    Given statement
      """
      CREATE OR REPLACE TEMP VIEW managed_delta_merge_src AS
      SELECT * FROM VALUES
        (2, 'two updated'),
        (3, 'three')
      AS s(id, name)
      """
    Given statement
      """
      MERGE INTO unity_table_test.managed_delta_merge_t AS t
      USING managed_delta_merge_src AS s
      ON t.id = s.id
      WHEN MATCHED THEN
        UPDATE SET name = s.name
      WHEN NOT MATCHED THEN
        INSERT *
      """
    Given variable location for table unity_table_test.managed_delta_merge_t
    When query
      """
      SELECT id, name FROM unity_table_test.managed_delta_merge_t ORDER BY id
      """
    Then query result ordered
      | id | name        |
      | 1  | one         |
      | 2  | two updated |
      | 3  | three       |
    Then Unity Catalog table unity_table_test.managed_delta_merge_t is a managed Delta table
    Then Unity Catalog Delta commit for table unity_table_test.managed_delta_merge_t version 2 references staged Delta commit in location

  Scenario: Managed Delta table time travel replays catalog commits
    Given statement
      """
      CREATE TABLE unity_table_test.managed_delta_time_travel_t (
        id INT,
        name STRING
      )
      USING delta
      """
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_time_travel_t VALUES
        (1, 'one')
      """
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_time_travel_t VALUES
        (2, 'two')
      """
    Given variable location for table unity_table_test.managed_delta_time_travel_t
    When query
      """
      SELECT id, name FROM unity_table_test.managed_delta_time_travel_t VERSION AS OF 0 ORDER BY id
      """
    Then query result ordered
      | id | name |
    When query
      """
      SELECT id, name FROM unity_table_test.managed_delta_time_travel_t VERSION AS OF 1 ORDER BY id
      """
    Then query result ordered
      | id | name |
      | 1  | one  |
    When query
      """
      SELECT id, name FROM unity_table_test.managed_delta_time_travel_t ORDER BY id
      """
    Then query result ordered
      | id | name |
      | 1  | one  |
      | 2  | two  |
    Then Unity Catalog Delta commit for table unity_table_test.managed_delta_time_travel_t version 2 references staged Delta commit in location

  Scenario: Direct path read of catalog-managed Delta table requires catalog replay context
    Given statement
      """
      CREATE TABLE unity_table_test.managed_delta_path_read_t
      USING delta
      AS SELECT * FROM VALUES
        (1, 'one')
      AS t(id, name)
      """
    Given variable location for table unity_table_test.managed_delta_path_read_t
    When query template
      """
      SELECT id, name FROM delta.`{{ location.string }}` ORDER BY id
      """
    Then query error catalog commit replay context

  Scenario: Metadata ALTER commits through the catalog for managed Delta tables
    Given statement
      """
      CREATE TABLE unity_table_test.managed_delta_alter_t (
        id INT,
        name STRING
      )
      USING delta
      """
    When query
      """
      SELECT id, name FROM unity_table_test.managed_delta_alter_t ORDER BY id
      """
    Then query result ordered
      | id | name |
    Given statement
      """
      ALTER TABLE unity_table_test.managed_delta_alter_t
      SET TBLPROPERTIES ('my.tag' = 'blocked')
      """
    Given statement
      """
      ALTER TABLE unity_table_test.managed_delta_alter_t
      ADD CONSTRAINT positive_id CHECK (id > 0)
      """
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_alter_t VALUES (1, 'ok')
      """
    Given statement with error DELTA_VIOLATE_CONSTRAINT_WITH_VALUES
      """
      INSERT INTO unity_table_test.managed_delta_alter_t VALUES (-1, 'bad')
      """
    When query
      """
      SELECT id, name FROM unity_table_test.managed_delta_alter_t ORDER BY id
      """
    Then query result ordered
      | id | name |
      | 1  | ok   |
    Given statement
      """
      ALTER TABLE unity_table_test.managed_delta_alter_t
      ALTER COLUMN name SET DEFAULT 'unknown'
      """

  Scenario: Partitioned managed Delta table bootstraps Delta metadata from Unity Catalog
    Given statement
      """
      CREATE TABLE unity_table_test.managed_delta_partitioned_t (
        id INT,
        bucket INT,
        name STRING
      )
      USING delta
      PARTITIONED BY (bucket)
      TBLPROPERTIES (my.tag = 'managed')
      """
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_partitioned_t VALUES
        (1, 10, 'one'),
        (2, 20, 'two')
      """
    Given variable location for table unity_table_test.managed_delta_partitioned_t
    When query
      """
      SELECT id, bucket, name FROM unity_table_test.managed_delta_partitioned_t ORDER BY id
      """
    Then query result ordered
      | id | bucket | name |
      | 1  | 10     | one  |
      | 2  | 20     | two  |
    Then Unity Catalog table unity_table_test.managed_delta_partitioned_t is a managed Delta table
    Then Unity Catalog table unity_table_test.managed_delta_partitioned_t storage location is under managed storage root
    Then Unity Catalog table unity_table_test.managed_delta_partitioned_t table id matches Delta metadata in location
    Then delta log first commit protocol and metadata contains
      | path                                | value     |
      | metaData.partitionColumns           | ["bucket"] |
      | metaData.configuration["my.tag"]    | "managed" |
    Then Unity Catalog Delta API delta log first commit protocol and metadata contains
      | path                                             | value |
      | metaData.configuration["delta.checkpointPolicy"] | "v2"  |
    Then Unity Catalog Delta commit for table unity_table_test.managed_delta_partitioned_t version 1 references staged Delta commit in location

  Scenario: Show catalog table properties reads Unity managed Delta tables before and after writes
    Given statement
      """
      CREATE TABLE sail.sail_test_catalog.unity_table_test.show_properties (id INT) USING delta
      TBLPROPERTIES ('custom.show' = 'initial')
      """
    When query
      """
      SHOW TBLPROPERTIES sail.sail_test_catalog.unity_table_test.show_properties
      """
    Then query result row where "key" is "custom.show" has "value" equal to "initial"
    Then query schema
      """
      root
       |-- key: string (nullable = false)
       |-- value: string (nullable = false)
      """
    When query
      """
      SHOW TBLPROPERTIES sail.sail_test_catalog.unity_table_test.show_properties ('custom.show')
      """
    Then query result
      | key | value |
      | custom.show | initial |
    When query
      """
      SHOW TBLPROPERTIES sail.sail_test_catalog.unity_table_test.show_properties ('custom.missing')
      """
    Then query result row where "key" is "custom.missing" has "value" containing "does not have property: custom.missing"
    Given statement
      """
      INSERT INTO sail.sail_test_catalog.unity_table_test.show_properties VALUES (1)
      """
    When query
      """
      SHOW TBLPROPERTIES sail.sail_test_catalog.unity_table_test.show_properties ('custom.show')
      """
    Then query result
      | key | value |
      | custom.show | initial |

  Scenario: CREATE TABLE IF NOT EXISTS succeeds idempotently on existing populated managed table
    Given statement
      """
      CREATE TABLE unity_table_test.managed_delta_idemp_t (id INT, val STRING) USING delta
      """
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_idemp_t VALUES (1, 'keep')
      """
    Given statement
      """
      CREATE TABLE IF NOT EXISTS unity_table_test.managed_delta_idemp_t (id INT, val STRING) USING delta
      """
    When query
      """
      SELECT id, val FROM unity_table_test.managed_delta_idemp_t ORDER BY id
      """
    Then query result ordered
      | id | val  |
      | 1  | keep |

  Scenario: TIMESTAMP AS OF and VERSION AS OF read across unpublished ratified staged commits
    Given statement
      """
      CREATE TABLE unity_table_test.managed_delta_tt_unpublished_t (
        id INT,
        val STRING
      )
      USING delta
      """
    Given variable location for table unity_table_test.managed_delta_tt_unpublished_t
    Given published Delta commit path for version 1 in location is blocked
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_tt_unpublished_t VALUES (1, 'v1')
      """
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_tt_unpublished_t VALUES (2, 'v2')
      """
    Given variable v1_ts for ISO timestamp of staged Delta commit version 1 in location
    Given blocked published Delta commit path for version 1 in location is removed
    When query template
      """
      SELECT id, val FROM unity_table_test.managed_delta_tt_unpublished_t TIMESTAMP AS OF '{{ v1_ts }}' ORDER BY id
      """
    Then query result ordered
      | id | val |
      | 1  | v1  |
    When query
      """
      SELECT id, val FROM unity_table_test.managed_delta_tt_unpublished_t VERSION AS OF 1 ORDER BY id
      """
    Then query result ordered
      | id | val |
      | 1  | v1  |
    When query
      """
      SELECT id, val FROM unity_table_test.managed_delta_tt_unpublished_t ORDER BY id
      """
    Then query result ordered
      | id | val |
      | 1  | v1  |
      | 2  | v2  |

  Scenario: VARIANT columns work top-level and nested with column mapping on Delta REST API
    Given statement
      """
      CREATE TABLE unity_table_test.managed_delta_variant_t (
        id INT,
        v VARIANT,
        nested STRUCT<inner_v: VARIANT, tag: STRING>
      )
      USING delta
      TBLPROPERTIES ('delta.columnMapping.mode' = 'name')
      """
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_variant_t
      SELECT
        1 AS id,
        parse_json('{"k":42}') AS v,
        named_struct('inner_v', parse_json('[1,2]'), 'tag', 'ok') AS nested
      """
    When query
      """
      SELECT id, to_json(v) AS vj, to_json(nested.inner_v) AS iv, nested.tag AS tag
      FROM unity_table_test.managed_delta_variant_t
      """
    Then query result ordered
      | id | vj       | iv    | tag |
      | 1  | {"k":42} | [1,2] | ok  |

  Scenario: Managed Delta column features round-trip DEFAULT, GENERATED ALWAYS AS, IDENTITY, and comments
    Given Unity Catalog Delta REST API is available
    Given statement
      """
      CREATE TABLE unity_table_test.managed_delta_col_features_t (
        seq BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 10 INCREMENT BY 5) COMMENT 'identity seq',
        qty INT DEFAULT 3 COMMENT 'item quantity',
        total INT GENERATED ALWAYS AS (qty * 2) COMMENT 'computed total'
      )
      USING delta
      TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')
      """
    Given statement
      """
      INSERT INTO unity_table_test.managed_delta_col_features_t (qty) VALUES (DEFAULT), (7)
      """
    When query
      """
      SELECT seq, qty, total FROM unity_table_test.managed_delta_col_features_t ORDER BY seq
      """
    Then query result ordered
      | seq | qty | total |
      | 10  | 3   | 6     |
      | 15  | 7   | 14    |
    When query
      """
      DESCRIBE TABLE unity_table_test.managed_delta_col_features_t
      """
    Then query result ordered
      | col_name | data_type | comment        |
      | seq      | bigint    | identity seq   |
      | qty      | int       | item quantity  |
      | total    | int       | computed total |

  Scenario: Managed Delta rejects VOID columns, containers, and partitions before staging
    Given Unity Catalog Delta REST API is available
    Given statement with error (?i)void|null|not supported
      """
      CREATE TABLE unity_table_test.managed_delta_void_t (
        id INT,
        v VOID COMMENT 'void column'
      )
      USING delta
      """
    Given statement with error (?i)void|null|not supported
      """
      CREATE TABLE unity_table_test.managed_delta_bad_void_struct (
        id INT,
        s STRUCT<v: VOID>
      )
      USING delta
      """
    Given statement with error (?i)void|null|not supported
      """
      CREATE TABLE unity_table_test.managed_delta_bad_void_arr (
        id INT,
        arr ARRAY<VOID>
      )
      USING delta
      """
    Given statement with error (?i)void|null|partition|not supported
      """
      CREATE TABLE unity_table_test.managed_delta_bad_void_part (
        id INT,
        p VOID
      )
      USING delta
      PARTITIONED BY (p)
      """

  Scenario: Managed Delta DESCRIBE and table comments refresh authoritatively on set, empty string, and NULL
    Given Unity Catalog Delta REST API is available
    Given statement
      """
      CREATE TABLE unity_table_test.managed_delta_comment_refresh_t (
        id INT COMMENT 'first col'
      )
      USING delta
      COMMENT 'initial comment'
      """
    Given statement
      """
      ALTER TABLE unity_table_test.managed_delta_comment_refresh_t
      ADD COLUMNS (extra STRING COMMENT 'added col')
      """
    When query
      """
      DESCRIBE TABLE unity_table_test.managed_delta_comment_refresh_t
      """
    Then query result ordered
      | col_name | data_type | comment   |
      | id       | int       | first col |
      | extra    | string    | added col |
    Given statement
      """
      COMMENT ON TABLE unity_table_test.managed_delta_comment_refresh_t IS 'updated comment'
      """
    When query
      """
      DESCRIBE TABLE EXTENDED unity_table_test.managed_delta_comment_refresh_t
      """
    Then query result row where "col_name" is "Comment" has "data_type" equal to "updated comment"
    Given statement
      """
      COMMENT ON TABLE unity_table_test.managed_delta_comment_refresh_t IS ''
      """
    When query
      """
      DESCRIBE TABLE EXTENDED unity_table_test.managed_delta_comment_refresh_t
      """
    Then query result row where "col_name" is "Comment" has "data_type" equal to ""
    Given statement
      """
      COMMENT ON TABLE unity_table_test.managed_delta_comment_refresh_t IS NULL
      """
    When query
      """
      DESCRIBE TABLE EXTENDED unity_table_test.managed_delta_comment_refresh_t
      """
    Then query result does not have row where "col_name" is "Comment"

  Scenario: Managed table creation canonicalizes required properties and rejects reserved or non-Delta requests
    Given Unity Catalog Delta REST API is available
    Given statement
      """
      CREATE TABLE unity_table_test.managed_delta_canon_props_t (id INT)
      USING delta
      OPTIONS ('write_stats_as_json' = 'false')
      TBLPROPERTIES (
        'delta.checkpointPolicy' = 'V2',
        'delta.checkpoint.writeStatsAsJson' = 'TRUE',
        'delta.checkpoint.writeStatsAsStruct' = 'TRUE',
        'delta.enableDeletionVectors' = 'TRUE',
        'delta.enableInCommitTimestamps' = 'TRUE'
      )
      """
    Given variable location for table unity_table_test.managed_delta_canon_props_t
    Then Unity Catalog Delta API delta log first commit protocol and metadata contains
      | path                                                            | value  |
      | metaData.configuration["delta.checkpointPolicy"]                | "v2"   |
      | metaData.configuration["delta.checkpoint.writeStatsAsJson"]     | "true" |
      | metaData.configuration["delta.checkpoint.writeStatsAsStruct"]   | "true" |
      | metaData.configuration["delta.enableDeletionVectors"]           | "true" |
      | metaData.configuration["delta.enableInCommitTimestamps"]        | "true" |
    Given statement with error (?i)tableId|cannot
      """
      CREATE TABLE unity_table_test.managed_delta_bad_table_id (id INT)
      USING delta
      TBLPROPERTIES ('io.unitycatalog.tableId' = '00000000-0000-0000-0000-000000000000')
      """
    Given statement with error (?i)is_managed_location|reserved|cannot
      """
      CREATE TABLE unity_table_test.managed_delta_bad_managed_loc (id INT)
      USING delta
      TBLPROPERTIES ('is_managed_location' = 'true')
      """
    Given statement with error (?i)catalogManaged|supported
      """
      CREATE TABLE unity_table_test.managed_delta_bad_cm_prop (id INT)
      USING delta
      TBLPROPERTIES ('delta.feature.catalogManaged' = 'false')
      """
    Given statement with error (?i)LOCATION|managed|Delta
      """
      CREATE TABLE unity_table_test.managed_parquet_no_loc (id INT)
      USING parquet
      """

  Scenario: Managed Delta ADD CONSTRAINT and direct Delta path versus catalog precedence
    Given Unity Catalog Delta REST API is available
    Given statement
      """
      CREATE TABLE unity_table_test.managed_checked_items (id INT, amount INT)
      USING delta
      """
    Given statement
      """
      INSERT INTO unity_table_test.managed_checked_items VALUES (1, 10)
      """
    Given statement with error (?i)__CHAR_VARCHAR_STRING_LENGTH_CHECK__
      """
      ALTER TABLE unity_table_test.managed_checked_items
      ADD CONSTRAINT __char_varchar_string_length_check__ CHECK (amount > 0)
      """
    Given statement
      """
      ALTER TABLE unity_table_test.managed_checked_items
      ADD CONSTRAINT pos_amount CHECK (amount > 0)
      """
    Given statement with error DELTA_VIOLATE_CONSTRAINT_WITH_VALUES
      """
      INSERT INTO unity_table_test.managed_checked_items VALUES (2, 0)
      """
    Given statement
      """
      INSERT INTO unity_table_test.managed_checked_items VALUES (2, 25)
      """
    When query
      """
      SELECT id, amount FROM unity_table_test.managed_checked_items ORDER BY id
      """
    Then query result ordered
      | id | amount |
      | 1  | 10     |
      | 2  | 25     |
    Given variable direct_dir for temporary directory uc_direct_delta_path
    Given statement template
      """
      CREATE TABLE delta.`{{ direct_dir.string }}` (id INT)
      USING delta
      AS SELECT 40 AS id
      """
    Given statement template
      """
      INSERT INTO delta.`{{ direct_dir.string }}` VALUES (42)
      """
    When query template
      """
      SELECT id FROM delta.`{{ direct_dir.string }}` ORDER BY id
      """
    Then query result ordered
      | id |
      | 40 |
      | 42 |
    When query
      """
      SELECT * FROM delta.nonexistent_uc_table
      """
    Then query error (?i)not found
