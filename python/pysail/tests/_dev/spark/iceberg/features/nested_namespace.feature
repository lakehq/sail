# SPDX-License-Identifier: Apache-2.0

@sail-only
Feature: Iceberg tables in nested namespaces

  Background:
    Given statement
      """
      CREATE NAMESPACE sail.ns_ice
      """
    Given final statement
      """
      DROP NAMESPACE sail.ns_ice CASCADE
      """
    Given statement
      """
      CREATE NAMESPACE sail.ns_ice.child
      """
    Given final statement
      """
      DROP NAMESPACE sail.ns_ice.child CASCADE
      """

  Scenario: Row operations in a nested namespace leave the same table name in the parent unchanged
    Given variable target for temporary directory target
    Given variable parent for temporary directory parent
    Given statement template
      """
      CREATE TABLE sail.ns_ice.child.t (v INT) USING iceberg LOCATION {{ target.uri }}
      """
    Given statement template
      """
      CREATE TABLE sail.ns_ice.t (v INT) USING iceberg LOCATION {{ parent.uri }}
      """
    Given statement
      """
      INSERT INTO sail.ns_ice.child.t VALUES (1), (2)
      """
    Given statement
      """
      INSERT INTO sail.ns_ice.t VALUES (3), (4)
      """
    Given statement
      """
      DELETE FROM sail.ns_ice.child.t WHERE child.t.v = 1
      """
    Given statement
      """
      UPDATE sail.ns_ice.child.t AS d SET v = d.v + 1 WHERE d.v = 2
      """
    Given statement
      """
      MERGE INTO sail.ns_ice.child.t AS d USING sail.ns_ice.t AS s ON d.v = s.v
      WHEN MATCHED THEN UPDATE SET v = s.v + 10
      WHEN NOT MATCHED THEN INSERT (v) VALUES (s.v)
      """
    When query
      """
      SELECT v FROM sail.ns_ice.child.t ORDER BY v
      """
    Then query result ordered
      | v  |
      | 4  |
      | 13 |
    When query
      """
      SELECT v FROM sail.ns_ice.t ORDER BY v
      """
    Then query result ordered
      | v |
      | 3 |
      | 4 |

  Scenario: An exact table in a nested namespace takes precedence over an Iceberg metadata table
    Given variable base for temporary directory base
    Given variable snapshots for temporary directory snapshots
    Given statement template
      """
      CREATE TABLE sail.ns_ice.child (v INT) USING iceberg LOCATION {{ base.uri }}
      """
    Given statement
      """
      INSERT INTO sail.ns_ice.child VALUES (1)
      """
    Given statement template
      """
      CREATE TABLE sail.ns_ice.child.snapshots USING parquet LOCATION {{ snapshots.uri }} AS SELECT 42 AS marker
      """
    When query
      """
      SELECT marker FROM sail.ns_ice.child.snapshots
      """
    Then query result
      | marker |
      | 42     |
    Given statement
      """
      DROP TABLE sail.ns_ice.child.snapshots
      """
    When query
      """
      SELECT count(snapshot_id) AS n FROM sail.ns_ice.child.snapshots
      """
    Then query result
      | n |
      | 1 |
