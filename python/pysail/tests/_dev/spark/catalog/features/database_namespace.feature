# SPDX-License-Identifier: Apache-2.0

Feature: Database, schema, and namespace aliases

  Scenario Outline: Database, schema, and namespace keywords are interchangeable
    Given statement
      """
      CREATE <create_keyword> <name> COMMENT '<comment>'
      """
    Given final statement
      """
      DROP <drop_keyword> IF EXISTS <name>
      """
    When query
      """
      SHOW <show_keyword> LIKE '<name>'
      """
    Then query result
      | name   | catalog | description | locationUri |
      | <name> | sail    | <comment>   | NULL        |
    When query
      """
      DESCRIBE <describe_keyword> EXTENDED <name>
      """
    Then query result row where "info_name" is "Namespace Name" has "info_value" equal to "<name>"
    Then query result row where "info_name" is "Comment" has "info_value" equal to "<comment>"
    Given statement
      """
      DROP <drop_keyword> <name>
      """
    When query
      """
      SHOW <show_keyword> LIKE '<name>'
      """
    Then query result
      | name | catalog | description | locationUri |

    Examples:
      | create_keyword | show_keyword | describe_keyword | drop_keyword | name              | comment              |
      | DATABASE       | NAMESPACES    | SCHEMA           | NAMESPACE    | alias_database_ns | database via aliases |
      | SCHEMA         | DATABASES     | NAMESPACE        | DATABASE     | alias_schema_ns   | schema via aliases   |
      | NAMESPACE      | SCHEMAS       | DATABASE         | SCHEMA       | alias_namespace   | namespace alias      |

  Scenario: Duplicate database, schema, and namespace names conflict
    Given statement
      """
      CREATE DATABASE alias_duplicate
      """
    Given final statement
      """
      DROP DATABASE IF EXISTS alias_duplicate
      """
    Given statement with error .*
      """
      CREATE SCHEMA alias_duplicate
      """
    Given statement with error .*
      """
      CREATE NAMESPACE alias_duplicate
      """

  Rule: Tables can be read by their full names in nested namespaces
    Background:
      Given statement
        """
        CREATE NAMESPACE sail.ns_read
        """
      Given final statement
        """
        DROP NAMESPACE sail.ns_read CASCADE
        """
      Given statement
        """
        CREATE NAMESPACE sail.ns_read.inner_db
        """
      Given final statement
        """
        DROP NAMESPACE sail.ns_read.inner_db CASCADE
        """
      Given statement
        """
        CREATE TABLE sail.ns_read.inner_db.t USING parquet AS SELECT 7 AS v
        """

    @sail-only
    Scenario: A nested namespace supports suffix-qualified columns and fully qualified stars
      When query
        """
        SELECT inner_db.t.v AS by_suffix, sail.ns_read.inner_db.t.*
        FROM sail.ns_read.inner_db.t
        """
      Then query result
        | by_suffix | v |
        | 7         | 7 |

    @sail-only
    Scenario: INSERT SELECT reads from a nested namespace into a deeper one
      Given statement
        """
        CREATE NAMESPACE sail.ns_read.inner_db.child
        """
      Given final statement
        """
        DROP NAMESPACE sail.ns_read.inner_db.child CASCADE
        """
      Given statement
        """
        CREATE TABLE sail.ns_read.inner_db.child.t (v INT) USING parquet
        """
      Given statement
        """
        INSERT INTO sail.ns_read.inner_db.child.t SELECT v + 1 FROM sail.ns_read.inner_db.t
        """
      When query
        """
        SELECT v FROM sail.ns_read.inner_db.child.t
        """
      Then query result
        | v |
        | 8 |

    @sail-only
    Scenario: A temporary view and a CTE shadow only the short name of a nested namespace table
      Given statement
        """
        CREATE TEMP VIEW t AS SELECT 8 AS v
        """
      Given final statement
        """
        DROP VIEW IF EXISTS t
        """
      When query
        """
        SELECT t.v AS short_name, n.v AS full_name FROM t CROSS JOIN sail.ns_read.inner_db.t AS n
        """
      Then query result
        | short_name | full_name |
        | 8          | 7         |
      When query
        """
        WITH t AS (SELECT 9 AS v)
        SELECT t.v AS short_name, n.v AS full_name FROM t CROSS JOIN sail.ns_read.inner_db.t AS n
        """
      Then query result
        | short_name | full_name |
        | 9          | 7         |
