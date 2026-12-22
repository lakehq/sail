# SPDX-License-Identifier: Apache-2.0

Feature: Describe tables without the TABLE keyword

  Background:
    Given final statement
      """
      DROP VIEW IF EXISTS describe_target
      """
    Given statement
      """
      CREATE OR REPLACE TEMPORARY VIEW describe_target AS SELECT CAST(1 AS INT) AS x
      """

  Scenario Outline: Describe a view with an optional TABLE keyword
    When query
      """
      <describe> describe_target
      """
    Then query result ordered
      | col_name | data_type | comment |
      | x        | int       | NULL    |

    Examples:
      | describe       |
      | DESCRIBE       |
      | DESC           |
      | DESCRIBE TABLE |
      | DESC TABLE     |

  Scenario Outline: Describe extended and formatted view metadata
    When query
      """
      <describe> describe_target
      """
    Then query result row where "col_name" is "x" has "data_type" equal to "int"
    And query result has row where "col_name" is "# Detailed Table Information"

    Examples:
      | describe                 |
      | DESCRIBE EXTENDED        |
      | DESC FORMATTED           |
      | DESCRIBE TABLE EXTENDED  |
      | DESCRIBE TABLE FORMATTED |

  Scenario: Describe a qualified persistent table
    Given final statement
      """
      DROP TABLE IF EXISTS default.describe_persistent_target
      """
    Given statement
      """
      CREATE TABLE default.describe_persistent_target (x INT COMMENT 'value')
      """
    When query
      """
      DESCRIBE default.describe_persistent_target
      """
    Then query result ordered
      | col_name | data_type | comment |
      | x        | int       | value   |

  Scenario Outline: A keyword can name a table to describe
    Given final statement
      """
      DROP VIEW IF EXISTS `<name>`
      """
    Given statement
      """
      CREATE OR REPLACE TEMPORARY VIEW `<name>` AS SELECT CAST(1 AS INT) AS x
      """
    When query
      """
      <describe> <name>
      """
    Then query result ordered
      | col_name | data_type | comment |
      | x        | int       | NULL    |

    Examples:
      | describe       | name      |
      | DESCRIBE       | select    |
      | DESCRIBE       | values    |
      | DESCRIBE       | query     |
      | DESCRIBE       | table     |
      | DESCRIBE TABLE | table     |
      | DESCRIBE       | formatted |
      | DESCRIBE       | extended  |
      | DESCRIBE TABLE | formatted |
      | DESCRIBE TABLE | extended  |
      | DESC TABLE     | formatted |
      | DESC TABLE     | extended  |

  Scenario: External Delta table registration and out-of-band log updates refresh DESCRIBE metadata
    Given variable location for temporary directory describe_external_delta_sync
    Given final statement
      """
      DROP TABLE IF EXISTS default.describe_ext_seed
      """
    Given final statement
      """
      DROP TABLE IF EXISTS default.describe_ext_registered
      """
    Given statement template
      """
      CREATE TABLE default.describe_ext_seed (
        p STRING COMMENT 'part col',
        id INT COMMENT 'id col'
      )
      USING delta
      PARTITIONED BY (p)
      LOCATION {{ location.sql }}
      COMMENT 'initial delta comment'
      TBLPROPERTIES ('custom.tag' = 'v1')
      """
    Given statement template
      """
      CREATE TABLE default.describe_ext_registered
      USING delta
      LOCATION {{ location.sql }}
      """
    When query
      """
      DESCRIBE default.describe_ext_registered
      """
    Then query result ordered
      | col_name | data_type | comment  |
      | p        | string    | part col |
      | id       | int       | id col   |
    When query
      """
      DESCRIBE EXTENDED default.describe_ext_registered
      """
    Then query result row where "col_name" is "Table Properties" has "data_type" containing "custom.tag=v1"
    Given statement
      """
      ALTER TABLE default.describe_ext_seed ADD COLUMNS (extra BIGINT COMMENT 'added out of band')
      """
    Given statement
      """
      ALTER TABLE default.describe_ext_seed SET TBLPROPERTIES ('custom.tag' = 'v2')
      """
    When query
      """
      DESCRIBE default.describe_ext_registered
      """
    Then query result ordered
      | col_name | data_type | comment           |
      | p        | string    | part col          |
      | id       | int       | id col            |
      | extra    | bigint    | added out of band |
    When query
      """
      DESCRIBE EXTENDED default.describe_ext_registered
      """
    Then query result row where "col_name" is "Table Properties" has "data_type" containing "custom.tag=v2"

  @sail-only
  Scenario Outline: SHOW CREATE TABLE preserves verbatim temporal column defaults on <format> tables
    Given variable location for temporary directory show_create_verbatim_<format>
    Given final statement
      """
      DROP TABLE IF EXISTS default.show_create_verbatim_<format>
      """
    Given statement template
      """
      CREATE TABLE default.show_create_verbatim_<format> (
        id INT,
        ts TIMESTAMP DEFAULT TIMESTAMP '2026-01-15 10:00:00',
        d DATE DEFAULT current_date()
      )
      USING <format>
      LOCATION {{ location.sql }}
      """
    When query
      """
      SHOW CREATE TABLE default.show_create_verbatim_<format>
      """
    Then query scalar result matches "TIMESTAMP '2026-01-15 10:00:00'"
    And query scalar result matches "(?i)current_date\s*\(\s*\)"

    Examples:
      | format  |
      | parquet |
      | delta   |
