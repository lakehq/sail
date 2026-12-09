# SPDX-License-Identifier: Apache-2.0

Feature: Delta Lake Locale.ROOT case-insensitive schema, partition, and REPLACE WHERE handling

  Rule: Duplicate case-colliding columns and nested struct fields are rejected under Locale.ROOT

    Scenario: CREATE TABLE rejects top-level and nested non-ASCII Locale.ROOT duplicate column names
      Given variable location for temporary directory delta_ci_dup_cols
      Given final statement
        """
        DROP TABLE IF EXISTS delta_ci_dup_top
        """
      Given final statement
        """
        DROP TABLE IF EXISTS delta_ci_dup_nested
        """
      Given statement template with error DELTA_DUPLICATE_COLUMNS_FOUND
        """
        CREATE TABLE delta_ci_dup_top (
          `Éclair` INT,
          `éclair` INT
        )
        USING DELTA
        LOCATION {{ location.sql }}
        """
      Given statement template with error DELTA_DUPLICATE_COLUMNS_FOUND
        """
        CREATE TABLE delta_ci_dup_nested (
          id INT,
          payload STRUCT<`Éclair`: INT, `éclair`: STRING>
        )
        USING DELTA
        LOCATION {{ location.sql }}
        """

    Scenario: Locale.ROOT distinct Unicode pairs (i/İ, I/ı, S/ſ) do not collide as duplicate columns
      Given variable location for temporary directory delta_ci_locale_root_distinct
      Given final statement
        """
        SET spark.sql.caseSensitive = false
        """
      Given final statement
        """
        DROP TABLE IF EXISTS delta_ci_locale_root_distinct
        """
      Given statement template
        """
        CREATE TABLE delta_ci_locale_root_distinct (
          `i` INT,
          `İ` INT,
          `ı` INT,
          `S` INT,
          `ſ` INT
        )
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES ('delta.columnMapping.mode' = 'name')
        """
      Given statement
        """
        INSERT INTO delta_ci_locale_root_distinct VALUES (1, 2, 3, 4, 5)
        """
      Given statement
        """
        SET spark.sql.caseSensitive = true
        """
      When query
        """
        SELECT `i`, `İ`, `ı`, `S`, `ſ` FROM delta_ci_locale_root_distinct
        """
      Then query result ordered
        | i | İ | ı | S | ſ |
        | 1 | 2 | 3 | 4 | 5 |

  Rule: Partition columns match case-insensitively and preserve canonical schema field casing

    Scenario: CREATE TABLE PARTITIONED BY resolves non-ASCII case-differing partition column to canonical schema casing
      Given variable location for temporary directory delta_ci_part_canonical
      Given final statement
        """
        DROP TABLE IF EXISTS delta_ci_part_canonical
        """
      Given statement template
        """
        CREATE TABLE delta_ci_part_canonical (
          id INT,
          `Éclair` STRING
        )
        USING DELTA
        PARTITIONED BY (`éclair`)
        LOCATION {{ location.sql }}
        """
      Then delta log first commit protocol and metadata contains
        | path                      | value        |
        | metaData.partitionColumns | ["Éclair"]   |
      Given statement
        """
        INSERT INTO delta_ci_part_canonical VALUES (1, 'choux'), (2, 'vanilla')
        """
      When query
        """
        SELECT id, `éclair` AS e FROM delta_ci_part_canonical ORDER BY id
        """
      Then query result ordered
        | id | e       |
        | 1  | choux   |
        | 2  | vanilla |

  Rule: Conditional overwrite (REPLACE WHERE) aligns case-differing columns and nested struct fields

    Scenario: INSERT INTO REPLACE WHERE aligns case-differing top-level, partition, and nested struct fields
      Given variable location for temporary directory delta_ci_replace_where
      Given final statement
        """
        DROP TABLE IF EXISTS delta_ci_replace_where
        """
      Given statement template
        """
        CREATE TABLE delta_ci_replace_where (
          `Id` INT,
          `PartCol` STRING,
          `Payload` STRUCT<`Éclair`: INT, `Label`: STRING>
        )
        USING DELTA
        PARTITIONED BY (`PartCol`)
        LOCATION {{ location.sql }}
        TBLPROPERTIES ('delta.columnMapping.mode' = 'name')
        """
      Given statement
        """
        INSERT INTO delta_ci_replace_where VALUES
          (1, 'A', named_struct('Éclair', 10, 'Label', 'keep-b-drop-a')),
          (2, 'B', named_struct('Éclair', 20, 'Label', 'survives'))
        """
      Given statement
        """
        INSERT INTO delta_ci_replace_where
        REPLACE WHERE `partcol` = 'A'
        SELECT
          3 AS `id`,
          'A' AS `partcol`,
          named_struct('éclair', 30, 'label', 'replaced') AS `payload`
        """
      Then delta log latest effective protocol and metadata contains
        | path                      | value         |
        | metaData.partitionColumns | ["PartCol"]   |
      When query
        """
        SELECT `Id`, `PartCol`, `Payload`.`Éclair` AS eclair, `Payload`.`Label` AS label
        FROM delta_ci_replace_where
        ORDER BY `Id`
        """
      Then query result ordered
        | Id | PartCol | eclair | label    |
        | 2  | B       | 20     | survives |
        | 3  | A       | 30     | replaced |

    Scenario: REPLACECOLUMNS DDL rejects case-colliding nested struct fields
      Given variable location for temporary directory delta_ci_replace_cols_dup
      Given final statement
        """
        SET spark.sql.caseSensitive = false
        """
      Given final statement
        """
        DROP TABLE IF EXISTS delta_ci_replace_cols_dup
        """
      Given statement
        """
        SET spark.sql.caseSensitive = true
        """
      Given statement template
        """
        CREATE TABLE delta_ci_replace_cols_dup (
          id INT,
          payload STRUCT<a: INT>
        )
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES ('delta.columnMapping.mode' = 'name')
        """
      Given statement with error DELTA_DUPLICATE_COLUMNS_FOUND
        """
        ALTER TABLE delta_ci_replace_cols_dup
        REPLACE COLUMNS (id INT, payload STRUCT<`Abc`: INT, `aBC`: INT>)
        """

    Scenario: Kelvin U+212A folds to k under Locale.ROOT and duplicate fields inside ARRAY and MAP structs are rejected
      Given variable location for temporary directory delta_ci_kelvin_and_containers
      Given variable loc_dup for temporary directory delta_ci_dup_containers
      Given final statement
        """
        DROP TABLE IF EXISTS delta_ci_kelvin_tbl
        """
      Given final statement
        """
        DROP TABLE IF EXISTS delta_ci_dup_kelvin
        """
      Given final statement
        """
        DROP TABLE IF EXISTS delta_ci_dup_arr
        """
      Given final statement
        """
        DROP TABLE IF EXISTS delta_ci_dup_map
        """
      Given statement template with error DELTA_DUPLICATE_COLUMNS_FOUND
        """
        CREATE TABLE delta_ci_dup_kelvin (
          `Key` INT,
          `key` INT
        )
        USING DELTA
        LOCATION {{ loc_dup.sql }}
        """
      Given statement template with error DELTA_DUPLICATE_COLUMNS_FOUND
        """
        CREATE TABLE delta_ci_dup_arr (
          id INT,
          arr ARRAY<STRUCT<x: INT, X: INT>>
        )
        USING DELTA
        LOCATION {{ loc_dup.sql }}
        """
      Given statement template with error DELTA_DUPLICATE_COLUMNS_FOUND
        """
        CREATE TABLE delta_ci_dup_map (
          id INT,
          mp MAP<STRING, STRUCT<k: INT, K: INT>>
        )
        USING DELTA
        LOCATION {{ loc_dup.sql }}
        """
      Given statement template
        """
        CREATE TABLE delta_ci_kelvin_tbl (
          `Key` INT,
          note STRING
        )
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES ('delta.columnMapping.mode' = 'name')
        """
      Given statement
        """
        INSERT INTO delta_ci_kelvin_tbl BY NAME
        SELECT 7 AS `key`, 'kelvin' AS note
        """
      When query
        """
        SELECT `Key` AS k, note FROM delta_ci_kelvin_tbl
        """
      Then query result ordered
        | k | note   |
        | 7 | kelvin |

    Scenario: SQL INSERT BY NAME, UPDATE, and MERGE use Spark Catalyst equalsIgnoreCase consistently across planning and execution
      Given variable location for temporary directory delta_sql_catalyst_ci
      Given final statement
        """
        DROP TABLE IF EXISTS delta_sql_catalyst_ci_tbl
        """
      Given statement template
        """
        CREATE TABLE delta_sql_catalyst_ci_tbl (
          Id INT,
          s STRUCT<Id: INT, Score: INT>
        )
        USING DELTA
        LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_sql_catalyst_ci_tbl BY NAME
        SELECT 1 AS `ıd`, named_struct('ıd', 10, 'ſcore', 20) AS s
        """
      Given statement
        """
        UPDATE delta_sql_catalyst_ci_tbl
        SET s = named_struct('ıd', 30, 'ſcore', 40)
        WHERE `ıd` = 1
        """
      Given statement with error (?i)duplicate|multiple|already|assigned|Id
        """
        UPDATE delta_sql_catalyst_ci_tbl
        SET Id = 2, `ıd` = 3
        WHERE Id = 1
        """
      Given statement
        """
        MERGE INTO delta_sql_catalyst_ci_tbl AS t
        USING (SELECT 1 AS k) AS src
        ON t.`ıd` = src.k
        WHEN MATCHED THEN UPDATE SET
          t.s = named_struct('ıd', 50, 'ſcore', 60)
        """
      When query
        """
        SELECT Id, s.Id AS sid, s.Score AS sc FROM delta_sql_catalyst_ci_tbl
        """
      Then query result ordered
        | Id | sid | sc |
        | 1  | 50  | 60 |
