# SPDX-License-Identifier: Apache-2.0

Feature: Delta Lake SQL time travel

  Rule: SQL time travel works for named and direct Delta reads

    Background:
      Given variable location for temporary directory delta_sql_time_travel
      Given variable delta_log for delta log of location
      Given final statement
        """
        DROP TABLE IF EXISTS delta_sql_time_travel_test
        """
      Given statement template
        """
        CREATE TABLE delta_sql_time_travel_test (
          id INT,
          value STRING
        )
        USING DELTA
        LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_sql_time_travel_test VALUES (1, 'v0')
        """
      Given statement
        """
        INSERT INTO delta_sql_time_travel_test VALUES (2, 'v1')
        """
      Given statement
        """
        INSERT OVERWRITE TABLE delta_sql_time_travel_test VALUES (3, 'v2')
        """
      Given delta log JSON files for versions 0 in delta_log are backdated by 5 seconds
      Given delta log JSON files for versions 1 in delta_log are backdated by 4 seconds
      Given delta log JSON files for versions 2 in delta_log are backdated by 3 seconds

    Scenario: SQL supports version, timestamp, and scalar-subquery time travel on Delta
      When query
        """
        SELECT * FROM delta_sql_time_travel_test VERSION AS OF 2 ORDER BY id
        """
      Then query result ordered
        | id | value |
        | 1  | v0    |
        | 2  | v1    |

      When query
        """
        SELECT * FROM delta_sql_time_travel_test TIMESTAMP AS OF current_timestamp() - INTERVAL 2 seconds ORDER BY id
        """
      Then query result ordered
        | id | value |
        | 1  | v0    |
        | 2  | v1    |

      When query template
        """
        SELECT * FROM delta.`{{ location.string }}` VERSION AS OF 1
        """
      Then query result ordered
        | id | value |
        | 1  | v0    |

      When query template
        """
        SELECT * FROM delta.`{{ location.string }}` TIMESTAMP AS OF (SELECT current_timestamp())
        """
      Then query result ordered
        | id | value |
        | 3  | v2    |

      When query
        """
        SELECT * FROM delta_sql_time_travel_test TIMESTAMP AS OF id
        """
      Then query error Invalid time travel spec

      When query
        """
        SELECT * FROM delta_sql_time_travel_test TIMESTAMP AS OF rand()
        """
      Then query error Invalid time travel spec

  Rule: Delta time travel honors in-commit timestamps

    Background:
      Given variable location for temporary directory delta_sql_time_travel_ict
      Given variable delta_log for delta log of location
      Given final statement
        """
        DROP TABLE IF EXISTS delta_sql_time_travel_ict_test
        """
      Given statement template
        """
        CREATE TABLE delta_sql_time_travel_ict_test
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES (
          'delta.enableInCommitTimestamps' = 'true'
        )
        AS SELECT 1 AS id, 'v0' AS value
        """
      Given statement
        """
        INSERT INTO delta_sql_time_travel_ict_test VALUES (2, 'v1')
        """
      Given delta log commit and checksum timestamps for versions 0, 1 in delta_log are 100, 200 milliseconds since epoch
      Given delta log JSON file timestamps for versions 0, 1 in delta_log are 86400, 1 seconds since epoch

    Scenario: SQL timestamp time travel uses in-commit timestamps instead of JSON mtimes
      When query
        """
        SELECT * FROM delta_sql_time_travel_ict_test
        TIMESTAMP AS OF '1970-01-01T00:00:00.150Z'
        ORDER BY id
        """
      Then query result ordered
        | id | value |
        | 1  | v0    |

  Rule: SQL time travel on catalog Delta tables returns exact historical snapshot schemas after schema DDL

    Scenario: VERSION AS OF and TIMESTAMP AS OF return historical schemas across ADD, RENAME, ALTER TYPE, and DROP COLUMN
      Given variable location for temporary directory delta_time_travel_schema_ddl
      Given variable delta_log for delta log of location
      Given final statement
        """
        DROP TABLE IF EXISTS delta_time_travel_schema_ddl
        """
      Given statement template
        """
        CREATE TABLE delta_time_travel_schema_ddl (
          id INT,
          old_name STRING,
          drop_col INT
        )
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES (
          'delta.columnMapping.mode' = 'name',
          'delta.enableTypeWidening' = 'true'
        )
        """
      Given statement
        """
        INSERT INTO delta_time_travel_schema_ddl VALUES (1, 'alpha', 100)
        """
      Given statement
        """
        ALTER TABLE delta_time_travel_schema_ddl ADD COLUMN added_col STRING
        """
      Given statement
        """
        ALTER TABLE delta_time_travel_schema_ddl RENAME COLUMN old_name TO new_name
        """
      Given statement
        """
        ALTER TABLE delta_time_travel_schema_ddl ALTER COLUMN id TYPE BIGINT
        """
      Given statement
        """
        ALTER TABLE delta_time_travel_schema_ddl DROP COLUMN drop_col
        """
      Given statement
        """
        INSERT INTO delta_time_travel_schema_ddl VALUES (3000000000, 'beta', 'extra')
        """
      Given delta log JSON file timestamps for versions 0, 1, 2, 3, 4, 5, 6 in delta_log are 1700000000, 1700000010, 1700000020, 1700000030, 1700000040, 1700000050, 1700000060 seconds since epoch
      When query
        """
        SELECT * FROM delta_time_travel_schema_ddl VERSION AS OF 1
        """
      Then query column types
        | column   | type   |
        | id       | int    |
        | old_name | string |
        | drop_col | int    |
      Then query result ordered
        | id | old_name | drop_col |
        | 1  | alpha    | 100      |
      When query
        """
        SELECT * FROM delta_time_travel_schema_ddl TIMESTAMP AS OF TIMESTAMP '2023-11-14 22:13:35'
        """
      Then query column types
        | column   | type   |
        | id       | int    |
        | old_name | string |
        | drop_col | int    |
      Then query result ordered
        | id | old_name | drop_col |
        | 1  | alpha    | 100      |
      When query
        """
        SELECT * FROM delta_time_travel_schema_ddl ORDER BY id
        """
      Then query column types
        | column    | type   |
        | id        | bigint |
        | new_name  | string |
        | added_col | string |
      Then query result ordered
        | id         | new_name | added_col |
        | 1          | alpha    | NULL      |
        | 3000000000 | beta     | extra     |
