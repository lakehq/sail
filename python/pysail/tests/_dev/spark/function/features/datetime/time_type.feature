# SPDX-License-Identifier: Apache-2.0

Feature: TIME data type support

  Rule: TIME literal syntax

    Scenario Outline: Literal: <case>
      When query
        """
        SELECT TIME <lit> AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                            | lit               | result          |
        | basic time literal              | '10:30:45'        | 10:30:45        |
        | time with microseconds          | '14:25:36.123456' | 14:25:36.123456 |
        | midnight                        | '00:00:00'        | 00:00:00        |
        | one microsecond before midnight | '23:59:59.999999' | 23:59:59.999999 |

  Rule: TIME in table operations

    Scenario: select from table with TIME column
      When query
        """
        SELECT * FROM VALUES
          (TIME '09:00:00'),
          (TIME '12:30:00'),
          (TIME '18:45:00')
        AS t(time_col)
        ORDER BY time_col
        """
      Then query result ordered
        | time_col |
        | 09:00:00 |
        | 12:30:00 |
        | 18:45:00 |

    Scenario: filter by TIME value
      When query
        """
        SELECT time_col FROM VALUES
          (TIME '08:00:00'),
          (TIME '12:00:00'),
          (TIME '16:00:00')
        AS t(time_col)
        WHERE time_col > TIME '10:00:00'
        ORDER BY time_col
        """
      Then query result ordered
        | time_col |
        | 12:00:00 |
        | 16:00:00 |

  Rule: NULL handling

    Scenario: TIME column with NULLs
      When query
        """
        SELECT time_col FROM VALUES
          (TIME '10:00:00'),
          (NULL),
          (TIME '14:00:00')
        AS t(time_col)
        WHERE time_col IS NOT NULL
        ORDER BY time_col
        """
      Then query result ordered
        | time_col |
        | 10:00:00 |
        | 14:00:00 |

  Rule: Precision levels

    Scenario Outline: Precision: <case>
      When query
        """
        SELECT TIME <lit> AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                  | lit               | result          |
        | second precision      | '12:34:56'        | 12:34:56        |
        | millisecond precision | '12:34:56.123'    | 12:34:56.123    |
        | microsecond precision | '12:34:56.123456' | 12:34:56.123456 |

    @spark-4.1
    Scenario: TIME literal precisions 7 to 9 and >9 rejection
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          typeof(TIME '12:34:56') AS t_def,
          typeof(TIME '12:34:56.12') AS t_sub6,
          typeof(TIME '12:34:56.1234567') AS t7,
          typeof(TIME '12:34:56.12345678') AS t8,
          typeof(TIME '12:34:56.123456789') AS t9
        """
      Then query result
        | t_def   | t_sub6  | t7      | t8      | t9      |
        | time(6) | time(6) | time(7) | time(8) | time(9) |
      Then query schema
        """
        root
         |-- t_def: string (nullable = false)
         |-- t_sub6: string (nullable = false)
         |-- t7: string (nullable = false)
         |-- t8: string (nullable = false)
         |-- t9: string (nullable = false)
        """

    @spark-4.1
    Scenario: TIME literal with more than 9 fractional digits is rejected
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT TIME '12:34:56.1234567890'
        """
      Then query error INVALID_TIME_LITERAL_PRECISION

  Rule: TIME(0..9) DDL and WITHOUT TIME ZONE grammar

    @spark-4.1
    Scenario: CREATE TABLE supports TIME(0..9) and WITHOUT TIME ZONE
      Given config spark.sql.timeType.enabled = true
      Given final statement
        """
        DROP TABLE IF EXISTS time_all_precisions
        """
      Given statement
        """
        CREATE TABLE time_all_precisions (
          t_def TIME,
          t_ntz TIME WITHOUT TIME ZONE,
          t0 TIME(0),
          t1 TIME(1) WITHOUT TIME ZONE,
          t2 TIME(2),
          t3 TIME(3),
          t4 TIME(4),
          t5 TIME(5) WITHOUT TIME ZONE,
          t6 TIME(6) WITHOUT TIME ZONE,
          t7 TIME(7),
          t8 TIME(8) WITHOUT TIME ZONE,
          t9 TIME(9) WITHOUT TIME ZONE
        ) USING parquet
        """
      When query
        """
        SELECT * FROM time_all_precisions
        """
      Then query schema
        """
        root
         |-- t_def: time(6) (nullable = true)
         |-- t_ntz: time(6) (nullable = true)
         |-- t0: time(0) (nullable = true)
         |-- t1: time(1) (nullable = true)
         |-- t2: time(2) (nullable = true)
         |-- t3: time(3) (nullable = true)
         |-- t4: time(4) (nullable = true)
         |-- t5: time(5) (nullable = true)
         |-- t6: time(6) (nullable = true)
         |-- t7: time(7) (nullable = true)
         |-- t8: time(8) (nullable = true)
         |-- t9: time(9) (nullable = true)
        """
      When query
        """
        DESCRIBE TABLE time_all_precisions
        """
      Then query result
        | col_name | data_type | comment |
        | t_def    | time(6)   | NULL    |
        | t_ntz    | time(6)   | NULL    |
        | t0       | time(0)   | NULL    |
        | t1       | time(1)   | NULL    |
        | t2       | time(2)   | NULL    |
        | t3       | time(3)   | NULL    |
        | t4       | time(4)   | NULL    |
        | t5       | time(5)   | NULL    |
        | t6       | time(6)   | NULL    |
        | t7       | time(7)   | NULL    |
        | t8       | time(8)   | NULL    |
        | t9       | time(9)   | NULL    |

    @spark-4.1
    Scenario Outline: Invalid TIME DDL type <bad_type> is rejected
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT CAST(NULL AS <bad_type>)
        """
      Then query error <err>

      Examples:
        | bad_type            | err                        |
        | TIME(10)            | UNSUPPORTED_TIME_PRECISION |
        | TIME WITH TIME ZONE | (?i)(parse\|syntax\|WITH)  |

    @spark-4.1
    Scenario: CAST(NULL AS TIME(p)) preserves precision in typeof and schema
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          typeof(CAST(NULL AS TIME(0))) AS t0,
          typeof(CAST(NULL AS TIME(2) WITHOUT TIME ZONE)) AS t2,
          typeof(CAST(NULL AS TIME(6))) AS t6,
          typeof(CAST(NULL AS TIME(7))) AS t7,
          typeof(CAST(NULL AS TIME(8) WITHOUT TIME ZONE)) AS t8,
          typeof(CAST(NULL AS TIME(9))) AS t9
        """
      Then query result
        | t0      | t2      | t6      | t7      | t8      | t9      |
        | time(0) | time(2) | time(6) | time(7) | time(8) | time(9) |
      When query
        """
        SELECT CAST(NULL AS TIME(0)), CAST(NULL AS TIME(8))
        """
      Then query schema
        """
        root
         |-- CAST(NULL AS TIME(0)): time(0) (nullable = true)
         |-- CAST(NULL AS TIME(8)): time(8) (nullable = true)
        """

    @spark-4.1
    Scenario: Multi-row VALUES and UNION ALL widen TIME(p) precision cleanly
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT typeof(c) AS t FROM VALUES (CAST(TIME '01:02:03' AS TIME(3))), (NULL) AS v(c)
        """
      Then query result
        | t       |
        | time(3) |
        | time(3) |
      When query
        """
        SELECT typeof(c) AS t FROM VALUES (CAST(TIME '01:02:03' AS TIME(3))), (TIME '01:02:03.123456') AS v(c)
        """
      Then query result
        | t       |
        | time(6) |
        | time(6) |
      When query
        """
        SELECT typeof(c) AS t FROM VALUES (CAST(TIME '01:02:03' AS TIME(3))), (TIME '01:02:03.1234567') AS v(c)
        """
      Then query result
        | t       |
        | time(7) |
        | time(7) |
      When query
        """
        SELECT typeof(c) AS t FROM (
          SELECT CAST(TIME '01:02:03' AS TIME(3)) AS c
          UNION ALL
          SELECT TIME '01:02:03.123456' AS c
        )
        """
      Then query result
        | t       |
        | time(6) |
        | time(6) |

  Rule: CAST and TRY_CAST to TIME(0..9) truncation and relational semantics

    @spark-4.1
    Scenario Outline: CAST and TRY_CAST truncate fractional seconds toward zero at precision <p>
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          typeof(CAST(TIME '12:34:56.987654321' AS TIME(<p>))) AS cast_type,
          CAST(CAST(TIME '12:34:56.987654321' AS TIME(<p>)) AS STRING) AS from_time,
          CAST(CAST('12:34:56.987654321' AS TIME(<p>)) AS STRING) AS from_str,
          CAST(TRY_CAST(TIME '12:34:56.987654321' AS TIME(<p>)) AS STRING) AS try_from_time,
          CAST(TRY_CAST('12:34:56.987654321' AS TIME(<p>)) AS STRING) AS try_from_str,
          CAST(CAST(TIMESTAMP_NTZ '2024-06-15 12:34:56.987654' AS TIME(<p>)) AS STRING) AS from_ntz
        """
      Then query result
        | cast_type | from_time  | from_str   | try_from_time | try_from_str | from_ntz      |
        | time(<p>) | <expected> | <expected> | <expected>    | <expected>   | <expected_us> |

      Examples:
        | p | expected           | expected_us     |
        | 0 | 12:34:56           | 12:34:56        |
        | 1 | 12:34:56.9         | 12:34:56.9      |
        | 2 | 12:34:56.98        | 12:34:56.98     |
        | 3 | 12:34:56.987       | 12:34:56.987    |
        | 4 | 12:34:56.9876      | 12:34:56.9876   |
        | 5 | 12:34:56.98765     | 12:34:56.98765  |
        | 6 | 12:34:56.987654    | 12:34:56.987654 |
        | 7 | 12:34:56.9876543   | 12:34:56.987654 |
        | 8 | 12:34:56.98765432  | 12:34:56.987654 |
        | 9 | 12:34:56.987654321 | 12:34:56.987654 |

    @spark-4.1
    Scenario: CAST TIMESTAMP to TIME(p) extracts wall-clock time in session timezone and truncates
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.session.timeZone = Asia/Tokyo
      When query
        """
        SELECT
          typeof(CAST(TIMESTAMP '2024-06-15 03:34:56.987654Z' AS TIME(2))) AS t2_type,
          CAST(CAST(TIMESTAMP '2024-06-15 03:34:56.987654Z' AS TIME(2)) AS STRING) AS t2_val,
          CAST(TRY_CAST(TIMESTAMP '2024-06-15 03:34:56.987654Z' AS TIME(0)) AS STRING) AS t0_val
        """
      Then query result
        | t2_type | t2_val      | t0_val   |
        | time(2) | 12:34:56.98 | 12:34:56 |

    @spark-4.1
    Scenario: TRY_CAST and non-ANSI CAST from invalid string to TIME(p) return typed NULL
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT
          typeof(TRY_CAST('not-a-time' AS TIME(3))) AS try_t3_type,
          TRY_CAST('not-a-time' AS TIME(3)) IS NULL AS try_t3_null,
          typeof(CAST('not-a-time' AS TIME(8))) AS non_ansi_t8_type,
          CAST('not-a-time' AS TIME(8)) IS NULL AS non_ansi_t8_null
        """
      Then query result
        | try_t3_type | try_t3_null | non_ansi_t8_type | non_ansi_t8_null |
        | time(3)     | true        | time(8)          | true             |

    @spark-4.1
    Scenario: Equality, GROUP BY, and JOIN on truncated TIME(p) values
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          CAST(TIME '12:34:56.199999' AS TIME(1)) = TIME '12:34:56.1' AS eq_us,
          CAST(TIME '12:34:56.123456799' AS TIME(7)) = TIME '12:34:56.1234567' AS eq_ns,
          CAST(TIME '12:34:56.199999' AS TIME(1)) = TIME '12:34:56.199999' AS neq_untruncated
        """
      Then query result
        | eq_us | eq_ns | neq_untruncated |
        | true  | true  | false           |
      When query
        """
        SELECT CAST(k AS STRING) AS bucket, COUNT(*) AS cnt
        FROM (
          SELECT CAST(t AS TIME(1)) AS k
          FROM VALUES
            (TIME '12:34:56.111111'),
            (TIME '12:34:56.199999'),
            (TIME '12:34:56.250001')
          AS v(t)
        )
        GROUP BY k
        ORDER BY k
        """
      Then query result ordered
        | bucket     | cnt |
        | 12:34:56.1 | 2   |
        | 12:34:56.2 | 1   |
      When query
        """
        SELECT l.id, r.tag
        FROM (
          SELECT 1 AS id, CAST(TIME '09:15:30.987654321' AS TIME(2)) AS k
          UNION ALL
          SELECT 2 AS id, CAST(TIME '09:15:30.999999999' AS TIME(2)) AS k
        ) l
        JOIN (
          SELECT 'hit-98' AS tag, TIME '09:15:30.98' AS k
        ) r
        ON l.k = r.k
        """
      Then query result
        | id | tag    |
        | 1  | hit-98 |

    @spark-4.1
    Scenario: CAST and TRY_CAST truncate TIME(p) inside nested STRUCT, ARRAY, and MAP
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          typeof(s) AS s_type,
          CAST(s.t2 AS STRING) AS s_t2,
          CAST(s.t8 AS STRING) AS s_t8,
          typeof(a) AS a_type,
          CAST(a[0] AS STRING) AS a0,
          typeof(m) AS m_type,
          CAST(m['k'] AS STRING) AS mk
        FROM (
          SELECT
            CAST(named_struct('t2', TIME '12:34:56.987654', 't8', TIME '12:34:56.987654321') AS STRUCT<t2: TIME(2), t8: TIME(8)>) AS s,
            TRY_CAST(array(TIME '12:34:56.987654') AS ARRAY<TIME(1)>) AS a,
            CAST(map('k', TIME '12:34:56.987654321') AS MAP<STRING, TIME(7)>) AS m
        )
        """
      Then query result
        | s_type                       | s_t2        | s_t8              | a_type         | a0         | m_type              | mk               |
        | struct<t2:time(2),t8:time(8)> | 12:34:56.98 | 12:34:56.98765432 | array<time(1)> | 12:34:56.9 | map<string,time(7)> | 12:34:56.9876543 |

    @spark-4.1
    Scenario: Widening CAST and TRY_CAST to TIME(6), TIME(9), and non-TIME types clears stale precision metadata
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          typeof(CAST(TIME '12:34:56.12345678' AS TIME)) AS t8_to_def,
          CAST(CAST(TIME '12:34:56.12345678' AS TIME) AS STRING) AS t8_to_def_val,
          typeof(TRY_CAST(TIME '12:34:56.12345678' AS TIME)) AS try_t8_to_def,
          typeof(CAST(CAST(TIME '12:34:56' AS TIME(0)) AS TIME(6))) AS t0_to_t6,
          typeof(CAST(CAST(TIME '12:34:56' AS TIME(0)) AS TIME(9))) AS t0_to_t9,
          typeof(TRY_CAST(CAST(TIME '12:34:56' AS TIME(0)) AS TIME(6))) AS try_t0_to_t6,
          typeof(TRY_CAST(CAST(TIME '12:34:56' AS TIME(0)) AS TIME(9))) AS try_t0_to_t9,
          typeof(CAST(CAST(TIME '12:34:56' AS TIME(0)) AS STRING)) AS t0_to_str,
          typeof(CAST(named_struct('t', CAST(TIME '12:34:56' AS TIME(0))) AS STRUCT<t: TIME(6)>)) AS st_t6,
          typeof(CAST(named_struct('t', CAST(TIME '12:34:56.12345678' AS TIME(8))) AS STRUCT<t: TIME>)) AS st_t8_to_def,
          typeof(CAST(named_struct('a', CAST(TIME '12:34:56' AS TIME(0))) AS STRUCT<b: TIME(9)>)) AS st_rename_t9,
          typeof(CAST(array(CAST(TIME '12:34:56' AS TIME(0))) AS ARRAY<TIME(6)>)) AS arr_t6,
          typeof(TRY_CAST(map('k', CAST(TIME '12:34:56' AS TIME(0))) AS MAP<STRING, TIME(9)>)) AS map_t9
        """
      Then query result
        | t8_to_def | t8_to_def_val   | try_t8_to_def | t0_to_t6 | t0_to_t9 | try_t0_to_t6 | try_t0_to_t9 | t0_to_str | st_t6             | st_t8_to_def      | st_rename_t9      | arr_t6         | map_t9              |
        | time(6)   | 12:34:56.123456 | time(6)       | time(6)  | time(9)  | time(6)      | time(9)      | string    | struct<t:time(6)> | struct<t:time(6)> | struct<b:time(9)> | array<time(6)> | map<string,time(9)> |

    @spark-4.1
    Scenario: Cross-unit TIME(0..6) vs TIME(7..9) comparisons and ANSI string promotion truncation
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          CAST('12:34:56.98' AS TIME(2)) = CAST('12:34:56.98000000' AS TIME(8)) AS eq_cross,
          CAST('12:34:56.98' AS TIME(2)) != CAST('12:34:56.98000001' AS TIME(8)) AS neq_cross,
          CAST('12:34:56.98' AS TIME(2)) < CAST('12:34:56.98000001' AS TIME(8)) AS lt_cross,
          CAST('12:34:56.98' AS TIME(2)) <= CAST('12:34:56.98000000' AS TIME(8)) AS lte_cross,
          CAST('12:34:56.98000001' AS TIME(8)) > CAST('12:34:56.98' AS TIME(2)) AS gt_cross,
          CAST('12:34:56.98000000' AS TIME(8)) >= CAST('12:34:56.98' AS TIME(2)) AS gte_cross,
          CAST('12:34:56.98' AS TIME(2)) <=> CAST('12:34:56.98000000' AS TIME(8)) AS ns_eq_cross,
          CAST(NULL AS TIME(2)) <=> CAST(NULL AS TIME(8)) AS ns_null_cross,
          CAST('12:34:56.98000001' AS TIME(8)) BETWEEN CAST('12:34:56.98' AS TIME(2)) AND CAST('12:34:56.99' AS TIME(2)) AS btw_cross,
          named_struct('t', CAST('12:34:56.98' AS TIME(2))) = named_struct('t', CAST('12:34:56.98000000' AS TIME(8))) AS struct_eq_cross
        """
      Then query result
        | eq_cross | neq_cross | lt_cross | lte_cross | gt_cross | gte_cross | ns_eq_cross | ns_null_cross | btw_cross | struct_eq_cross |
        | true     | true      | true     | true      | true     | true      | true        | true          | true      | true            |
      When query
        """
        SELECT
          CAST(TIME '12:34:56.987654' AS TIME(2)) = '12:34:56.987654' AS eq_str_r,
          '12:34:56.987654' = CAST(TIME '12:34:56.987654' AS TIME(2)) AS eq_str_l,
          CAST(TIME '12:34:56.987654' AS TIME(2)) <=> '12:34:56.987654' AS ns_eq_str,
          CAST(TIME '12:34:56.987654' AS TIME(2)) BETWEEN '12:34:56.980001' AND '12:34:56.989999' AS btw_str,
          CAST(TIME '12:34:56.987654' AS TIME(2)) IN ('12:34:56.987654') AS in_str
        """
      Then query result
        | eq_str_r | eq_str_l | ns_eq_str | btw_str | in_str |
        | true     | true     | true      | true    | true   |

  Rule: INSERT INTO TIME(0..9) Parquet tables truncates values and preserves precision

    @spark-4.1
    Scenario: INSERT INTO Parquet table with TIME(0..9) and nested containers preserves types and truncated values
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.storeAssignmentPolicy = LEGACY
      Given final statement
        """
        DROP TABLE IF EXISTS time_parquet_roundtrip
        """
      Given statement
        """
        CREATE TABLE time_parquet_roundtrip (
          id INT,
          t0 TIME(0),
          t2 TIME(2),
          t5 TIME(5),
          t6 TIME(6),
          t7 TIME(7),
          t9 TIME(9),
          nested STRUCT<t1: TIME(1), arr: ARRAY<TIME(3)>>
        ) USING parquet
        """
      Given statement
        """
        INSERT INTO time_parquet_roundtrip VALUES
          (
            1,
            TIME '12:34:56.987654321',
            TIME '12:34:56.987654321',
            TIME '12:34:56.987654321',
            TIME '12:34:56.987654321',
            TIME '12:34:56.987654321',
            TIME '12:34:56.987654321',
            named_struct('t1', TIME '12:34:56.987654', 'arr', array(TIME '12:34:56.987654'))
          ),
          (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
        """
      When query
        """
        SELECT * FROM time_parquet_roundtrip ORDER BY id
        """
      Then query schema
        """
        root
         |-- id: integer (nullable = true)
         |-- t0: time(0) (nullable = true)
         |-- t2: time(2) (nullable = true)
         |-- t5: time(5) (nullable = true)
         |-- t6: time(6) (nullable = true)
         |-- t7: time(7) (nullable = true)
         |-- t9: time(9) (nullable = true)
         |-- nested: struct (nullable = true)
         |    |-- t1: time(1) (nullable = true)
         |    |-- arr: array (nullable = true)
         |    |    |-- element: time(3) (containsNull = true)
        """
      When query
        """
        SELECT
          id,
          typeof(t0) AS ty0,
          typeof(t7) AS ty7,
          CAST(t0 AS STRING) AS s0,
          CAST(t2 AS STRING) AS s2,
          CAST(t5 AS STRING) AS s5,
          CAST(t6 AS STRING) AS s6,
          CAST(t7 AS STRING) AS s7,
          CAST(t9 AS STRING) AS s9,
          CAST(nested.t1 AS STRING) AS sn1,
          CAST(nested.arr[0] AS STRING) AS sna0
        FROM time_parquet_roundtrip
        ORDER BY id
        """
      Then query result ordered
        | id | ty0     | ty7     | s0       | s2          | s5             | s6              | s7               | s9                 | sn1        | sna0         |
        | 1  | time(0) | time(7) | 12:34:56 | 12:34:56.98 | 12:34:56.98765 | 12:34:56.987654 | 12:34:56.9876543 | 12:34:56.987654321 | 12:34:56.9 | 12:34:56.987 |
        | 2  | time(0) | time(7) | NULL     | NULL        | NULL           | NULL            | NULL             | NULL               | NULL       | NULL         |

  Rule: Set operations and conditional expressions widen TIME(0..9) precision metadata

    @spark-4.1
    Scenario: INTERSECT and EXCEPT widen TIME(p) precision across same-unit, cross-unit, and nested fields
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT c FROM (
          SELECT CAST(TIME '01:02:03.12' AS TIME(2)) AS c
          INTERSECT
          SELECT CAST(TIME '01:02:03.12000' AS TIME(5)) AS c
        )
        """
      Then query schema
        """
        root
         |-- c: time(5) (nullable = false)
        """
      When query
        """
        SELECT typeof(c) AS ty, CAST(c AS STRING) AS val FROM (
          SELECT CAST(TIME '01:02:03.12' AS TIME(2)) AS c
          INTERSECT
          SELECT CAST(TIME '01:02:03.12000000' AS TIME(8)) AS c
        )
        """
      Then query result
        | ty      | val         |
        | time(8) | 01:02:03.12 |
      When query
        """
        SELECT typeof(c) AS ty, CAST(c AS STRING) AS val FROM (
          SELECT CAST(TIME '01:02:03.1234567' AS TIME(7)) AS c
          UNION ALL
          SELECT CAST(TIME '04:05:06.1234567' AS TIME(7)) AS c
          EXCEPT
          SELECT CAST(TIME '01:02:03.123456700' AS TIME(9)) AS c
        )
        """
      Then query result
        | ty      | val              |
        | time(9) | 04:05:06.1234567 |
      When query
        """
        SELECT typeof(s) AS ty, CAST(s.t AS STRING) AS val FROM (
          SELECT named_struct('t', CAST(TIME '01:02:03.4' AS TIME(1))) AS s
          INTERSECT
          SELECT named_struct('t', CAST(TIME '01:02:03.4000' AS TIME(4))) AS s
        )
        """
      Then query result
        | ty                | val        |
        | struct<t:time(4)> | 01:02:03.4 |

    @spark-4.1
    Scenario: CASE WHEN, IF, and COALESCE widen TIME(0..9) precision metadata cleanly
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          CASE WHEN id = 1 THEN CAST(TIME '01:02:03.12' AS TIME(2)) ELSE CAST(TIME '01:02:03.12345' AS TIME(5)) END AS case_2_5,
          CASE WHEN id = 1 THEN CAST(TIME '01:02:03.1234567' AS TIME(7)) ELSE CAST(TIME '01:02:03.12345678' AS TIME(8)) END AS case_7_8,
          IF(id = 1, CAST(TIME '01:02:03.1' AS TIME(1)), CAST(TIME '01:02:03.12345678' AS TIME(8))) AS if_1_8,
          IF(id = 1, NULL, CAST(TIME '01:02:03.12' AS TIME(2))) AS if_null_2,
          COALESCE(CAST(NULL AS TIME(2)), CAST(TIME '01:02:03.1234' AS TIME(4))) AS coal_2_4,
          COALESCE(CAST(NULL AS TIME(7)), CAST(TIME '01:02:03.12345678' AS TIME(8))) AS coal_7_8,
          COALESCE(CAST(NULL AS TIME(3)), CAST(TIME '01:02:03.12345678' AS TIME(8))) AS coal_3_8
        FROM VALUES (1), (2) AS v(id)
        ORDER BY id
        """
      Then query schema
        """
        root
         |-- case_2_5: time(5) (nullable = false)
         |-- case_7_8: time(8) (nullable = false)
         |-- if_1_8: time(8) (nullable = false)
         |-- if_null_2: time(2) (nullable = true)
         |-- coal_2_4: time(4) (nullable = false)
         |-- coal_7_8: time(8) (nullable = false)
         |-- coal_3_8: time(8) (nullable = false)
        """
      When query
        """
        SELECT
          typeof(CASE WHEN true THEN CAST(TIME '01:02:03.12' AS TIME(2)) ELSE CAST(TIME '01:02:03.12345' AS TIME(5)) END) AS ty_case_2_5,
          typeof(CASE WHEN true THEN CAST(TIME '01:02:03.1234567' AS TIME(7)) ELSE CAST(TIME '01:02:03.12345678' AS TIME(8)) END) AS ty_case_7_8,
          typeof(IF(true, CAST(TIME '01:02:03.1' AS TIME(1)), CAST(TIME '01:02:03.12345678' AS TIME(8)))) AS ty_if_1_8,
          typeof(COALESCE(CAST(NULL AS TIME(2)), CAST(TIME '01:02:03.1234' AS TIME(4)))) AS ty_coal_2_4,
          typeof(COALESCE(CAST(NULL AS TIME(3)), CAST(TIME '01:02:03.12345678' AS TIME(8)))) AS ty_coal_3_8,
          typeof(CASE WHEN true THEN named_struct('t', CAST(TIME '01:02:03.1' AS TIME(1))) ELSE named_struct('t', CAST(TIME '01:02:03.1234' AS TIME(4))) END) AS ty_nested,
          typeof(COALESCE(CAST(NULL AS STRUCT<t: TIME(2)>), named_struct('t', CAST(TIME '01:02:03.1234567' AS TIME(7))))) AS ty_coal_nested,
          CAST(COALESCE(CAST(NULL AS STRUCT<t: TIME(2)>), named_struct('t', CAST(TIME '01:02:03.1234567' AS TIME(7)))).t AS STRING) AS val_coal_nested
        """
      Then query result
        | ty_case_2_5 | ty_case_7_8 | ty_if_1_8 | ty_coal_2_4 | ty_coal_3_8 | ty_nested         | ty_coal_nested    | val_coal_nested  |
        | time(5)     | time(8)     | time(8)   | time(4)     | time(8)     | struct<t:time(4)> | struct<t:time(7)> | 01:02:03.1234567 |

    @spark-4.1
    Scenario: ANSI string promotion to TIME(p) across UNION, INTERSECT, CASE, IF, and COALESCE truncates sub-precision digits
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT typeof(c) AS ty, CAST(c AS STRING) AS val FROM (
          SELECT CAST(TIME '12:34:56.987654' AS TIME(2)) AS c
          UNION
          SELECT '12:34:56.987654' AS c
        )
        """
      Then query result
        | ty      | val         |
        | time(2) | 12:34:56.98 |
      When query
        """
        SELECT typeof(s) AS ty, CAST(s.t AS STRING) AS val FROM (
          SELECT named_struct('t', CAST(TIME '12:34:56.987654' AS TIME(2))) AS s
          INTERSECT
          SELECT named_struct('t', '12:34:56.987654') AS s
        )
        """
      Then query result
        | ty                | val         |
        | struct<t:time(2)> | 12:34:56.98 |
      When query
        """
        SELECT
          typeof(CASE WHEN false THEN CAST(TIME '01:02:03.12' AS TIME(2)) ELSE '12:34:56.987654' END) AS case_ty,
          CAST(CASE WHEN false THEN CAST(TIME '01:02:03.12' AS TIME(2)) ELSE '12:34:56.987654' END AS STRING) AS case_val,
          typeof(IF(false, CAST(TIME '01:02:03.12' AS TIME(2)), '12:34:56.987654')) AS if_ty,
          CAST(IF(false, CAST(TIME '01:02:03.12' AS TIME(2)), '12:34:56.987654') AS STRING) AS if_val,
          typeof(COALESCE(CAST(NULL AS TIME(2)), '12:34:56.987654')) AS coal_ty,
          CAST(COALESCE(CAST(NULL AS TIME(2)), '12:34:56.987654') AS STRING) AS coal_val
        """
      Then query result
        | case_ty | case_val    | if_ty   | if_val      | coal_ty | coal_val    |
        | time(2) | 12:34:56.98 | time(2) | 12:34:56.98 | time(2) | 12:34:56.98 |

    @spark-4.1
    Scenario: ARRAY, MAP, NULLIF, GREATEST, and LEAST preserve TIME(p) precision with NULL and cross-unit operands
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          typeof(ARRAY(NULL, CAST('12:34:56.98' AS TIME(2)))) AS arr_ty,
          typeof(MAP('k1', NULL, 'k2', CAST('12:34:56.98' AS TIME(2)))) AS map_ty,
          typeof(NULLIF(CAST(TIME '01:02:03.12' AS TIME(2)), CAST(TIME '04:05:06.12345' AS TIME(5)))) AS nullif_same_ty,
          CAST(NULLIF(CAST(TIME '01:02:03.12' AS TIME(2)), CAST(TIME '04:05:06.12345' AS TIME(5))) AS STRING) AS nullif_same_val,
          typeof(NULLIF(CAST(TIME '01:02:03.12' AS TIME(2)), CAST(TIME '01:02:03.12000000' AS TIME(8)))) AS nullif_cross_ty,
          NULLIF(CAST(TIME '01:02:03.12' AS TIME(2)), CAST(TIME '01:02:03.12000000' AS TIME(8))) IS NULL AS nullif_cross_null,
          typeof(GREATEST(CAST(TIME '01:02:03' AS TIME(0)), NULL)) AS gr_null_ty,
          typeof(GREATEST(CAST(TIME '01:02:03.12' AS TIME(2)), CAST(TIME '01:02:04.12345678' AS TIME(8)))) AS gr_cross_ty,
          CAST(GREATEST(CAST(TIME '01:02:03.12' AS TIME(2)), CAST(TIME '01:02:04.12345678' AS TIME(8))) AS STRING) AS gr_cross_val,
          typeof(LEAST(CAST(TIME '01:02:03.12' AS TIME(2)), CAST(TIME '01:02:04.12345678' AS TIME(8)))) AS ls_cross_ty,
          CAST(LEAST(CAST(TIME '01:02:03.12' AS TIME(2)), CAST(TIME '01:02:04.12345678' AS TIME(8))) AS STRING) AS ls_cross_val
        """
      Then query result
        | arr_ty         | map_ty              | nullif_same_ty | nullif_same_val | nullif_cross_ty | nullif_cross_null | gr_null_ty | gr_cross_ty | gr_cross_val      | ls_cross_ty | ls_cross_val |
        | array<time(2)> | map<string,time(2)> | time(2)        | 01:02:03.12     | time(2)         | true              | time(0)    | time(8)     | 01:02:04.12345678 | time(8)     | 01:02:03.12  |

  Rule: ALTER TABLE ALTER COLUMN TYPE updates and clears TIME(p) metadata

    @sail-only
    @spark-4.1
    Scenario: ALTER TABLE ALTER COLUMN TYPE updates TIME(p) precision and clears stale metadata
      Given config spark.sql.timeType.enabled = true
      Given final statement
        """
        DROP TABLE IF EXISTS time_alter_col_test
        """
      Given statement
        """
        CREATE TABLE time_alter_col_test (
          id INT,
          c TIME(0) COMMENT 'event time'
        ) USING parquet
        """
      Given statement
        """
        ALTER TABLE time_alter_col_test ALTER COLUMN c TYPE TIME(6)
        """
      When query
        """
        SELECT c FROM time_alter_col_test
        """
      Then query schema
        """
        root
         |-- c: time(6) (nullable = true)
        """
      Given statement
        """
        ALTER TABLE time_alter_col_test ALTER COLUMN c TYPE TIME(9)
        """
      When query
        """
        SELECT c FROM time_alter_col_test
        """
      Then query schema
        """
        root
         |-- c: time(9) (nullable = true)
        """
      Given statement
        """
        ALTER TABLE time_alter_col_test ALTER COLUMN c TYPE TIME(3)
        """
      When query
        """
        DESCRIBE TABLE time_alter_col_test
        """
      Then query result
        | col_name | data_type | comment    |
        | id       | int       | NULL       |
        | c        | time(3)   | event time |
      Given statement
        """
        ALTER TABLE time_alter_col_test ALTER COLUMN c TYPE STRING
        """
      When query
        """
        SELECT c FROM time_alter_col_test
        """
      Then query schema
        """
        root
         |-- c: string (nullable = true)
        """
      When query
        """
        DESCRIBE TABLE time_alter_col_test
        """
      Then query result
        | col_name | data_type | comment    |
        | id       | int       | NULL       |
        | c        | string    | event time |

    @spark-4.1
    Scenario: COALESCE, NVL, and IFNULL preserve TIME(0..9) precision with non-literal NULL columns and cross-unit operands
      Given config spark.sql.timeType.enabled = true
      When query
        """
        WITH cte AS (
          SELECT
            1 AS id,
            NULL AS n,
            '12:34:56.987654' AS s,
            CAST(TIME '12:34:56' AS TIME(0)) AS t0,
            CAST(TIME '12:34:56.12' AS TIME(2)) AS t2,
            TIME '12:34:56.123456' AS t6,
            CAST(TIME '12:34:56.1234567' AS TIME(7)) AS t7,
            TIME '12:34:56.123456789' AS t9
        )
        SELECT
          COALESCE(n, t0) AS c_n_t0,
          COALESCE(t0, n) AS c_t0_n,
          NVL(n, t0) AS nvl_n_t0,
          IFNULL(n, t2) AS ifnull_n_t2,
          COALESCE(n, CASE WHEN id > 0 THEN t2 ELSE t2 END) AS c_n_expr_t2,
          COALESCE(n, TRY_CAST(s AS TIME(2))) AS c_n_try_t2,
          COALESCE(n, t6) AS c_n_t6,
          COALESCE(t6, n) AS c_t6_n,
          COALESCE(n, t9) AS c_n_t9,
          COALESCE(t9, n) AS c_t9_n,
          COALESCE(t6, t7) AS c_t6_t7
        FROM cte
        """
      Then query schema
        """
        root
         |-- c_n_t0: time(0) (nullable = false)
         |-- c_t0_n: time(0) (nullable = false)
         |-- nvl_n_t0: time(0) (nullable = false)
         |-- ifnull_n_t2: time(2) (nullable = false)
         |-- c_n_expr_t2: time(2) (nullable = false)
         |-- c_n_try_t2: time(2) (nullable = true)
         |-- c_n_t6: time(6) (nullable = false)
         |-- c_t6_n: time(6) (nullable = false)
         |-- c_n_t9: time(9) (nullable = false)
         |-- c_t9_n: time(9) (nullable = false)
         |-- c_t6_t7: time(7) (nullable = false)
        """
      When query
        """
        WITH cte AS (
          SELECT
            NULL AS n,
            '12:34:56.987654' AS s,
            CAST(TIME '12:34:56' AS TIME(0)) AS t0,
            TIME '12:34:56.123456' AS t6,
            CAST(TIME '12:34:56.1234567' AS TIME(7)) AS t7,
            TIME '12:34:56.123456789' AS t9
        )
        SELECT
          typeof(COALESCE(n, t0)) AS ty_n_t0,
          typeof(COALESCE(t0, n)) AS ty_t0_n,
          typeof(NVL(n, t0)) AS ty_nvl_t0,
          typeof(COALESCE(n, CAST(s AS TIME(2)))) AS ty_expr_t2,
          typeof(COALESCE(t6, t7)) AS ty_t6_t7,
          CAST(COALESCE(n, t0) AS STRING) AS v_t0,
          CAST(COALESCE(n, CAST(s AS TIME(2))) AS STRING) AS v_expr_t2,
          CAST(COALESCE(n, t6) AS STRING) AS v_n_t6,
          CAST(COALESCE(t6, n) AS STRING) AS v_t6_n,
          CAST(COALESCE(n, t9) AS STRING) AS v_n_t9,
          CAST(COALESCE(t9, n) AS STRING) AS v_t9_n
        FROM cte
        """
      Then query result
        | ty_n_t0 | ty_t0_n | ty_nvl_t0 | ty_expr_t2 | ty_t6_t7 | v_t0     | v_expr_t2   | v_n_t6          | v_t6_n          | v_n_t9             | v_t9_n             |
        | time(0) | time(0) | time(0)   | time(2)    | time(7)  | 12:34:56 | 12:34:56.98 | 12:34:56.123456 | 12:34:56.123456 | 12:34:56.123456789 | 12:34:56.123456789 |
      When query
        """
        SELECT
          typeof(NULLIF(CASE WHEN rand() >= 0 THEN CAST(TIME '04:05:06.12' AS TIME(2)) END, CAST(TIME '01:02:03.12345678' AS TIME(8)))) AS vn2_ty,
          CAST(NULLIF(CASE WHEN rand() >= 0 THEN CAST(TIME '04:05:06.12' AS TIME(2)) END, CAST(TIME '01:02:03.12345678' AS TIME(8))) AS STRING) AS vn2_val,
          typeof(NULLIF(CASE WHEN rand() >= 0 THEN TIME '04:05:06.123456' END, CAST(TIME '01:02:03.12345678' AS TIME(8)))) AS vn6_ty,
          CAST(NULLIF(CASE WHEN rand() >= 0 THEN TIME '04:05:06.123456' END, CAST(TIME '01:02:03.12345678' AS TIME(8))) AS STRING) AS vn6_val,
          NULLIF(CASE WHEN rand() >= 0 THEN CAST(TIME '04:05:06.12' AS TIME(2)) END, '04:05:06.129999') AS vn_str_eq,
          typeof(ARRAY(TIME '12:34:56.123456', CAST(TIME '12:34:56.1234567' AS TIME(7)))) AS arr_67_ty,
          typeof(MAP('a', TIME '12:34:56.123456', 'b', CAST(TIME '12:34:56.1234567' AS TIME(7)))) AS map_67_ty,
          typeof(array_append(array(CAST(TIME '12:34:56.1234567' AS TIME(7))), TIME '12:34:56.123456')) AS app_76_ty
        """
      Then query result
        | vn2_ty  | vn2_val     | vn6_ty  | vn6_val         | vn_str_eq | arr_67_ty      | map_67_ty           | app_76_ty      |
        | time(2) | 04:05:06.12 | time(6) | 04:05:06.123456 | NULL      | array<time(7)> | map<string,time(7)> | array<time(7)> |

    @spark-4.1
    Scenario: MAP ANSI string promotion preserves TIME(0..9) precision and truncates sub-precision digits
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT
          typeof(MAP('k1', CAST(TIME '01:02:03' AS TIME(0)), 'k2', '12:34:56.987654')) AS mv0_ty,
          CAST(MAP('k1', CAST(TIME '01:02:03' AS TIME(0)), 'k2', '12:34:56.987654')['k2'] AS STRING) AS mv0_val,
          typeof(MAP(CAST(TIME '01:02:03' AS TIME(2)), 10, '12:34:56.987654', 20)) AS mk2_ty,
          MAP(CAST(TIME '01:02:03' AS TIME(2)), 10, '12:34:56.987654', 20)[CAST(TIME '12:34:56.98' AS TIME(2))] AS mk2_val,
          typeof(MAP('k1', CAST(TIME '01:02:03' AS TIME(2)), 'k2', CAST(TIME '04:05:06.1234567' AS TIME(7)), 'k3', '12:34:56.987654321')) AS mv7_ty,
          CAST(MAP('k1', CAST(TIME '01:02:03' AS TIME(2)), 'k2', CAST(TIME '04:05:06.1234567' AS TIME(7)), 'k3', '12:34:56.987654321')['k3'] AS STRING) AS mv7_val
        """
      Then query result
        | mv0_ty              | mv0_val  | mk2_ty          | mk2_val | mv7_ty              | mv7_val          |
        | map<string,time(0)> | 12:34:56 | map<time(2),int> | 20      | map<string,time(7)> | 12:34:56.9876543 |

  Rule: VALUES inline tables reject mixing STRING with temporal types across ANSI modes

    @spark-4.1
    Scenario Outline: VALUES rejects <case> under ansi=<ansi>
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.ansi.enabled = <ansi>
      When query
        """
        SELECT * FROM VALUES <rows>
        """
      Then query error (?i)(incompatible types|inconsistent data type|inconsistent metadata)

      Examples:
        | case                     | ansi  | rows                                                                 |
        | DATE and valid STRING    | true  | (DATE '2024-01-15'), ('2024-01-16')                                  |
        | DATE and valid STRING    | false | (DATE '2024-01-15'), ('2024-01-16')                                  |
        | DATE and invalid STRING  | true  | (DATE '2024-01-15'), ('not-a-date')                                  |
        | DATE and invalid STRING  | false | (DATE '2024-01-15'), ('not-a-date')                                  |
        | TIME and STRING          | true  | (TIME '01:02:03'), ('01:02:04')                                      |
        | TIME and STRING          | false | (TIME '01:02:03'), ('01:02:04')                                      |
        | TIME(2) and STRING       | true  | (CAST(TIME '01:02:03' AS TIME(2))), ('01:02:04')                     |
        | TIME(2) and STRING       | false | (CAST(TIME '01:02:03' AS TIME(2))), ('01:02:04')                     |
        | STRING and TIMESTAMP     | true  | ('2024-01-15 00:30:00'), (TIMESTAMP '2024-01-15 01:00:00')           |
        | STRING and TIMESTAMP     | false | ('2024-01-15 00:30:00'), (TIMESTAMP '2024-01-15 01:00:00')           |
        | TIMESTAMP_NTZ and STRING | true  | (TIMESTAMP_NTZ '2024-01-15 00:30:00'), ('2024-01-15 01:00:00')       |
        | TIMESTAMP_NTZ and STRING | false | (TIMESTAMP_NTZ '2024-01-15 00:30:00'), ('2024-01-15 01:00:00')       |
        | INTERVAL and STRING      | true  | (INTERVAL '1' DAY), ('2 DAYS')                                       |
        | INTERVAL and STRING      | false | (INTERVAL '1' DAY), ('2 DAYS')                                       |
        | STRUCT<DATE> and STRING  | true  | (named_struct('d', DATE '2024-01-15')), (named_struct('d', '2024-01-16')) |
        | STRUCT<DATE> and STRING  | false | (named_struct('d', DATE '2024-01-15')), (named_struct('d', '2024-01-16')) |
        | ARRAY<TIME> and STRING   | true  | (array(TIME '01:02:03')), (array('01:02:04'))                        |
        | ARRAY<TIME> and STRING   | false | (array(TIME '01:02:03')), (array('01:02:04'))                        |
        | MAP<STRING,DATE> vs STR  | true  | (map('k', DATE '2024-01-15')), (map('k', '2024-01-16'))              |
        | MAP<STRING,DATE> vs STR  | false | (map('k', DATE '2024-01-15')), (map('k', '2024-01-16'))              |

  Rule: Collection and higher-order functions preserve and widen TIME(0..9) precision metadata

    @spark-4.1
    Scenario: Array, map, subscript, and higher-order functions preserve and widen TIME(0..9) precision
      Given config spark.sql.timeType.enabled = true
      When query
        """
        WITH src AS (
          SELECT
            array(CAST(TIME '12:34:56' AS TIME(0))) AS a0,
            array(CAST(TIME '12:34:56.12' AS TIME(2))) AS a2,
            array(CAST(TIME '12:34:56.12000000' AS TIME(8))) AS a8_same,
            array(CAST(TIME '12:34:56.12000001' AS TIME(8))) AS a8_diff,
            map(CAST(TIME '01:02:03.12' AS TIME(2)), CAST(TIME '04:05:06.1234' AS TIME(4))) AS m24
        )
        SELECT
          typeof(a0[0]) AS sub_ty,
          a0[0] = '12:34:56.987654' AS sub_eq,
          typeof(get(a0, 0)) AS get_ty,
          get(a0, 0) = '12:34:56.987654' AS get_eq,
          typeof(element_at(a0, 1)) AS elem_ty,
          element_at(a0, 1) = '12:34:56.987654' AS elem_eq,
          typeof(try_element_at(a0, 1)) AS try_elem_ty,
          try_element_at(a0, 1) = '12:34:56.987654' AS try_elem_eq,
          typeof(array_repeat(CAST(TIME '12:34:56.12' AS TIME(2)), 2)) AS rep_ty,
          typeof(flatten(array(a2))) AS flat_ty,
          typeof(array_append(a2, CAST(TIME '01:02:03.12345' AS TIME(5)))) AS app_same_ty,
          typeof(array_append(a2, CAST(TIME '01:02:03.12345678' AS TIME(8)))) AS app_cross_ty,
          typeof(array_prepend(a2, CAST(TIME '01:02:03.12345678' AS TIME(8)))) AS prep_cross_ty,
          typeof(array_insert(a2, 1, CAST(TIME '01:02:03.12345678' AS TIME(8)))) AS ins_cross_ty,
          typeof(array_union(a2, a8_diff)) AS union_ty,
          typeof(array_intersect(a2, a8_same)) AS inter_ty,
          size(array_intersect(a2, a8_same)) AS inter_same_len,
          size(array_intersect(a2, a8_diff)) AS inter_diff_len,
          typeof(array_except(a2, a8_diff)) AS exc_ty,
          array_contains(a2, CAST(TIME '12:34:56.12000000' AS TIME(8))) AS cont_true,
          array_contains(a2, CAST(TIME '12:34:56.12000001' AS TIME(8))) AS cont_false,
          arrays_overlap(a2, a8_same) AS ov_true,
          arrays_overlap(a2, a8_diff) AS ov_false,
          typeof(concat(a2, a8_diff)) AS concat_ty
        FROM src
        """
      Then query result
        | sub_ty  | sub_eq | get_ty  | get_eq | elem_ty | elem_eq | try_elem_ty | try_elem_eq | rep_ty         | flat_ty        | app_same_ty    | app_cross_ty   | prep_cross_ty  | ins_cross_ty   | union_ty       | inter_ty       | inter_same_len | inter_diff_len | exc_ty         | cont_true | cont_false | ov_true | ov_false | concat_ty      |
        | time(0) | true   | time(0) | true   | time(0) | true    | time(0)     | true        | array<time(2)> | array<time(2)> | array<time(5)> | array<time(8)> | array<time(8)> | array<time(8)> | array<time(8)> | array<time(8)> | 1              | 0              | array<time(8)> | true      | false      | true    | false    | array<time(8)> |
      When query
        """
        WITH src AS (
          SELECT
            array(CAST(TIME '12:34:56' AS TIME(0))) AS a0,
            array(CAST(TIME '12:34:56.12' AS TIME(2))) AS a2,
            map(CAST(TIME '01:02:03.12' AS TIME(2)), CAST(TIME '04:05:06.1234' AS TIME(4))) AS m24
        )
        SELECT
          typeof(map_keys(m24)) AS mk_ty,
          typeof(map_values(m24)) AS mv_ty,
          typeof(map_entries(m24)) AS me_ty,
          typeof(map_from_entries(map_entries(m24))) AS mfe_ty,
          typeof(map_from_arrays(map_keys(m24), map_values(m24))) AS mfa_ty,
          typeof(map_concat(m24, map(CAST(TIME '07:08:09' AS TIME(8)), CAST(TIME '10:11:12' AS TIME(5))))) AS mc_ty,
          map_contains_key(m24, CAST(TIME '01:02:03.12000000' AS TIME(8))) AS mck_true,
          map_contains_key(m24, CAST(TIME '01:02:03.12000001' AS TIME(8))) AS mck_false,
          typeof(m24[CAST(TIME '01:02:03.12' AS TIME(2))]) AS msub_ty,
          m24[CAST(TIME '01:02:03.12' AS TIME(2))] = '04:05:06.123499' AS msub_eq,
          typeof(element_at(m24, CAST(TIME '01:02:03.12000000' AS TIME(8)))) AS melem_ty,
          element_at(m24, CAST(TIME '01:02:03.12000000' AS TIME(8))) = '04:05:06.123499' AS melem_eq,
          try_element_at(m24, CAST(TIME '01:02:03.12000001' AS TIME(8))) IS NULL AS melem_miss,
          typeof(transform(a0, x -> x)) AS tr_ty,
          transform(a0, x -> x)[0] = '12:34:56.987654' AS tr_eq,
          size(filter(a0, x -> x = '12:34:56.987654')) AS filt_len,
          typeof(aggregate(a2, CAST(TIME '00:00:00' AS TIME(2)), (acc, x) -> x)) AS agg_ty,
          typeof(zip_with(a2, a2, (x, y) -> x)) AS zw_ty,
          typeof(transform_keys(m24, (k, v) -> k)) AS tk_ty,
          typeof(transform_values(m24, (k, v) -> v)) AS tv_ty,
          typeof(map_zip_with(m24, m24, (k, v1, v2) -> v1)) AS mzw_ty
        FROM src
        """
      Then query result
        | mk_ty          | mv_ty          | me_ty                                    | mfe_ty              | mfa_ty              | mc_ty               | mck_true | mck_false | msub_ty | msub_eq | melem_ty | melem_eq | melem_miss | tr_ty          | tr_eq | filt_len | agg_ty  | zw_ty          | tk_ty               | tv_ty               | mzw_ty              |
        | array<time(2)> | array<time(4)> | array<struct<key:time(2),value:time(4)>> | map<time(2),time(4)> | map<time(2),time(4)> | map<time(8),time(5)> | true     | false     | time(4) | true    | time(4)  | true     | true       | array<time(0)> | true  | 1        | time(2) | array<time(2)> | map<time(2),time(4)> | map<time(2),time(4)> | map<time(2),time(4)> |

  Rule: Partitioned table TRUNCATE TABLE truncates TIME(p) partition literals

    @spark-4.1
    Scenario: TRUNCATE TABLE PARTITION matches TIME(2) partition after truncating sub-precision string digits
      Given config spark.sql.timeType.enabled = true
      Given final statement
        """
        DROP TABLE IF EXISTS time_part_truncate_test
        """
      Given statement
        """
        CREATE TABLE time_part_truncate_test (
          id INT,
          pt TIME(2)
        ) USING parquet PARTITIONED BY (pt)
        """
      Given statement
        """
        INSERT INTO time_part_truncate_test VALUES
          (1, CAST(TIME '12:34:56.98' AS TIME(2))),
          (2, CAST(TIME '01:02:03.45' AS TIME(2)))
        """
      Given statement
        """
        TRUNCATE TABLE time_part_truncate_test PARTITION (pt = '12:34:56.987654')
        """
      When query
        """
        SELECT id, typeof(pt) AS ty, CAST(pt AS STRING) AS pt_str
        FROM time_part_truncate_test
        ORDER BY id
        """
      Then query result ordered
        | id | ty      | pt_str      |
        | 2  | time(2) | 01:02:03.45 |

  Rule: Nested container TIMESTAMP to TIME(p), array_intersect, concat, and aggregate TIME(p) precision rules

    @spark-4.1
    Scenario Outline: Nested STRUCT, ARRAY, and MAP TIMESTAMP to TIME(2) honor session zone <zone> including Parquet UTC scans
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        DROP TABLE IF EXISTS tz_nested_time_pq
        """
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        CREATE TABLE tz_nested_time_pq USING parquet AS
        SELECT
          named_struct('t', TIMESTAMP '2024-07-15 16:34:56.789123') AS s,
          array(TIMESTAMP '2024-07-15 16:34:56.789123') AS a,
          map('k', TIMESTAMP '2024-07-15 16:34:56.789123') AS m
        """
      Given statement
        """
        SET TIME ZONE '<zone>'
        """
      When query
        """
        SELECT
          typeof(CAST(named_struct('t', TIMESTAMP '2024-07-15 12:34:56.789123') AS STRUCT<t: TIME(2)>).t) AS lit_ty,
          CAST(CAST(named_struct('t', TIMESTAMP '2024-07-15 12:34:56.789123') AS STRUCT<t: TIME(2)>).t AS STRING) AS lit_st,
          typeof(CAST(s AS STRUCT<t: TIME(2)>).t) AS pq_st_ty,
          CAST(CAST(s AS STRUCT<t: TIME(2)>).t AS STRING) AS pq_st,
          CAST(CAST(a AS ARRAY<TIME(2)>)[0] AS STRING) AS pq_arr,
          CAST(CAST(m AS MAP<STRING, TIME(2)>)['k'] AS STRING) AS pq_map
        FROM tz_nested_time_pq
        """
      Then query result
        | lit_ty  | lit_st      | pq_st_ty | pq_st     | pq_arr    | pq_map    |
        | time(2) | 12:34:56.78 | time(2)  | <pq_time> | <pq_time> | <pq_time> |

      Examples:
        | zone             | pq_time     |
        | America/New_York | 12:34:56.78 |
        | SystemV/EST5EDT  | 12:34:56.78 |
        | +05:30:45        | 22:05:41.78 |

    @spark-4.1
    Scenario: array_intersect and concat widen nested STRUCT and MAP TIME(0..9) elements
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          typeof(inter_09) AS inter_09_ty,
          CAST(inter_09 AS STRING) AS inter_09_str,
          typeof(inter_25) AS inter_25_ty,
          CAST(inter_25 AS STRING) AS inter_25_str,
          typeof(cat_st) AS cat_st_ty,
          CAST(cat_st AS STRING) AS cat_st_str,
          typeof(cat_mp) AS cat_mp_ty,
          CAST(cat_mp AS STRING) AS cat_mp_str
        FROM (
          SELECT
            array_intersect(
              array(named_struct('t', CAST(TIME '01:02:03' AS TIME(0)))),
              array(
                named_struct('t', CAST(TIME '01:02:03.123456789' AS TIME(9))),
                named_struct('t', CAST(TIME '01:02:03' AS TIME(9)))
              )
            ) AS inter_09,
            array_intersect(
              array(named_struct('t', CAST(TIME '01:02:03.12' AS TIME(2)))),
              array(named_struct('t', CAST(TIME '01:02:03.12000' AS TIME(5))))
            ) AS inter_25,
            concat(
              array(named_struct('t', CAST(TIME '01:02:03' AS TIME(0)))),
              array(named_struct('t', CAST(TIME '01:02:03.123456789' AS TIME(9))))
            ) AS cat_st,
            concat(
              array(map(1, CAST(TIME '01:02:03' AS TIME(0)))),
              array(map(2, CAST(TIME '01:02:03.123456789' AS TIME(9))))
            ) AS cat_mp
        )
        """
      Then query result
        | inter_09_ty               | inter_09_str | inter_25_ty               | inter_25_str    | cat_st_ty                 | cat_st_str                         | cat_mp_ty              | cat_mp_str                                 |
        | array<struct<t:time(9)>>  | [{01:02:03}] | array<struct<t:time(5)>>  | [{01:02:03.12}] | array<struct<t:time(9)>>  | [{01:02:03}, {01:02:03.123456789}] | array<map<int,time(9)>> | [{1 -> 01:02:03}, {2 -> 01:02:03.123456789}] |

    @spark-4.1
    Scenario: aggregate accepts matching TIME(2) accumulator and merge precisions
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          typeof(r_acc) AS acc_ty,
          CAST(r_acc AS STRING) AS acc_str,
          typeof(r_max) AS max_ty,
          CAST(r_max AS STRING) AS max_str,
          r_fin
        FROM (
          SELECT
            aggregate(
              array(CAST(TIME '01:02:03.12345' AS TIME(5))),
              CAST(TIME '00:00:00.12' AS TIME(2)),
              (acc, x) -> acc
            ) AS r_acc,
            aggregate(
              array(CAST(TIME '01:02:03.12' AS TIME(2))),
              CAST(TIME '00:00:00.05' AS TIME(2)),
              (acc, x) -> CASE WHEN x > acc THEN x ELSE acc END
            ) AS r_max,
            aggregate(
              array(CAST(TIME '01:02:03.12' AS TIME(2))),
              CAST(TIME '00:00:00.05' AS TIME(2)),
              (acc, x) -> greatest(acc, x),
              acc -> CAST(acc AS STRING)
            ) AS r_fin
        )
        """
      Then query result
        | acc_ty  | acc_str     | max_ty  | max_str     | r_fin       |
        | time(2) | 00:00:00.12 | time(2) | 01:02:03.12 | 01:02:03.12 |

    @spark-4.1
    Scenario Outline: aggregate rejects mismatched zero and merge TIME(p) precisions in <expr>
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT <expr> AS bad_agg
        """
      Then query error (?i)(DATATYPE_MISMATCH|merge lambda result type must match zero value type)

      Examples:
        | expr                                                                                                                                    |
        | aggregate(array(CAST(TIME '01:02:03.12345' AS TIME(5))), CAST(TIME '00:00:00.12' AS TIME(2)), (acc, x) -> x)                            |
        | aggregate(array(CAST(TIME '01:02:03.12345' AS TIME(5))), CAST(TIME '00:00:00.12' AS TIME(2)), (acc, x) -> x, acc -> CAST(acc AS STRING)) |
        | aggregate(array(CAST(TIME '01:02:03.12' AS TIME(2))), TIME '00:00:00.123456', (acc, x) -> x)                                            |
        | aggregate(array(1), named_struct('t', CAST(TIME '00:00:00.12' AS TIME(2))), (acc, x) -> named_struct('t', CAST(TIME '01:02:03.12345' AS TIME(5)))) |

    @spark-4.1
    Scenario: 2D array_insert and map_concat preserve nested INTERVAL and TIME(0..9) metadata
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          typeof(ins_iv) AS ins_iv_ty,
          CAST(ins_iv AS STRING) AS ins_iv_str,
          typeof(mc_iv) AS mc_iv_ty,
          CAST(mc_iv AS STRING) AS mc_iv_str,
          typeof(ins_t0) AS ins_t0_ty,
          CAST(ins_t0 AS STRING) AS ins_t0_str,
          typeof(ins_t27) AS ins_t27_ty,
          CAST(ins_t27 AS STRING) AS ins_t27_str,
          typeof(mc_t0) AS mc_t0_ty,
          CAST(mc_t0 AS STRING) AS mc_t0_str,
          typeof(mc_t27) AS mc_t27_ty,
          CAST(mc_t27 AS STRING) AS mc_t27_str
        FROM (
          SELECT
            array_insert(array(array(INTERVAL '1-2' YEAR TO MONTH)), 3, array(INTERVAL '3-4' YEAR TO MONTH)) AS ins_iv,
            map_concat(map(1, array(INTERVAL '1-2' YEAR TO MONTH)), map(2, array(INTERVAL '3-4' YEAR TO MONTH))) AS mc_iv,
            array_insert(array(array(CAST(TIME '01:02:03' AS TIME(0)))), 3, array(CAST(TIME '01:02:03' AS TIME(0)))) AS ins_t0,
            array_insert(array(array(CAST(TIME '01:02:03.12' AS TIME(2)))), 3, array(CAST(TIME '04:05:06.1234567' AS TIME(7)))) AS ins_t27,
            map_concat(map(1, array(CAST(TIME '01:02:03' AS TIME(0)))), map(2, array(CAST(TIME '01:02:03' AS TIME(0))))) AS mc_t0,
            map_concat(map(1, array(CAST(TIME '01:02:03.12' AS TIME(2)))), map(2, array(CAST(TIME '04:05:06.1234567' AS TIME(7))))) AS mc_t27
        )
        """
      Then query result
        | ins_iv_ty                            | ins_iv_str                                                             | mc_iv_ty                              | mc_iv_str                                                                    | ins_t0_ty            | ins_t0_str                    | ins_t27_ty           | ins_t27_str                              | mc_t0_ty              | mc_t0_str                       | mc_t27_ty             | mc_t27_str                                  |
        | array<array<interval year to month>> | [[INTERVAL '1-2' YEAR TO MONTH], null, [INTERVAL '3-4' YEAR TO MONTH]] | map<int,array<interval year to month>> | {1 -> [INTERVAL '1-2' YEAR TO MONTH], 2 -> [INTERVAL '3-4' YEAR TO MONTH]} | array<array<time(0)>> | [[01:02:03], null, [01:02:03]] | array<array<time(7)>> | [[01:02:03.12], null, [04:05:06.1234567]] | map<int,array<time(0)>> | {1 -> [01:02:03], 2 -> [01:02:03]} | map<int,array<time(7)>> | {1 -> [01:02:03.12], 2 -> [04:05:06.1234567]} |

    @spark-4.1
    Scenario: Collection functions union nested STRUCT TIME child nullability and preserve case-insensitive left field names
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          typeof(u6) AS u6_ty,
          CAST(u6 AS STRING) AS u6_str,
          typeof(ex6) AS ex6_ty,
          CAST(ex6 AS STRING) AS ex6_str,
          typeof(ap0) AS ap0_ty,
          CAST(ap0 AS STRING) AS ap0_str,
          typeof(mc0) AS mc0_ty,
          CAST(mc0 AS STRING) AS mc0_str,
          typeof(ci_inter) AS ci_inter_ty,
          CAST(ci_inter AS STRING) AS ci_inter_str,
          typeof(ci_cat) AS ci_cat_ty,
          CAST(ci_cat AS STRING) AS ci_cat_str,
          typeof(null_left_cat) AS null_left_cat_ty,
          typeof(null_left_inter) AS null_left_inter_ty
        FROM (
          SELECT
            array_union(
              array(named_struct('t', TIME '01:02:03')),
              array(named_struct('t', CAST(NULL AS TIME(6))), named_struct('t', TIME '01:02:03'))
            ) AS u6,
            array_except(
              array(named_struct('a', CAST(NULL AS TIME(6)), 'b', TIME '01:02:03')),
              array(named_struct('a', TIME '01:02:03', 'b', CAST(NULL AS TIME(6))))
            ) AS ex6,
            array_append(
              array(named_struct('t', CAST(TIME '01:02:03' AS TIME(0)))),
              named_struct('t', CAST(NULL AS TIME(0)))
            ) AS ap0,
            map_concat(
              map('k1', named_struct('t', CAST(TIME '01:02:03' AS TIME(0)))),
              map('k2', named_struct('t', CAST(NULL AS TIME(0))))
            ) AS mc0,
            array_intersect(
              array(named_struct('A', CAST(TIME '01:02:03.12' AS TIME(2)), 'B', CAST(NULL AS TIME(2)))),
              array(named_struct('a', CAST(TIME '01:02:03.1200000' AS TIME(7)), 'b', CAST(NULL AS TIME(7))))
            ) AS ci_inter,
            concat(
              array(named_struct('A', CAST(TIME '01:02:03.12' AS TIME(2)), 'B', CAST(NULL AS TIME(2)))),
              array(named_struct('a', CAST(TIME '01:02:03.1234567' AS TIME(7)), 'b', TIME '04:05:06'))
            ) AS ci_cat,
            concat(
              array(named_struct('A', NULL)),
              array(named_struct('a', TIME '01:02:03'))
            ) AS null_left_cat,
            array_intersect(
              array(named_struct('A', NULL)),
              array(named_struct('a', TIME '01:02:03'))
            ) AS null_left_inter
        )
        """
      Then query result
        | u6_ty                    | u6_str               | ex6_ty                            | ex6_str            | ap0_ty                   | ap0_str              | mc0_ty                        | mc0_str                         | ci_inter_ty                         | ci_inter_str            | ci_cat_ty                           | ci_cat_str                                             | null_left_cat_ty         | null_left_inter_ty       |
        | array<struct<t:time(6)>> | [{01:02:03}, {null}] | array<struct<a:time(6),b:time(6)>> | [{null, 01:02:03}] | array<struct<t:time(0)>> | [{01:02:03}, {null}] | map<string,struct<t:time(0)>> | {k1 -> {01:02:03}, k2 -> {null}} | array<struct<A:time(7),B:time(7)>> | [{01:02:03.12, null}]   | array<struct<A:time(7),B:time(6)>> | [{01:02:03.12, null}, {01:02:03.1234567, 04:05:06}]    | array<struct<A:time(6)>> | array<struct<A:time(6)>> |

    @spark-4.1
    Scenario: concat and array_intersect merge positional case-distinct duplicate STRUCT TIME fields without cross-wiring
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          typeof(dup_cat) AS dup_cat_ty,
          CAST(dup_cat AS STRING) AS dup_cat_str,
          typeof(dup_inter) AS dup_inter_ty,
          CAST(dup_inter AS STRING) AS dup_inter_str
        FROM (
          SELECT
            concat(
              array(named_struct('A', CAST(TIME '01:02:03.12' AS TIME(2)), 'a', CAST(TIME '04:05:06.123' AS TIME(3)))),
              array(named_struct('a', CAST(TIME '01:02:03.1234' AS TIME(4)), 'A', CAST(TIME '04:05:06.1234567' AS TIME(7))))
            ) AS dup_cat,
            array_intersect(
              array(named_struct('A', CAST(TIME '01:02:03.12' AS TIME(2)), 'a', CAST(TIME '04:05:06.123' AS TIME(3)))),
              array(named_struct('a', CAST(TIME '01:02:03.1200' AS TIME(4)), 'A', CAST(TIME '04:05:06.1230000' AS TIME(7))))
            ) AS dup_inter
        )
        """
      Then query result
        | dup_cat_ty                      | dup_cat_str                                                     | dup_inter_ty                    | dup_inter_str               |
        | array<struct<A:time(4),a:time(7)>> | [{01:02:03.12, 04:05:06.123}, {01:02:03.1234, 04:05:06.1234567}] | array<struct<A:time(4),a:time(7)>> | [{01:02:03.12, 04:05:06.123}] |
