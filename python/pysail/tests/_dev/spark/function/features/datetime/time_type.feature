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
    Scenario: Non-ANSI string promotion from TIME(p) to STRING across UNION ALL, UNION, INTERSECT, and map_zip_with
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT typeof(c) AS ty, c FROM (
          SELECT CAST('09:15:30.123' AS TIME(3)) AS c
          UNION ALL
          SELECT 'bad' AS c
        )
        ORDER BY c
        """
      Then query result ordered
        | ty     | c            |
        | string | 09:15:30.123 |
        | string | bad          |
      When query
        """
        SELECT typeof(c) AS ty, c FROM (
          SELECT CAST('09:15:30.100' AS TIME(3)) AS c
          UNION
          SELECT '09:15:30.1' AS c
        )
        """
      Then query result
        | ty     | c          |
        | string | 09:15:30.1 |
      When query
        """
        SELECT typeof(s) AS ty, s.t AS val FROM (
          SELECT named_struct('t', CAST('12:34:56.9800' AS TIME(4))) AS s
          INTERSECT
          SELECT named_struct('t', '12:34:56.98') AS s
        )
        """
      Then query result
        | ty               | val         |
        | struct<t:string> | 12:34:56.98 |
      When query
        """
        SELECT
          typeof(m) AS ty,
          m['09:15:30.123'] AS v1,
          m['bad'] AS v2
        FROM (
          SELECT map_zip_with(
            map(CAST('09:15:30.123' AS TIME(3)), 10),
            map('bad', 20),
            (k, l, r) -> coalesce(l, 0) + coalesce(r, 0)
          ) AS m
        )
        """
      Then query result
        | ty              | v1 | v2 |
        | map<string,int> | 10 | 20 |
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT CAST('09:15:30.123' AS TIME(3)) AS c
        UNION ALL
        SELECT 'bad' AS c
        """
      Then query error (?i)(cannot_parse_timestamp|cannot cast string|invalid input|invalid time|error parsing)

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
          typeof(MAP('a', TIME '12:34:56.123456', 'b', CAST(TIME '12:34:56.1234567' AS TIME(7)))) AS map_67_ty
        """
      Then query result
        | vn2_ty  | vn2_val     | vn6_ty  | vn6_val         | vn_str_eq | arr_67_ty      | map_67_ty           |
        | time(2) | 04:05:06.12 | time(6) | 04:05:06.123456 | NULL      | array<time(7)> | map<string,time(7)> |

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

  Rule: Single-column and multi-column IN subqueries coerce mixed TIME precisions

    @spark-4.1
    Scenario: Single-column and multi-column IN subqueries coerce mixed TIME units and sub-precision strings
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          CAST(TIME '12:34:56.12' AS TIME(2)) IN (SELECT TIME '12:34:56.120000000') AS in_t2_t9_eq,
          CAST(TIME '12:34:56.12' AS TIME(2)) IN (SELECT TIME '12:34:56.120000001') AS in_t2_t9_ne,
          CAST(TIME '12:34:56.12' AS TIME(2)) IN (SELECT '12:34:56.129999') AS in_t2_str_trunc,
          (1, TIME '01:02:03.123456') IN (SELECT 1, CAST(TIME '01:02:03.12345600' AS TIME(8))) AS multi_in_eq,
          (1, TIME '01:02:03.123456') IN (SELECT 1, CAST(TIME '01:02:03.12345678' AS TIME(8))) AS multi_in_ne
        """
      Then query result
        | in_t2_t9_eq | in_t2_t9_ne | in_t2_str_trunc | multi_in_eq | multi_in_ne |
        | true        | false       | true            | true        | false       |

  Rule: PIVOT, UNPIVOT, and MAP subscript preserve TIME(0..9) precision and coercion semantics

    @spark-4.1
    Scenario: UNPIVOT widens mixed TIME(0..9) value columns across microsecond and nanosecond tiers
      Given config spark.sql.timeType.enabled = true
      Given final statement
        """
        DROP TABLE IF EXISTS time_unpivot_test
        """
      Given statement
        """
        CREATE TABLE time_unpivot_test (
          id INT,
          t1 TIME(0),
          t2 TIME(3),
          t2_ns TIME(2),
          t8_ns TIME(8)
        ) USING parquet
        """
      Given statement
        """
        INSERT INTO time_unpivot_test VALUES (
          1,
          CAST(TIME '12:34:56' AS TIME(0)),
          CAST(TIME '01:02:03.456' AS TIME(3)),
          CAST(TIME '12:34:56.78' AS TIME(2)),
          CAST(TIME '01:02:03.12345678' AS TIME(8))
        )
        """
      When query
        """
        SELECT var, typeof(val) AS tp, CAST(val AS STRING) AS vs
        FROM (SELECT id, t1, t2 FROM time_unpivot_test)
        UNPIVOT (val FOR var IN (t1, t2))
        ORDER BY var
        """
      Then query result ordered
        | var | tp      | vs           |
        | t1  | time(3) | 12:34:56     |
        | t2  | time(3) | 01:02:03.456 |
      When query
        """
        SELECT var, typeof(val) AS tp, CAST(val AS STRING) AS vs
        FROM (SELECT id, t2_ns AS t2, t8_ns AS t8 FROM time_unpivot_test)
        UNPIVOT (val FOR var IN (t2, t8))
        ORDER BY var
        """
      Then query result ordered
        | var | tp      | vs                |
        | t2  | time(8) | 12:34:56.78       |
        | t8  | time(8) | 01:02:03.12345678 |

    @spark-4.1
    Scenario: UNPIVOT INCLUDE NULLS handles mixed NULL and non-nullable scalar and TIME(0..9) columns without losing precision
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT var, typeof(val) AS tp, val
        FROM (SELECT 1 AS id, NULL AS a, 42 AS b)
        UNPIVOT INCLUDE NULLS (val FOR var IN (a, b))
        ORDER BY var
        """
      Then query result ordered
        | var | tp  | val  |
        | a   | int | NULL |
        | b   | int | 42   |
      When query
        """
        SELECT var, typeof(val) AS tp, CAST(val AS STRING) AS vs
        FROM (SELECT 1 AS id, NULL AS a, CAST(TIME '12:34:56.12' AS TIME(2)) AS b)
        UNPIVOT INCLUDE NULLS (val FOR var IN (a, b))
        ORDER BY var
        """
      Then query result ordered
        | var | tp      | vs          |
        | a   | time(2) | NULL        |
        | b   | time(2) | 12:34:56.12 |
      When query
        """
        SELECT var, typeof(val) AS tp, CAST(val AS STRING) AS vs
        FROM (
          SELECT
            1 AS id,
            CAST(NULL AS TIME(2)) AS a,
            CAST(TIME '01:02:03.12345678' AS TIME(8)) AS b
        )
        UNPIVOT INCLUDE NULLS (val FOR var IN (a, b))
        ORDER BY var
        """
      Then query result ordered
        | var | tp      | vs                |
        | a   | time(8) | NULL              |
        | b   | time(8) | 01:02:03.12345678 |

    @spark-4.1
    Scenario: PIVOT truncates IN literal values to the pivot TIME(p) column precision
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT id, c_frac, c_exact
        FROM (SELECT 1 AS id, CAST(TIME '12:34:56' AS TIME(0)) AS t)
        PIVOT (COUNT(*) FOR t IN (TIME '12:34:56.789' AS c_frac, TIME '12:34:56' AS c_exact))
        """
      Then query result
        | id | c_frac | c_exact |
        | 1  | 1      | 1       |
      When query
        """
        SELECT id, c_frac, c_nano
        FROM (SELECT 1 AS id, CAST(TIME '12:34:56.789' AS TIME(3)) AS t)
        PIVOT (COUNT(*) FOR t IN (TIME '12:34:56.789456' AS c_frac, TIME '12:34:56.789123456' AS c_nano))
        """
      Then query result
        | id | c_frac | c_nano |
        | 1  | 1      | 1      |

    @spark-4.1
    Scenario: Map subscript truncates TIME lookup keys in non-ANSI mode and rejects narrowing in ANSI mode
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT
          map(CAST(TIME '12:34:56' AS TIME(0)), 'ok')[TIME '12:34:56.789'] AS m0_t3,
          map(CAST(TIME '12:34:56.123' AS TIME(3)), 'ok')[TIME '12:34:56.123456'] AS m3_t6,
          map(CAST(TIME '12:34:56.12' AS TIME(2)), 'ok')[CAST(TIME '12:34:56.123456' AS TIME(6))] AS m2_t6,
          map(CAST(TIME '12:34:56.12' AS TIME(2)), 'ok')[CAST(TIME '12:34:56.12000001' AS TIME(8))] AS m2_t8
        """
      Then query result
        | m0_t3 | m3_t6 | m2_t6 | m2_t8 |
        | ok    | ok    | ok    | ok    |
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT
          map(CAST(TIME '12:34:56.12000000' AS TIME(8)), 'ok')[CAST(TIME '12:34:56.12' AS TIME(2))] AS widen_ok
        """
      Then query result
        | widen_ok |
        | ok       |
      When query
        """
        SELECT map(CAST(TIME '12:34:56.12' AS TIME(2)), 'ok')[CAST(TIME '12:34:56.12000001' AS TIME(8))]
        """
      Then query error DATATYPE_MISMATCH\.UNEXPECTED_INPUT_TYPE

  Rule: VALUES and UNPIVOT reject cross-category temporal, numeric, and interval mixes

    @spark-4.1
    Scenario Outline: VALUES rejects cross-category <case>
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT * FROM VALUES <rows>
        """
      Then query error (?i)(INVALID_INLINE_TABLE\.INCOMPATIBLE_TYPES_IN_INLINE_TABLE|incompatible (interval )?types)

      Examples:
        | case                       | rows                                                    |
        | DATE and INT               | (DATE '2024-07-15'), (1)                                |
        | DATE and BIGINT            | (DATE '2024-07-15'), (100L)                             |
        | ARRAY<DATE> and ARRAY<INT> | (array(DATE '2024-07-15')), (array(1))                  |
        | DATE and TIME              | (DATE '2024-07-15'), (TIME '12:34:56')                  |
        | INTERVAL YEAR and DAY      | (INTERVAL '1' YEAR), (INTERVAL '1' DAY)                 |

    @spark-4.1
    Scenario Outline: UNPIVOT rejects cross-category <case>
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT col, val
        FROM (SELECT 1 AS id, <c1> AS a, <c2> AS b)
        UNPIVOT (val FOR col IN (a, b))
        """
      Then query error UNPIVOT_VALUE_DATA_TYPE_MISMATCH

      Examples:
        | case                       | c1                       | c2                 |
        | DATE and INT               | DATE '2024-07-15'        | 1                  |
        | ARRAY<DATE> and ARRAY<INT> | array(DATE '2024-07-15') | array(1)           |
        | INTERVAL YEAR and DAY      | INTERVAL '1' YEAR        | INTERVAL '1' DAY   |
        | DATE and TIME              | DATE '2024-07-15'        | TIME '12:34:56'    |

  Rule: Persistent CREATE VIEW preserves TIME(0..9) column precision metadata

    @spark-4.1
    Scenario: Persistent CREATE VIEW preserves TIME(0..9) across DESCRIBE TABLE and CREATE TABLE LIKE
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.storeAssignmentPolicy = LEGACY
      Given final statement
        """
        DROP TABLE IF EXISTS time_table_like_view
        """
      Given final statement
        """
        DROP VIEW IF EXISTS time_persistent_view_cols
        """
      Given final statement
        """
        DROP VIEW IF EXISTS time_persistent_view
        """
      Given statement
        """
        CREATE VIEW time_persistent_view AS
        SELECT
          CAST(TIME '12:34:56' AS TIME(0)) AS t0,
          CAST(TIME '12:34:56.789' AS TIME(3)) AS t3,
          TIME '12:34:56.789123' AS t6,
          CAST(TIME '12:34:56.78912345' AS TIME(8)) AS t8
        """
      When query
        """
        DESCRIBE TABLE time_persistent_view
        """
      Then query result
        | col_name | data_type | comment |
        | t0       | time(0)   | NULL    |
        | t3       | time(3)   | NULL    |
        | t6       | time(6)   | NULL    |
        | t8       | time(8)   | NULL    |
      Given statement
        """
        CREATE VIEW time_persistent_view_cols (c0 COMMENT 'sec', c3 COMMENT 'ms') AS
        SELECT
          CAST(TIME '12:34:56' AS TIME(0)),
          CAST(TIME '12:34:56.789' AS TIME(3))
        """
      When query
        """
        DESCRIBE TABLE time_persistent_view_cols
        """
      Then query result
        | col_name | data_type | comment |
        | c0       | time(0)   | sec     |
        | c3       | time(3)   | ms      |
      Given statement
        """
        CREATE TABLE time_table_like_view LIKE time_persistent_view_cols USING parquet
        """
      Given statement
        """
        INSERT INTO time_table_like_view VALUES (TIME '01:02:03.456789', TIME '01:02:03.456789')
        """
      When query
        """
        SELECT typeof(c0) AS ty0, CAST(c0 AS STRING) AS s0, typeof(c3) AS ty3, CAST(c3 AS STRING) AS s3
        FROM time_table_like_view
        """
      Then query result
        | ty0     | s0       | ty3     | s3           |
        | time(0) | 01:02:03 | time(3) | 01:02:03.456 |

  Rule: CAST and TRY_CAST on containers combining UUID and TIME(p) truncate sub-precision digits

    @sail-only
    @spark-4.1
    Scenario: CAST and TRY_CAST on STRUCT, ARRAY, and MAP with UUID and TIME(p) truncate toward zero
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          typeof(st) AS st_ty,
          typeof(st.u) AS st_u_ty,
          (st.u = CAST('550e8400-e29b-41d4-a716-446655440000' AS UUID)) AS st_u_ok,
          CAST(st.t0 AS STRING) AS st_t0,
          CAST(st.t3 AS STRING) AS st_t3,
          typeof(arr) AS arr_ty,
          CAST(arr[0].t2 AS STRING) AS arr_t2,
          typeof(mp) AS mp_ty,
          CAST(mp[CAST('550e8400-e29b-41d4-a716-446655440000' AS UUID)] AS STRING) AS mp_t7,
          CAST(try_st.t0 AS STRING) AS try_t0
        FROM (
          SELECT
            CAST(
              named_struct(
                'u', '550e8400-e29b-41d4-a716-446655440000',
                't0', TIME '12:34:56.987654',
                't3', TIME '12:34:56.987654'
              )
              AS STRUCT<u: UUID, t0: TIME(0), t3: TIME(3)>
            ) AS st,
            CAST(
              array(
                named_struct(
                  'u', '550e8400-e29b-41d4-a716-446655440000',
                  't2', TIME '12:34:56.987654'
                )
              )
              AS ARRAY<STRUCT<u: UUID, t2: TIME(2)>>
            ) AS arr,
            CAST(
              map('550e8400-e29b-41d4-a716-446655440000', TIME '12:34:56.987654321')
              AS MAP<UUID, TIME(7)>
            ) AS mp,
            TRY_CAST(
              named_struct(
                'u', '550e8400-e29b-41d4-a716-446655440000',
                't0', TIME '12:34:56.987654'
              )
              AS STRUCT<u: UUID, t0: TIME(0)>
            ) AS try_st
        )
        """
      Then query result
        | st_ty                                | st_u_ty | st_u_ok | st_t0    | st_t3        | arr_ty                           | arr_t2      | mp_ty             | mp_t7            | try_t0   |
        | struct<u:uuid,t0:time(0),t3:time(3)> | uuid    | true    | 12:34:56 | 12:34:56.987 | array<struct<u:uuid,t2:time(2)>> | 12:34:56.98 | map<uuid,time(7)> | 12:34:56.9876543 | 12:34:56 |

  Rule: Multi-row INSERT INTO VALUES mixes DEFAULT with TIME(p) and qualified intervals

    @spark-4.1
    Scenario: Multi-row INSERT INTO VALUES resolves implicit and explicit DEFAULT across TIME(0..6) and intervals
      Given variable loc_def for temporary directory time_insert_default_pq
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.ansi.enabled = true
      Given final statement
        """
        DROP TABLE IF EXISTS time_insert_default_pq
        """
      Given statement template
        """
        CREATE TABLE time_insert_default_pq (
          id INT,
          t_null TIME(3) COMMENT 'implicit null default',
          t_def TIME(2) DEFAULT TIME '09:30:45.6789' COMMENT 'explicit time default',
          iv INTERVAL DAY TO HOUR DEFAULT INTERVAL '01 02' DAY TO HOUR
        ) USING parquet LOCATION {{ loc_def.sql }}
        """
      Given statement
        """
        INSERT INTO time_insert_default_pq VALUES
          (1, DEFAULT, DEFAULT, DEFAULT),
          (2, CAST(TIME '12:34:56.789' AS TIME(3)), TIME '01:02:03.456789', INTERVAL '3' DAY),
          (3, NULL, DEFAULT, NULL)
        """
      Given statement
        """
        INSERT INTO time_insert_default_pq (id, t_null, t_def, iv) VALUES
          (4, TIME '23:59:59.999999', DEFAULT, DEFAULT),
          (5, DEFAULT, CAST(TIME '04:05:06' AS TIME(0)), INTERVAL '5' HOUR)
        """
      Given statement
        """
        INSERT INTO time_insert_default_pq BY NAME
        SELECT * FROM VALUES
          (CAST(TIME '07:08:09.1' AS TIME(1)), DEFAULT, 6, DEFAULT),
          (DEFAULT, TIME '10:11:12.345', 7, INTERVAL '2' DAY)
        AS v(t_def, t_null, id, iv)
        """
      Given statement with error INVALID_INLINE_TABLE\.INCOMPATIBLE_TYPES_IN_INLINE_TABLE
        """
        INSERT INTO time_insert_default_pq VALUES
          (8, DEFAULT, DEFAULT, DEFAULT),
          (9, 'not_a_time', DEFAULT, DEFAULT)
        """
      When query
        """
        SELECT
          id,
          typeof(t_null) AS ty_null,
          CAST(t_null AS STRING) AS s_null,
          typeof(t_def) AS ty_def,
          CAST(t_def AS STRING) AS s_def,
          CAST(iv AS STRING) AS s_iv
        FROM time_insert_default_pq
        ORDER BY id
        """
      Then query result
        | id | ty_null | s_null       | ty_def  | s_def       | s_iv                        |
        | 1  | time(3) | NULL         | time(2) | 09:30:45.67 | INTERVAL '1 02' DAY TO HOUR |
        | 2  | time(3) | 12:34:56.789 | time(2) | 01:02:03.45 | INTERVAL '3 00' DAY TO HOUR |
        | 3  | time(3) | NULL         | time(2) | 09:30:45.67 | NULL                        |
        | 4  | time(3) | 23:59:59.999 | time(2) | 09:30:45.67 | INTERVAL '1 02' DAY TO HOUR |
        | 5  | time(3) | NULL         | time(2) | 04:05:06    | INTERVAL '0 05' DAY TO HOUR |
        | 6  | time(3) | NULL         | time(2) | 07:08:09.1  | INTERVAL '1 02' DAY TO HOUR |
        | 7  | time(3) | 10:11:12.345 | time(2) | 09:30:45.67 | INTERVAL '2 00' DAY TO HOUR |

    @sail-only
    @spark-4.1
    Scenario: Multi-row INSERT INTO VALUES resolves cross-tier TIME(6) and TIME(9) DEFAULT columns
      Given variable loc_def9 for temporary directory time_insert_default_ns_pq
      Given config spark.sql.timeType.enabled = true
      Given final statement
        """
        DROP TABLE IF EXISTS time_insert_default_ns_pq
        """
      Given statement template
        """
        CREATE TABLE time_insert_default_ns_pq (
          id INT,
          c9 TIME(9) DEFAULT TIME '09:30:45.123456',
          c3 TIME(3) DEFAULT TIME '08:15:30.987654321',
          c7_null TIME(7)
        ) USING parquet LOCATION {{ loc_def9.sql }}
        """
      Given statement
        """
        INSERT INTO time_insert_default_ns_pq VALUES
          (1, DEFAULT, DEFAULT, DEFAULT),
          (2, TIME '12:34:56.123456789', TIME '12:34:56.987654321', TIME '01:02:03.123456789')
        """
      Given statement with error standalone INSERT value
        """
        INSERT INTO time_insert_default_ns_pq VALUES
          (3, DEFAULT + INTERVAL '1' SECOND, DEFAULT, DEFAULT)
        """
      When query
        """
        SELECT
          id,
          typeof(c9) AS ty9,
          CAST(c9 AS STRING) AS s9,
          typeof(c3) AS ty3,
          CAST(c3 AS STRING) AS s3,
          typeof(c7_null) AS ty7,
          CAST(c7_null AS STRING) AS s7
        FROM time_insert_default_ns_pq
        ORDER BY id
        """
      Then query result
        | id | ty9     | s9                 | ty3     | s3           | ty7     | s7               |
        | 1  | time(9) | 09:30:45.123456    | time(3) | 08:15:30.987 | time(7) | NULL             |
        | 2  | time(9) | 12:34:56.123456789 | time(3) | 12:34:56.987 | time(7) | 01:02:03.1234567 |

    @spark-4.1
    Scenario: Multi-row INSERT INTO VALUES rejects CAST-wrapped DEFAULT while allowing standalone struct and interval DEFAULT
      Given variable loc_def_st for temporary directory time_insert_default_struct_pq
      Given config spark.sql.timeType.enabled = true
      Given final statement
        """
        DROP TABLE IF EXISTS time_insert_default_struct_pq
        """
      Given statement template
        """
        CREATE TABLE time_insert_default_struct_pq (
          id INT,
          x INT DEFAULT 999999,
          t2 TIME(2) DEFAULT TIME '09:30:45.6789',
          st STRUCT<t6: TIME(6), n: INT> DEFAULT named_struct('t6', TIME '09:30:45.678901', 'n', 7),
          iv INTERVAL HOUR TO MINUTE DEFAULT INTERVAL '02:15' HOUR TO MINUTE
        ) USING parquet LOCATION {{ loc_def_st.sql }}
        """
      Given statement with error DEFAULT must be a standalone INSERT value|DEFAULT_PLACEMENT_INVALID
        """
        INSERT INTO time_insert_default_struct_pq VALUES
          (1, CAST(DEFAULT AS SMALLINT), DEFAULT, DEFAULT, DEFAULT),
          (2, 100000, CAST(TIME '12:34:56.78' AS TIME(2)), named_struct('t6', TIME '12:34:56.789012', 'n', 8), INTERVAL '01:30' HOUR TO MINUTE)
        """
      Given statement with error DEFAULT must be a standalone INSERT value|DEFAULT_PLACEMENT_INVALID
        """
        INSERT INTO time_insert_default_struct_pq VALUES
          (3, CAST(CAST(DEFAULT AS SMALLINT) AS INT), DEFAULT, DEFAULT, DEFAULT)
        """
      Given statement
        """
        INSERT INTO time_insert_default_struct_pq VALUES
          (1, DEFAULT, DEFAULT, DEFAULT, DEFAULT),
          (2, 100000, CAST(TIME '12:34:56.78' AS TIME(2)), named_struct('t6', TIME '12:34:56.789012', 'n', 8), INTERVAL '01:30' HOUR TO MINUTE)
        """
      When query
        """
        SELECT
          id,
          x,
          CAST(t2 AS STRING) AS s_t2,
          typeof(st) AS st_ty,
          CAST(st.t6 AS STRING) AS st_t6,
          st.n AS st_n,
          CAST(iv AS STRING) AS s_iv
        FROM time_insert_default_struct_pq
        ORDER BY id
        """
      Then query result
        | id | x      | s_t2        | st_ty                     | st_t6           | st_n | s_iv                             |
        | 1  | 999999 | 09:30:45.67 | struct<t6:time(6),n:int>  | 09:30:45.678901 | 7    | INTERVAL '02:15' HOUR TO MINUTE  |
        | 2  | 100000 | 12:34:56.78 | struct<t6:time(6),n:int>  | 12:34:56.789012 | 8    | INTERVAL '01:30' HOUR TO MINUTE  |

  Rule: Correlated subqueries decorrelate precision-truncating TIME(p) casts

    @spark-4.1
    Scenario: Correlated EXISTS, IN, ScalarSubquery, and LATERAL subqueries filter on CAST to TIME(0) and TIME(3)
      Given variable loc_sq_o for temporary directory time_corr_sq_outer
      Given variable loc_sq_i for temporary directory time_corr_sq_inner
      Given config spark.sql.timeType.enabled = true
      Given final statement
        """
        DROP TABLE IF EXISTS time_corr_sq_outer
        """
      Given final statement
        """
        DROP TABLE IF EXISTS time_corr_sq_inner
        """
      Given statement template
        """
        CREATE TABLE time_corr_sq_outer (id INT, v INT, t0 TIME(0), t3 TIME(3))
        USING parquet LOCATION {{ loc_sq_o.sql }}
        """
      Given statement template
        """
        CREATE TABLE time_corr_sq_inner (v INT, t6 TIME(6), s STRING)
        USING parquet LOCATION {{ loc_sq_i.sql }}
        """
      Given statement
        """
        INSERT INTO time_corr_sq_outer VALUES
          (1, 30, CAST(TIME '12:34:56' AS TIME(0)), CAST(TIME '12:34:56.789' AS TIME(3))),
          (2, 50, CAST(TIME '01:02:03' AS TIME(0)), CAST(TIME '01:02:03.456' AS TIME(3))),
          (3, 99, CAST(TIME '09:09:09' AS TIME(0)), CAST(TIME '09:09:09.999' AS TIME(3)))
        """
      Given statement
        """
        INSERT INTO time_corr_sq_inner VALUES
          (10, TIME '12:34:56.789123', '12:34:56.789999'),
          (20, TIME '12:34:56.789987', 'bad_time'),
          (40, TIME '12:34:56.100000', '12:34:56.100'),
          (50, TIME '01:02:03.456999', '01:02:03.456111')
        """
      When query
        """
        SELECT o.id
        FROM time_corr_sq_outer o
        WHERE EXISTS (
          SELECT 1 FROM time_corr_sq_inner i
          WHERE CAST(i.t6 AS TIME(3)) = o.t3
          HAVING COUNT(*) = 2
        )
        ORDER BY o.id
        """
      Then query result
        | id |
        | 1  |
      When query
        """
        SELECT o.id
        FROM time_corr_sq_outer o
        WHERE o.v IN (
          SELECT SUM(i.v) FROM time_corr_sq_inner i
          WHERE CAST(i.t6 AS TIME(3)) = o.t3
        )
        ORDER BY o.id
        """
      Then query result
        | id |
        | 1  |
        | 2  |
      When query
        """
        SELECT o.id
        FROM time_corr_sq_outer o
        WHERE EXISTS (
          SELECT 1
          FROM (
            SELECT ROW_NUMBER() OVER (ORDER BY v) AS rn
            FROM time_corr_sq_inner i
            WHERE CAST(i.t6 AS TIME(3)) = o.t3
          ) w
          WHERE w.rn = 2
        )
        ORDER BY o.id
        """
      Then query result
        | id |
        | 1  |
      When query
        """
        SELECT
          o.id,
          (
            SELECT SUM(w.rn)
            FROM (SELECT v, t6, ROW_NUMBER() OVER (ORDER BY v) AS rn FROM time_corr_sq_inner) w
            WHERE CAST(w.t6 AS TIME(3)) = o.t3
          ) AS sq_win_above,
          (
            SELECT SUM(w.rn)
            FROM (
              SELECT v, ROW_NUMBER() OVER (ORDER BY v) AS rn
              FROM time_corr_sq_inner i
              WHERE CAST(i.t6 AS TIME(3)) = o.t3
            ) w
          ) AS sq_win_below,
          (
            SELECT SUM(u.v)
            FROM (
              SELECT v, t6 FROM time_corr_sq_inner
              UNION ALL
              SELECT v, t6 FROM time_corr_sq_inner
            ) u
            WHERE CAST(u.t6 AS TIME(0)) = o.t0
          ) AS sq_union_t0,
          (
            SELECT MIN(i.v)
            FROM time_corr_sq_inner i
            WHERE CAST(i.t6 AS TIME(3)) = o.t3
            GROUP BY CAST(i.t6 AS TIME(3))
          ) AS sq_groupby,
          (
            SELECT SUM(i.v)
            FROM time_corr_sq_inner i
            WHERE TRY_CAST(i.s AS TIME(3)) = o.t3
          ) AS sq_try_cast,
          lat.lat_sum
        FROM time_corr_sq_outer o,
        LATERAL (
          SELECT SUM(i.v) AS lat_sum
          FROM time_corr_sq_inner i
          WHERE CAST(i.t6 AS TIME(3)) = o.t3
        ) lat
        ORDER BY o.id
        """
      Then query result
        | id | sq_win_above | sq_win_below | sq_union_t0 | sq_groupby | sq_try_cast | lat_sum |
        | 1  | 3            | 3            | 140         | 10         | 10          | 30      |
        | 2  | 4            | 1            | 100         | 50         | 50          | 50      |
        | 3  | NULL         | NULL         | NULL        | NULL       | NULL        | NULL    |

    @sail-only
    @spark-4.1
    Scenario: Correlated subqueries filter on sub-nanosecond CAST to TIME(7)
      Given config spark.sql.timeType.enabled = true
      When query
        """
        WITH outer_t AS (
          SELECT 1 AS id, CAST(TIME '12:34:56.1234567' AS TIME(7)) AS t7
          UNION ALL
          SELECT 2 AS id, CAST(TIME '01:02:03.9876543' AS TIME(7)) AS t7
        ),
        inner_t AS (
          SELECT 10 AS v, TIME '12:34:56.123456789' AS t9
          UNION ALL
          SELECT 25 AS v, TIME '12:34:56.123456701' AS t9
          UNION ALL
          SELECT 40 AS v, TIME '12:34:56.123456800' AS t9
        )
        SELECT
          o.id,
          (
            SELECT SUM(i.v) FROM inner_t i
            WHERE CAST(i.t9 AS TIME(7)) = o.t7
          ) AS sum7,
          lat.lat7
        FROM outer_t o,
        LATERAL (
          SELECT COUNT(*) AS lat7 FROM inner_t i
          WHERE CAST(i.t9 AS TIME(7)) = o.t7
        ) lat
        WHERE EXISTS (
          SELECT 1 FROM inner_t i
          WHERE CAST(i.t9 AS TIME(7)) = o.t7
          HAVING COUNT(*) = 2
        )
        ORDER BY o.id
        """
      Then query result
        | id | sum7 | lat7 |
        | 1  | 35   | 2    |

    @spark-4.1
    Scenario: Correlated TIME(p) subqueries decorrelate with correlated HAVING, seeded rand, and nested subqueries
      Given variable loc_t_adv_o for temporary directory time_corr_adv_outer
      Given variable loc_t_adv_i for temporary directory time_corr_adv_inner
      Given variable loc_t_adv_a for temporary directory time_corr_adv_allow
      Given config spark.sql.timeType.enabled = true
      Given final statement
        """
        DROP TABLE IF EXISTS time_corr_adv_outer
        """
      Given final statement
        """
        DROP TABLE IF EXISTS time_corr_adv_inner
        """
      Given final statement
        """
        DROP TABLE IF EXISTS time_corr_adv_allow
        """
      Given statement template
        """
        CREATE TABLE time_corr_adv_outer (oid INT, b INT, t3 TIME(3))
        USING parquet LOCATION {{ loc_t_adv_o.sql }}
        """
      Given statement template
        """
        CREATE TABLE time_corr_adv_inner (iid INT, v INT, t6 TIME(6))
        USING parquet LOCATION {{ loc_t_adv_i.sql }}
        """
      Given statement template
        """
        CREATE TABLE time_corr_adv_allow (iid INT, k INT)
        USING parquet LOCATION {{ loc_t_adv_a.sql }}
        """
      Given statement
        """
        INSERT INTO time_corr_adv_outer VALUES
          (1, 25, CAST(TIME '12:34:56.789' AS TIME(3))),
          (2, 60, CAST(TIME '01:02:03.456' AS TIME(3))),
          (3, 5, CAST(TIME '09:09:09.999' AS TIME(3)))
        """
      Given statement
        """
        INSERT INTO time_corr_adv_inner VALUES
          (1, 10, TIME '12:34:56.789111'),
          (2, 20, TIME '12:34:56.789999'),
          (3, 50, TIME '01:02:03.456777')
        """
      Given statement
        """
        INSERT INTO time_corr_adv_allow VALUES (1, 5), (2, 15)
        """
      When query
        """
        SELECT
          o.oid,
          (
            SELECT SUM(i.v)
            FROM time_corr_adv_inner i
            WHERE CAST(i.t6 AS TIME(3)) = o.t3
            HAVING SUM(i.v) > o.b
          ) AS sq_having,
          (
            SELECT SUM(i.v)
            FROM time_corr_adv_inner i
            WHERE CAST(i.t6 AS TIME(3)) = o.t3
            GROUP BY CAST(i.t6 AS TIME(3))
            HAVING SUM(i.v) > o.b
          ) AS sq_gb_having,
          (
            SELECT COUNT(r)
            FROM (
              SELECT i.t6, rand(42) AS r
              FROM time_corr_adv_inner i
              WHERE CAST(i.t6 AS TIME(3)) = o.t3
            ) s
          ) AS sq_rand_cnt,
          lat.lat_having
        FROM time_corr_adv_outer o
        LEFT JOIN LATERAL (
          SELECT SUM(i.v) AS lat_having
          FROM time_corr_adv_inner i
          WHERE CAST(i.t6 AS TIME(3)) = o.t3
          HAVING SUM(i.v) > o.b
        ) lat ON TRUE
        ORDER BY o.oid
        """
      Then query result
        | oid | sq_having | sq_gb_having | sq_rand_cnt | lat_having |
        | 1   | 30        | 30           | 2           | 30         |
        | 2   | NULL      | NULL         | 1           | NULL       |
        | 3   | NULL      | NULL         | 0           | NULL       |
      When query
        """
        SELECT o.oid
        FROM time_corr_adv_outer o
        WHERE EXISTS (
          SELECT 1
          FROM time_corr_adv_inner i
          WHERE CAST(i.t6 AS TIME(3)) = o.t3
            AND i.iid IN (SELECT iid FROM time_corr_adv_allow)
          HAVING SUM(i.v) > o.b
        )
        ORDER BY o.oid
        """
      Then query result
        | oid |
        | 1   |
      When query
        """
        SELECT o.oid
        FROM time_corr_adv_outer o
        WHERE o.b < (
          SELECT SUM(i.v)
          FROM time_corr_adv_inner i
          WHERE CAST(i.t6 AS TIME(3)) = o.t3
            AND i.v > (SELECT MAX(a.k) FROM time_corr_adv_allow a WHERE a.iid = i.iid)
        )
        ORDER BY o.oid
        """
      Then query result
        | oid |
        | 1   |

    @sail-only
    @spark-4.1
    Scenario: Correlated LATERAL TIME(p) subquery decorrelates with seeded rand
      Given config spark.sql.timeType.enabled = true
      When query
        """
        WITH outer_t AS (
          SELECT 1 AS oid, CAST(TIME '12:34:56.789' AS TIME(3)) AS t3
          UNION ALL
          SELECT 2 AS oid, CAST(TIME '09:09:09.999' AS TIME(3)) AS t3
        ),
        inner_t AS (
          SELECT TIME '12:34:56.789111' AS t6
          UNION ALL
          SELECT TIME '12:34:56.789999' AS t6
        )
        SELECT o.oid, lat.cnt
        FROM outer_t o
        LEFT JOIN LATERAL (
          SELECT COUNT(r) AS cnt
          FROM (
            SELECT i.t6, rand(42) AS r
            FROM inner_t i
            WHERE CAST(i.t6 AS TIME(3)) = o.t3
          ) s
        ) lat ON TRUE
        ORDER BY o.oid
        """
      Then query result
        | oid | cnt |
        | 1   | 2   |
        | 2   | 0   |

    @spark-4.1
    Scenario: Correlated TIME(p) cast subqueries decorrelate across projected IN and EXISTS mark joins
      Given config spark.sql.timeType.enabled = true
      When query
        """
        WITH outer_t AS (
          SELECT * FROM VALUES
            (1, CAST(TIME '12:34:56.789' AS TIME(3))),
            (2, CAST(TIME '12:34:56.790' AS TIME(3)))
          AS t(id, t3)
        ),
        mid_t AS (
          SELECT * FROM VALUES
            (10, CAST(TIME '12:34:56.789999' AS TIME(6)), 100),
            (20, CAST(TIME '12:34:56.789111' AS TIME(6)), 50)
          AS t(k, t6, v)
        ),
        inner_t AS (
          SELECT * FROM VALUES (10) AS t(k)
        )
        SELECT
          o.id,
          (
            SELECT SUM(CASE WHEN m.k IN (SELECT i.k FROM inner_t i) THEN m.v ELSE 0 END)
            FROM mid_t m
            WHERE CAST(m.t6 AS TIME(3)) = o.t3
          ) AS mark_in_sum,
          (
            SELECT SUM(sub.val)
            FROM (
              SELECT CASE WHEN EXISTS (SELECT 1 FROM inner_t i WHERE i.k = m.k) THEN m.v ELSE 0 END AS val
              FROM mid_t m
              WHERE CAST(m.t6 AS TIME(3)) = o.t3
            ) sub
          ) AS mark_exists_sum,
          lat.lat_mark_sum
        FROM outer_t o
        LEFT JOIN LATERAL (
          SELECT SUM(CASE WHEN m.k IN (SELECT i.k FROM inner_t i) THEN m.v ELSE 0 END) AS lat_mark_sum
          FROM mid_t m
          WHERE CAST(m.t6 AS TIME(3)) = o.t3
        ) lat ON TRUE
        ORDER BY o.id
        """
      Then query result
        | id | mark_in_sum | mark_exists_sum | lat_mark_sum |
        | 1  | 100         | 100             | 100          |
        | 2  | NULL        | NULL            | NULL         |
      When query
        """
        WITH outer_t AS (
          SELECT * FROM VALUES
            (1, CAST(TIME '12:34:56.789' AS TIME(3))),
            (2, CAST(TIME '12:34:56.790' AS TIME(3)))
          AS t(id, t3)
        ),
        mid_t AS (
          SELECT * FROM VALUES
            (10, CAST(TIME '12:34:56.789999' AS TIME(6)), 100),
            (10, CAST(TIME '12:34:56.789111' AS TIME(6)), 50)
          AS t(k, t6, v)
        ),
        inner_t AS (
          SELECT * FROM VALUES (10) AS t(k)
        )
        SELECT o.id
        FROM outer_t o
        WHERE EXISTS (
          SELECT 1
          FROM mid_t m
          WHERE CAST(m.t6 AS TIME(3)) = o.t3
          HAVING SUM(CASE WHEN m.k IN (SELECT i.k FROM inner_t i) THEN m.v ELSE 0 END) > 120
        )
        ORDER BY o.id
        """
      Then query result
        | id |
        | 1  |

    @spark-4.1
    Scenario: Correlated TIME(p) cast subqueries decorrelate with non-aggregate inner scalar subqueries and volatile predicate joins
      Given config spark.sql.timeType.enabled = true
      When query
        """
        WITH outer_t AS (
          SELECT * FROM VALUES
            (1, CAST(TIME '12:34:56.789' AS TIME(3))),
            (2, CAST(TIME '12:34:56.790' AS TIME(3)))
          AS t(id, t3)
        ),
        mid_t AS (
          SELECT * FROM VALUES
            (101, 10, CAST(TIME '12:34:56.789999' AS TIME(6)), 100),
            (102, 20, CAST(TIME '12:34:56.789111' AS TIME(6)), 50)
          AS t(id, k, t6, v)
        ),
        inner_t AS (
          SELECT * FROM VALUES (101, 10, 40) AS t(m_id, k, v)
        )
        SELECT
          o.id,
          (
            SELECT SUM(m.v)
            FROM mid_t m
            WHERE CAST(m.t6 AS TIME(3)) = o.t3
              AND m.v >= COALESCE((SELECT i.v FROM inner_t i WHERE i.m_id = m.id), 0)
          ) AS det_noagg_scalar,
          (
            SELECT SUM(sub.val)
            FROM (
              SELECT CASE WHEN m.k IN (SELECT i.k FROM inner_t i WHERE rand() >= 0.0) THEN m.v ELSE 0 END AS val
              FROM mid_t m
              WHERE CAST(m.t6 AS TIME(3)) = o.t3
            ) sub
          ) AS proj_in_rand,
          (
            SELECT SUM(m.v)
            FROM mid_t m
            WHERE CAST(m.t6 AS TIME(3)) = o.t3
              AND rand() >= 0.0
          ) AS direct_rand
        FROM outer_t o
        ORDER BY o.id
        """
      Then query result
        | id | det_noagg_scalar | proj_in_rand | direct_rand |
        | 1  | 150              | 100          | 150         |
        | 2  | NULL             | NULL         | NULL        |

    @spark-4.1
    Scenario: Volatile-outer TIME(p) cast equality subquery with preserved join and duplicate outer rows
      Given config spark.sql.timeType.enabled = true
      When query
        """
        WITH outer_t AS (
          SELECT * FROM VALUES
            (1, CAST(TIME '12:34:56.789' AS TIME(3))),
            (2, CAST(TIME '12:34:56.789' AS TIME(3)))
          AS t(id, t3)
        ),
        mid_t AS (
          SELECT * FROM VALUES (101, 10, CAST(TIME '12:34:56.789999' AS TIME(6)), 100) AS t(id, k, t6, v)
        ),
        inner_t AS (
          SELECT * FROM VALUES (101, 10) AS t(m_id, k)
        )
        SELECT
          o.id,
          (
            SELECT SUM(m.v)
            FROM mid_t m
            WHERE CAST(m.t6 AS TIME(3)) = CASE WHEN rand() >= 0.0 THEN o.t3 ELSE o.t3 END
              AND EXISTS (SELECT 1 FROM inner_t i WHERE i.m_id = m.id)
          ) AS r
        FROM outer_t o
        ORDER BY o.id
        """
      Then query result
        | id | r   |
        | 1  | 100 |
        | 2  | 100 |

    @sail-only
    @spark-4.1
    Scenario: Unliftable non-equality TIME(p) cast subquery with preserved join fails cleanly without stale schema error
      Given config spark.sql.timeType.enabled = true
      When query
        """
        WITH outer_t AS (
          SELECT * FROM VALUES
            (1, CAST(TIME '12:34:56.789' AS TIME(3))),
            (2, CAST(TIME '12:34:56.789' AS TIME(3)))
          AS t(id, t3)
        ),
        mid_t AS (
          SELECT * FROM VALUES (101, 10, CAST(TIME '12:34:56.789999' AS TIME(6)), 100) AS t(id, k, t6, v)
        ),
        inner_t AS (
          SELECT * FROM VALUES (101, 10) AS t(m_id, k)
        )
        SELECT
          o.id,
          (
            SELECT SUM(m.v)
            FROM mid_t m
            WHERE CAST(m.t6 AS TIME(3)) >= CASE WHEN rand() >= 0.0 THEN o.t3 ELSE o.t3 END
              AND EXISTS (SELECT 1 FROM inner_t i WHERE i.m_id = m.id)
          ) AS r
        FROM outer_t o
        """
      Then query error Physical plan does not support logical expression ScalarSubquery

    @spark-4.1
    Scenario: Grouped and order-sensitive correlated scalar subqueries across TIME(0..9) precisions and TIMESTAMP to TIME casts
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE 'America/New_York'
        """
      When query
        """
        WITH t_in AS (
          SELECT * FROM VALUES
            (1, CAST(TIME '12:34:56.78' AS TIME(2)), CAST(TIME '12:34:56.781111' AS TIME(6)), CAST(TIME '12:34:56.780000' AS TIME(6)), TIMESTAMP '2024-07-15 02:34:56.789Z', 'a', 10),
            (2, CAST(TIME '12:34:56.78' AS TIME(2)), CAST(TIME '12:34:56.789999' AS TIME(6)), CAST(TIME '12:34:56.780000' AS TIME(6)), TIMESTAMP '2024-07-15 02:34:56.789Z', 'b', 20),
            (3, CAST(TIME '01:02:03.45' AS TIME(2)), CAST(TIME '01:02:03.450000' AS TIME(6)), CAST(TIME '01:02:03.450000' AS TIME(6)), TIMESTAMP '2024-07-15 20:00:00.123Z', 'c', 40)
          AS t(id, t2, t6_raw, t6_exact, ts, tag, v)
        ),
        t_out AS (
          SELECT * FROM VALUES
            (1, CAST(TIME '12:34:56.7800' AS TIME(4)), CAST(TIME '12:34:56.7800000' AS TIME(7)), CAST(TIME '12:34:56.78000000' AS TIME(8)), TIME '12:34:56.780000000', CAST(TIME '22:34:56.789' AS TIME(3))),
            (2, CAST(TIME '12:34:56.7801' AS TIME(4)), CAST(TIME '12:34:56.7800001' AS TIME(7)), CAST(TIME '12:34:56.78000001' AS TIME(8)), TIME '12:34:56.780000001', CAST(TIME '16:00:00.123' AS TIME(3))),
            (3, CAST(TIME '01:02:03.4500' AS TIME(4)), CAST(TIME '01:02:03.4500000' AS TIME(7)), CAST(TIME '01:02:03.45000000' AS TIME(8)), TIME '01:02:03.450000000', CAST(TIME '09:00:00.000' AS TIME(3))),
            (4, CAST(TIME '12:34:56.7800' AS TIME(4)), CAST(TIME '12:34:56.7800000' AS TIME(7)), CAST(TIME '12:34:56.78000000' AS TIME(8)), TIME '12:34:56.780000000', CAST(TIME '22:34:56.789' AS TIME(3)))
          AS t(id, t4, t7, t8, t9, t3)
        )
        SELECT
          o.id,
          (SELECT SUM(i.v) FROM t_in i WHERE i.t6_exact = o.t9 GROUP BY i.t6_exact) AS g_t6_t9,
          (SELECT SUM(i.v) FROM t_in i WHERE i.t6_exact = o.t8 GROUP BY i.t6_exact) AS g_t6_t8,
          (
            SELECT CAST(i.t2 AS STRING) || ':' || CAST(SUM(i.v) AS STRING)
            FROM t_in i
            WHERE i.t2 = o.t7
            GROUP BY i.t2
          ) AS g_t2_t7,
          (
            SELECT CAST(CAST(i.t6_raw AS TIME(2)) AS STRING) || ':' || CAST(SUM(i.v) AS STRING)
            FROM t_in i
            WHERE CAST(i.t6_raw AS TIME(2)) = o.t8
            GROUP BY CAST(i.t6_raw AS TIME(2))
          ) AS g_cast_t2_t8,
          (
            SELECT CAST(s.tm AS STRING) || ':' || CAST(SUM(s.val) AS STRING)
            FROM (SELECT t2 AS tm, v AS val FROM t_in) s
            WHERE s.tm = o.t8
            GROUP BY s.tm
          ) AS g_derived_tm,
          (
            SELECT CAST(s.t_tr AS STRING) || ':' || CAST(SUM(s.v) AS STRING)
            FROM (SELECT CAST(t6_raw AS TIME(2)) AS t_tr, v FROM t_in) s
            WHERE s.t_tr = o.t8
            GROUP BY s.t_tr
          ) AS g_derived_tr,
          (
            SELECT SUM(i.v)
            FROM t_in i
            WHERE CAST(i.t6_raw AS TIME(2)) = o.t4
            GROUP BY CAST(i.t6_raw AS TIME(2))
          ) AS g_cast_t2_t4,
          CAST((
            SELECT collect_list(s.tag)
            FROM (
              SELECT i.id, i.tag
              FROM t_in i
              WHERE CAST(i.ts AS TIME(3)) = o.t3
              ORDER BY i.id DESC
            ) s
          ) AS STRING) AS ts_to_time_ord,
          (
            SELECT SUM(i.v)
            FROM t_in i
            WHERE CAST(i.ts AS TIME(3)) = CASE WHEN rand(42) >= 0.0 THEN o.t3 ELSE o.t3 END
          ) AS ts_to_time_rand
        FROM t_out o
        ORDER BY o.id
        """
      Then query result
        | id | g_t6_t9 | g_t6_t8 | g_t2_t7        | g_cast_t2_t8   | g_derived_tm   | g_derived_tr   | g_cast_t2_t4 | ts_to_time_ord | ts_to_time_rand |
        | 1  | 30      | 30      | 12:34:56.78:30 | 12:34:56.78:30 | 12:34:56.78:30 | 12:34:56.78:30 | 30           | [b, a]         | 30              |
        | 2  | NULL    | NULL    | NULL           | NULL           | NULL           | NULL           | NULL         | [c]            | 40              |
        | 3  | 40      | 40      | 01:02:03.45:40 | 01:02:03.45:40 | 01:02:03.45:40 | 01:02:03.45:40 | 40           | []             | NULL            |
        | 4  | 30      | 30      | 12:34:56.78:30 | 12:34:56.78:30 | 12:34:56.78:30 | 12:34:56.78:30 | 30           | [b, a]         | 30              |

    @spark-4.1
    Scenario: Correlated scalar subqueries with truncating TIME(p) and TIMESTAMP to TIME(p) casts over GROUP BY columns
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE 'America/New_York'
        """
      When query
        """
        WITH t_in AS (
          SELECT * FROM VALUES
            (1, CAST(TIME '12:34:56.789111' AS TIME(6)), CAST(TIME '01:02:03.456' AS TIME(3)), TIMESTAMP '2024-07-15 12:34:56.789111', 100),
            (2, CAST(TIME '12:34:56.789999' AS TIME(6)), CAST(TIME '02:03:04.567' AS TIME(3)), TIMESTAMP '2024-07-15 12:34:56.789999', 200)
          AS t(id, t6, ret_t3, ts, v)
        ),
        mid_t AS (
          SELECT * FROM VALUES
            (1, CAST(TIME '12:34:56.789' AS TIME(3)), 150),
            (2, CAST(TIME '12:34:56.789' AS TIME(3)), 250)
          AS t(o_id, t3, min_v)
        ),
        t_out AS (
          SELECT * FROM VALUES
            (1, CAST(TIME '12:34:56.789' AS TIME(3)), 150),
            (2, CAST(TIME '12:34:56.789' AS TIME(3)), 250)
          AS t(id, t3, min_v)
        )
        SELECT
          o.id,
          CAST((
            SELECT MIN(i.ret_t3)
            FROM t_in i
            WHERE CAST(i.t6 AS TIME(3)) = o.t3
            GROUP BY i.t6
            HAVING SUM(i.v) > o.min_v
          ) AS STRING) AS ret_t3_str,
          typeof((
            SELECT MIN(i.ret_t3)
            FROM t_in i
            WHERE CAST(i.t6 AS TIME(3)) = o.t3
            GROUP BY i.t6
            HAVING SUM(i.v) > o.min_v
          )) AS ret_t3_type,
          (
            SELECT SUM(i.v)
            FROM t_in i
            WHERE CAST(i.ts AS TIME(3)) = o.t3
            GROUP BY i.ts
            HAVING SUM(i.v) > o.min_v
          ) AS ts_to_t3_having,
          (
            SELECT (
              SELECT SUM(i.v)
              FROM t_in i
              WHERE CAST(i.t6 AS TIME(3)) = m.t3
              GROUP BY i.t6
              HAVING SUM(i.v) > m.min_v
            )
            FROM mid_t m
            WHERE m.o_id = o.id
          ) AS nested_t6_to_t3
        FROM t_out o
        ORDER BY o.id
        """
      Then query result
        | id | ret_t3_str   | ret_t3_type | ts_to_t3_having | nested_t6_to_t3 |
        | 1  | 02:03:04.567 | time(3)     | 200             | 200             |
        | 2  | NULL         | time(3)     | NULL            | NULL            |
      When query
        """
        WITH t_in AS (
          SELECT * FROM VALUES
            (CAST(TIME '12:34:56.789111' AS TIME(6)), 100),
            (CAST(TIME '12:34:56.789999' AS TIME(6)), 200)
          AS t(t6, v)
        )
        SELECT
          (
            SELECT SUM(i.v)
            FROM t_in i
            WHERE CAST(i.t6 AS TIME(3)) = o.t3
            GROUP BY i.t6
            HAVING SUM(i.v) > o.min_v
          ) AS too_many
        FROM VALUES (CAST(TIME '12:34:56.789' AS TIME(3)), 50) AS o(t3, min_v)
        """
      Then query error SCALAR_SUBQUERY_TOO_MANY_ROWS
      When query
        """
        WITH t_out AS (
          SELECT * FROM VALUES
            (1, CAST(TIME '12:34:56.789' AS TIME(3))),
            (2, CAST(TIME '09:00:00.000' AS TIME(3)))
          AS t(id, t3)
        ),
        mid_grp AS (
          SELECT * FROM VALUES
            (CAST(TIME '12:34:56.789111' AS TIME(6)), 10)
          AS t(t6, w)
        ),
        mid_agg AS (
          SELECT * FROM VALUES
            (1, CAST(TIME '12:34:56.789' AS TIME(3)), 150)
          AS t(o_id, t3, min_v)
        ),
        t_in AS (
          SELECT * FROM VALUES
            (CAST(TIME '12:34:56.789111' AS TIME(6)), 100),
            (CAST(TIME '12:34:56.789999' AS TIME(6)), 200)
          AS t(t6, v)
        ),
        t_single AS (
          SELECT * FROM VALUES
            (CAST(TIME '12:34:56.789555' AS TIME(6)), 200)
          AS t(t6, v)
        )
        SELECT
          o.id,
          (
            SELECT SUM(m.w)
            FROM mid_grp m
            WHERE CAST(m.t6 AS TIME(3)) = o.t3
            GROUP BY m.t6
            HAVING COALESCE((
              SELECT SUM(i.v)
              FROM t_single i
              WHERE CAST(i.t6 AS TIME(3)) = CAST(m.t6 AS TIME(3))
              GROUP BY i.t6
              HAVING SUM(i.v) > 150
            ), 0) >= 0
          ) AS grp_t6_having_i,
          (
            SELECT (
              SELECT SUM(i.v)
              FROM t_in i
              WHERE CAST(i.t6 AS TIME(3)) = agg.max_t3
              GROUP BY i.t6
              HAVING SUM(i.v) > agg.min_v
            )
            FROM (
              SELECT MAX(m.t3) AS max_t3, MIN(m.min_v) AS min_v
              FROM mid_agg m
              WHERE m.o_id = o.id
            ) agg
            WHERE agg.max_t3 IS NOT NULL
          ) AS agg_t6_corr_having_i
        FROM t_out o
        ORDER BY o.id
        """
      Then query result
        | id | grp_t6_having_i | agg_t6_corr_having_i |
        | 1  | 10              | 200                  |
        | 2  | NULL            | NULL                 |
      When query
        """
        WITH mid_grp AS (
          SELECT * FROM VALUES
            (CAST(TIME '12:34:56.789111' AS TIME(6)), 10),
            (CAST(TIME '12:34:56.789999' AS TIME(6)), 25)
          AS t(t6, w)
        ),
        t_single AS (
          SELECT * FROM VALUES
            (CAST(TIME '12:34:56.789555' AS TIME(6)), 200)
          AS t(t6, v)
        )
        SELECT
          (
            SELECT SUM(m.w)
            FROM mid_grp m
            WHERE CAST(m.t6 AS TIME(3)) = o.t3
            GROUP BY m.t6
            HAVING COALESCE((
              SELECT SUM(i.v)
              FROM t_single i
              WHERE CAST(i.t6 AS TIME(3)) = CAST(m.t6 AS TIME(3))
              GROUP BY i.t6
              HAVING SUM(i.v) > EXTRACT(SECOND FROM m.t6)
            ), 0) >= 0
          ) AS boom_m_two_t6_groups
        FROM VALUES (CAST(TIME '12:34:56.789' AS TIME(3))) AS o(t3)
        """
      Then query error SCALAR_SUBQUERY_TOO_MANY_ROWS

  Rule: Non-nullable CASE WHEN and IF expressions preserve TIME(p) and interval nullability across set operations and containers

    @spark-4.1
    Scenario: Non-nullable CASE WHEN and IF with TIME(0..6) and qualified intervals work in UNION, DISTINCT, and STRUCT coercions
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT typeof(t) AS ty, CAST(t AS STRING) AS st
        FROM (
          SELECT CASE WHEN id = 0 THEN CAST(TIME '12:00:00.123' AS TIME(3))
                      ELSE CAST(TIME '01:02:03.000' AS TIME(3)) END AS t
          FROM RANGE(0, 2)
          UNION
          SELECT IF(id = 0, CAST(TIME '12:00:00.123' AS TIME(3)), CAST(TIME '04:05:06.000' AS TIME(3))) AS t
          FROM RANGE(0, 2)
        )
        ORDER BY st
        """
      Then query result ordered
        | ty      | st           |
        | time(3) | 01:02:03     |
        | time(3) | 04:05:06     |
        | time(3) | 12:00:00.123 |
      When query
        """
        SELECT CAST(iv AS STRING) AS s
        FROM (
          SELECT DISTINCT CASE WHEN id = 0 THEN INTERVAL '1' HOUR ELSE INTERVAL '2' HOUR END AS iv
          FROM RANGE(0, 3)
        )
        ORDER BY s
        """
      Then query result ordered
        | s                  |
        | INTERVAL '01' HOUR |
        | INTERVAL '02' HOUR |
      When query
        """
        SELECT typeof(s) AS ty, CAST(s.t AS STRING) AS st, s.n
        FROM (
          SELECT NAMED_STRUCT(
            't', CASE WHEN id = 0 THEN CAST(TIME '12:00:00.123' AS TIME(3))
                      ELSE CAST(TIME '01:02:03.000' AS TIME(3)) END,
            'n', 1
          ) AS s FROM RANGE(0, 2)
          UNION ALL
          SELECT NAMED_STRUCT(
            't', CAST(TIME '12:00:00.123' AS TIME(3)),
            'n', 2L
          ) AS s FROM RANGE(0, 1)
        )
        ORDER BY st, n
        """
      Then query result ordered
        | ty                         | st           | n |
        | struct<t:time(3),n:bigint> | 01:02:03     | 1 |
        | struct<t:time(3),n:bigint> | 12:00:00.123 | 1 |
        | struct<t:time(3),n:bigint> | 12:00:00.123 | 2 |
      When query
        """
        SELECT
          (
            SELECT COUNT(*) FROM (
              SELECT NAMED_STRUCT(
                't', CASE WHEN id = 0 THEN CAST(TIME '12:00:00.123' AS TIME(3))
                          ELSE CAST(TIME '01:02:03.000' AS TIME(3)) END,
                'n', 1
              ) AS s FROM RANGE(0, 2)
              INTERSECT
              SELECT NAMED_STRUCT('t', CAST(TIME '12:00:00.123' AS TIME(3)), 'n', 1L) AS s
              FROM RANGE(0, 1)
            )
          ) AS cnt_intersect,
          (
            SELECT COUNT(*) FROM (
              SELECT NAMED_STRUCT(
                't', CASE WHEN id = 0 THEN CAST(TIME '12:00:00.123' AS TIME(3))
                          ELSE CAST(TIME '01:02:03.000' AS TIME(3)) END,
                'n', 1
              ) AS s FROM RANGE(0, 2)
              EXCEPT
              SELECT NAMED_STRUCT('t', CAST(TIME '12:00:00.123' AS TIME(3)), 'n', 1L) AS s
              FROM RANGE(0, 1)
            )
          ) AS cnt_except,
          (
            SELECT COUNT(*)
            FROM (
              SELECT NAMED_STRUCT(
                't', IF(id = 0, CAST(TIME '12:00:00.12' AS TIME(2)), CAST(TIME '01:02:03.00' AS TIME(2))),
                'n', 1
              ) AS s FROM RANGE(0, 2)
            ) l
            JOIN (
              SELECT NAMED_STRUCT('t', TIME '12:00:00.120000', 'n', 1L) AS s
            ) r ON l.s = r.s
          ) AS cnt_join,
          (
            SELECT COUNT(*)
            FROM (
              SELECT NAMED_STRUCT(
                't', CASE WHEN id = 0 THEN CAST(TIME '12:00:00.12' AS TIME(2))
                          ELSE CAST(TIME '01:02:03.00' AS TIME(2)) END
              ) AS s FROM RANGE(0, 2)
            ) q
            WHERE q.s IN (SELECT NAMED_STRUCT('t', TIME '12:00:00.120000'))
          ) AS cnt_in_subq
        """
      Then query result
        | cnt_intersect | cnt_except | cnt_join | cnt_in_subq |
        | 1             | 1          | 1        | 1           |

    @sail-only
    @spark-4.1
    Scenario: Non-nullable CASE WHEN inside STRUCT widens across TIME(2) and TIME(7) in ARRAY, MAP, and UNPIVOT
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          typeof(arr) AS arr_ty,
          CAST(arr[0].t AS STRING) AS a0,
          CAST(arr[1].t AS STRING) AS a1,
          MAP(NAMED_STRUCT('t', TIME '12:00:00.1200000'), 'hit')[
            NAMED_STRUCT(
              't',
              CASE WHEN id = 0 THEN CAST(TIME '12:00:00.12' AS TIME(2))
                   ELSE CAST(TIME '01:02:03.00' AS TIME(2)) END
            )
          ] AS map_hit
        FROM (
          SELECT
            id,
            ARRAY(
              NAMED_STRUCT(
                't',
                CASE WHEN id = 0 THEN CAST(TIME '12:00:00.12' AS TIME(2))
                     ELSE CAST(TIME '01:02:03.00' AS TIME(2)) END
              ),
              NAMED_STRUCT('t', TIME '12:00:00.1234567')
            ) AS arr
          FROM RANGE(0, 2)
        )
        ORDER BY id
        """
      Then query result ordered
        | arr_ty                | a0          | a1               | map_hit |
        | array<struct<t:time(7)>> | 12:00:00.12 | 12:00:00.1234567 | hit     |
        | array<struct<t:time(7)>> | 01:02:03    | 12:00:00.1234567 | NULL    |
      When query
        """
        SELECT k, typeof(v) AS v_ty, CAST(v.t AS STRING) AS vt
        FROM (
          SELECT
            NAMED_STRUCT(
              't',
              CASE WHEN id = 0 THEN CAST(TIME '12:00:00.12' AS TIME(2))
                   ELSE CAST(TIME '01:02:03.00' AS TIME(2)) END
            ) AS c1,
            NAMED_STRUCT('t', TIME '04:05:06.1234567') AS c2
          FROM RANGE(0, 1)
        )
        UNPIVOT (v FOR k IN (c1, c2))
        ORDER BY k
        """
      Then query result ordered
        | k  | v_ty              | vt               |
        | c1 | struct<t:time(7)> | 12:00:00.12      |
        | c2 | struct<t:time(7)> | 04:05:06.1234567 |
