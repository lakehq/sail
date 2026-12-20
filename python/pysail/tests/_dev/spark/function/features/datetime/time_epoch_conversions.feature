# SPDX-License-Identifier: Apache-2.0

Feature: Epoch timestamp/date/time conversions and non-null current temporal functions
  Validates timestamp_seconds/millis/micros, unix_seconds/millis/micros,
  unix_date, date_from_unix_date, time_from_seconds/millis/micros, time_to_seconds/millis/micros,
  and non-null current_date / current_time / localtime / localtimestamp contracts.

  Rule: timestamp_seconds / millis / micros and unix_seconds / millis / micros / unix_date

    Scenario: Pre-1970 floorDiv unix_* and float/decimal timestamp_seconds rules
      Given config spark.sql.session.timeZone = America/Los_Angeles
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT
          unix_seconds(timestamp_micros(-1)) AS us_s,
          unix_millis(timestamp_micros(-1)) AS us_ms,
          unix_micros(timestamp_micros(-1)) AS us_us,
          timestamp_seconds(CAST('NaN' AS DOUBLE)) AS nan_ts,
          unix_micros(timestamp_seconds(1e30D)) AS sat_pos,
          unix_micros(timestamp_seconds(-1e30D)) AS sat_neg,
          unix_micros(timestamp_seconds(1.123456BD)) AS dec_exact,
          unix_date(DATE '1969-12-31') AS ud_neg,
          date_from_unix_date('-1') AS dfud_str
        """
      Then query result
        | us_s | us_ms | us_us | nan_ts | sat_pos             | sat_neg              | dec_exact | ud_neg | dfud_str   |
        | -1   | -1    | -1    | NULL   | 9223372036854775807 | -9223372036854775808 | 1123456   | -1     | 1969-12-31 |

    @spark-4.3
    Scenario: Spark 4.3 unix_seconds / millis / micros accept TIMESTAMP_NTZ on the UTC grid
      Given config spark.sql.session.timeZone = America/Los_Angeles
      When query
        """
        SELECT
          unix_seconds(TIMESTAMP_NTZ '1970-01-01 00:01:00') AS ntz_s,
          unix_millis(TIMESTAMP_NTZ '1969-12-31 23:59:59.999') AS ntz_ms,
          unix_micros(TIMESTAMP_NTZ '1969-12-31 23:59:59.999999') AS ntz_us
        """
      Then query result
        | ntz_s | ntz_ms | ntz_us |
        | 60    | -1     | -1     |

    Scenario Outline: timestamp_seconds and unix_seconds/unix_date reject invalid inputs even when ANSI is false: <case>
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT <expr>
        """
      Then query error <error>

      Examples:
        | case                               | expr                                   | error                               |
        | integer overflow                   | timestamp_seconds(9223372036854775807L) | (?i)DATETIME_OVERFLOW               |
        | decimal sub-microsecond rounding   | timestamp_seconds(1.1234567BD)         | (?i)(Rounding necessary\|Arithmetic) |
        | unix_seconds on DATE               | unix_seconds(DATE '2024-01-15')        | (?i)DATATYPE_MISMATCH               |
        | unix_date on STRING                | unix_date('2024-01-15')                | (?i)DATATYPE_MISMATCH               |

  Rule: time_from_seconds / millis / micros and time_to_seconds / millis / micros

    @spark-4.1
    Scenario: time_from_seconds preserves nanosecond precision while time_to_seconds uses ROUND_HALF_UP
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          time_from_seconds(0) AS t_min,
          time_from_seconds(14.123456BD) AS t_micros_dec,
          CAST(time_from_seconds(14.123456789BD) AS STRING) AS t_nanos_str,
          time_from_millis(86399999) AS t_ms_max,
          time_from_micros(86399999999L) AS t_us_max,
          time_to_seconds(CAST('14:30:00.123456789' AS TIME(9))) AS s_round,
          time_to_millis(TIME '14:30:00.123999') AS ms_floor,
          time_to_micros(TIME '14:30:00.123456999') AS us_floor
        """
      Then query schema
        """
        root
         |-- t_min: time(6) (nullable = true)
         |-- t_micros_dec: time(6) (nullable = true)
         |-- t_nanos_str: string (nullable = true)
         |-- t_ms_max: time(6) (nullable = true)
         |-- t_us_max: time(6) (nullable = true)
         |-- s_round: decimal(14,6) (nullable = true)
         |-- ms_floor: long (nullable = true)
         |-- us_floor: long (nullable = true)
        """
      And query result
        | t_min    | t_micros_dec    | t_nanos_str        | t_ms_max     | t_us_max        | s_round      | ms_floor | us_floor    |
        | 00:00:00 | 00:00:14.123456 | 00:00:14.123456789 | 23:59:59.999 | 23:59:59.999999 | 52200.123457 | 52200123 | 52200123456 |

    @spark-4.1
    Scenario: time_from_seconds coerces with TIME literals and preserves time(6) across interval arithmetic
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          time_from_seconds(1) = TIME '00:00:01' AS eq_time,
          CAST(time_from_seconds(1) + INTERVAL '1' SECOND AS STRING) AS added_str,
          typeof(time_from_seconds(1) + INTERVAL '1' SECOND) AS added_type,
          CAST(time_from_seconds(14.123456789BD) + INTERVAL 1 SECOND AS STRING) AS trunc_add,
          typeof(time_from_seconds(14.123456789BD) + INTERVAL 1 SECOND) AS trunc_add_type,
          CAST(time_from_seconds(14.123456789BD) - INTERVAL 1 SECOND AS STRING) AS trunc_sub,
          typeof(time_from_seconds(14.123456789BD) - INTERVAL 1 SECOND) AS trunc_sub_type
        """
      Then query result
        | eq_time | added_str | added_type | trunc_add       | trunc_add_type | trunc_sub       | trunc_sub_type |
        | true    | 00:00:02  | time(6)    | 00:00:15.123456 | time(6)        | 00:00:13.123456 | time(6)        |

    @spark-4.1
    Scenario: Cross-unit TIME comparisons work across operators and containers
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          time_from_seconds(1) = TIME '00:00:01' AS tfs_eq_t6,
          TIME '00:00:01' < TIME '00:00:01.0000001' AS t6_lt_t7,
          CAST('01:02:03' AS TIME(0)) <= CAST('01:02:03.500' AS TIME(3)) AS t0_le_t3,
          time_from_seconds(1) <=> TIME '00:00:01' AS tfs_eq_null_safe,
          time_from_seconds(1) BETWEEN TIME '00:00:00' AND TIME '00:00:02.1234567' AS tfs_between,
          named_struct('t', time_from_seconds(1)) = named_struct('t', TIME '00:00:01') AS struct_eq,
          array(time_from_seconds(1)) = array(TIME '00:00:01') AS array_eq,
          array(time_from_seconds(14.123456789BD)) = array(TIME '00:00:14.123456789') AS array_tfs_ns_eq,
          array(TIME '00:00:01') = array(TIME '00:00:01.0000000') AS array_t6_t7_eq
        FROM range(1)
        WHERE time_from_seconds(1) = TIME '00:00:01'
        """
      Then query result
        | tfs_eq_t6 | t6_lt_t7 | t0_le_t3 | tfs_eq_null_safe | tfs_between | struct_eq | array_eq | array_tfs_ns_eq | array_t6_t7_eq |
        | true      | true     | true     | true             | true        | true      | true     | true            | true           |

    @spark-4.1
    Scenario: VALUES widens mixed TIME precisions consistently
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT t6, typeof(t6) AS tp6, t8, typeof(t8) AS tp8
        FROM VALUES
          (time_from_seconds(1), TIME '00:00:01.1234567'),
          (TIME '00:00:02', TIME '00:00:01.12345678')
        AS v(t6, t8)
        ORDER BY t6
        """
      Then query schema
        """
        root
         |-- t6: time(6) (nullable = true)
         |-- tp6: string (nullable = false)
         |-- t8: time(8) (nullable = false)
         |-- tp8: string (nullable = false)
        """
      And query result
        | t6       | tp6     | t8                | tp8     |
        | 00:00:01 | time(6) | 00:00:01.1234567  | time(8) |
        | 00:00:02 | time(6) | 00:00:01.12345678 | time(8) |

    @spark-4.1
    Scenario: COALESCE, CASE, ARRAY, array_intersect, and UNION preserve widened TIME precision
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          typeof(COALESCE(time_from_seconds(1), TIME '00:00:02')) AS coal_6,
          typeof(COALESCE(TIME '00:00:01', TIME '00:00:01.1234567')) AS coal_7,
          typeof(ARRAY(time_from_seconds(1), TIME '00:00:01')) AS arr_6,
          typeof(ARRAY(TIME '00:00:01', TIME '00:00:01.1234567')) AS arr_7,
          typeof(array_intersect(array(time_from_seconds(1)), array(TIME '00:00:01'))) AS ai_6,
          typeof(array_intersect(array(TIME '00:00:01'), array(TIME '00:00:01.0000000', TIME '00:00:02.1234567'))) AS ai_7,
          typeof(CASE WHEN id = 0 THEN time_from_seconds(1) ELSE TIME '00:00:01' END) AS case_6,
          typeof(CASE WHEN id = 0 THEN TIME '00:00:01.1234567' ELSE TIME '00:00:01.12345678' END) AS case_8,
          typeof((CASE WHEN id = 0 THEN TIME '00:00:01.1234567' END) + INTERVAL 1 SECOND) AS case_iv_7
        FROM range(1)
        """
      Then query result
        | coal_6  | coal_7  | arr_6          | arr_7          | ai_6           | ai_7           | case_6  | case_8  | case_iv_7 |
        | time(6) | time(7) | array<time(6)> | array<time(7)> | array<time(6)> | array<time(7)> | time(6) | time(8) | time(7)   |

    @spark-4.1
    Scenario: UNION widens TIME precision across branches regardless of branch order
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          t,
          typeof(t) AS union_9,
          (SELECT typeof(t8) FROM (SELECT TIME '00:00:01.12345678' AS t8 UNION ALL SELECT TIME '00:00:01.1234567' AS t8) LIMIT 1) AS union_8,
          (SELECT typeof(t6) FROM (SELECT time_from_seconds(1) AS t6 UNION SELECT TIME '00:00:01' AS t6) LIMIT 1) AS union_6
        FROM (
          SELECT time_from_seconds(14.123456789BD) AS t
          UNION
          SELECT TIME '00:00:14.123456789' AS t
        )
        """
      Then query schema
        """
        root
         |-- t: time(9) (nullable = true)
         |-- union_9: string (nullable = false)
         |-- union_8: string (nullable = true)
         |-- union_6: string (nullable = true)
        """
      And query result
        | t                  | union_9 | union_8 | union_6 |
        | 00:00:14.123456789 | time(9) | time(8) | time(6) |

    @spark-4.1
    Scenario: Post-coercion output schema preserves widened TIME precision and array_intersect nullability
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT
          COALESCE(time_from_seconds(1), TIME '00:00:02') AS coal_6,
          COALESCE(TIME '00:00:01', TIME '00:00:01.1234567') AS coal_7,
          ARRAY(time_from_seconds(1), TIME '00:00:01') AS arr_6,
          CASE WHEN id = 0 THEN TIME '00:00:01.1234567' ELSE TIME '00:00:01.12345678' END AS case_8,
          array_intersect(array(time_from_seconds(1)), array(TIME '00:00:01')) AS ai_time_6,
          array_intersect(
            array(DATE '2024-01-01'),
            array(TIMESTAMP_NTZ '2024-01-01 00:00:00', CAST(NULL AS TIMESTAMP_NTZ))
          ) AS ai_date_ntz
        FROM range(1)
        """
      Then query schema
        """
        root
         |-- coal_6: time(6) (nullable = false)
         |-- coal_7: time(7) (nullable = false)
         |-- arr_6: array (nullable = false)
         |    |-- element: time(6) (containsNull = true)
         |-- case_8: time(8) (nullable = false)
         |-- ai_time_6: array (nullable = false)
         |    |-- element: time(6) (containsNull = false)
         |-- ai_date_ntz: array (nullable = false)
         |    |-- element: timestamp_ntz (containsNull = false)
        """
      And query result
        | coal_6   | coal_7   | arr_6                | case_8           | ai_time_6  | ai_date_ntz           |
        | 00:00:01 | 00:00:01 | [00:00:01, 00:00:01] | 00:00:01.1234567 | [00:00:01] | [2024-01-01 00:00:00] |

    @spark-4.1
    Scenario: ArraySignature functions coerce cross-unit and mixed-precision TIME operands
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          array_contains(array(TIME '00:00:01'), TIME '00:00:01.0000000') AS has_6_7,
          array_contains(array(time_from_seconds(14.123456789BD)), TIME '00:00:14.123456') AS has_tfs_6,
          array_contains(array(time_from_seconds(14.123456789BD)), TIME '00:00:14.123456789') AS has_tfs_9,
          array_remove(array(TIME '00:00:01', TIME '00:00:02'), TIME '00:00:01.0000000') AS rem_6_7,
          typeof(array_remove(array(TIME '00:00:01', TIME '00:00:02'), TIME '00:00:01.0000000')) AS rem_tp,
          array_sort(array_union(array(TIME '00:00:01'), array(TIME '00:00:02.1234567'))) AS union_6_7,
          typeof(array_union(array(TIME '00:00:01'), array(TIME '00:00:02.1234567'))) AS union_tp,
          array_except(array(TIME '00:00:01', TIME '00:00:02'), array(TIME '00:00:01.0000000')) AS exc_6_7,
          typeof(array_except(array(TIME '00:00:01', TIME '00:00:02'), array(TIME '00:00:01.0000000'))) AS exc_tp,
          array_append(array(TIME '00:00:01'), TIME '00:00:02.1234567') AS app_6_7,
          typeof(array_append(array(TIME '00:00:01'), TIME '00:00:02.1234567')) AS app_tp,
          array_prepend(array(TIME '00:00:01'), TIME '00:00:02.1234567') AS pre_6_7,
          typeof(array_prepend(array(TIME '00:00:01'), TIME '00:00:02.1234567')) AS pre_tp,
          map_contains_key(map(TIME '00:00:01', 'a'), TIME '00:00:01.0000000') AS mck_6_7,
          map_contains_key(map(time_from_seconds(14.123456789BD), 'a'), TIME '00:00:14.123456') AS mck_tfs_6,
          map_contains_key(map(time_from_seconds(14.123456789BD), 'a'), TIME '00:00:14.123456789') AS mck_tfs_9
        """
      Then query result
        | has_6_7 | has_tfs_6 | has_tfs_9 | rem_6_7    | rem_tp         | union_6_7                      | union_tp       | exc_6_7    | exc_tp         | app_6_7                        | app_tp         | pre_6_7                        | pre_tp         | mck_6_7 | mck_tfs_6 | mck_tfs_9 |
        | true    | false     | true      | [00:00:02] | array<time(7)> | [00:00:01, 00:00:02.1234567]   | array<time(7)> | [00:00:02] | array<time(7)> | [00:00:01, 00:00:02.1234567]   | array<time(7)> | [00:00:02.1234567, 00:00:01]   | array<time(7)> | true    | false     | true      |

    @spark-4.1
    Scenario: GREATEST, LEAST, NULLIF, COALESCE with NULL column, and map preserve widened TIME precision
      Given config spark.sql.timeType.enabled = true
      When query
        """
        WITH s AS (SELECT NULL AS n)
        SELECT
          GREATEST(time_from_seconds(14.123456789BD), TIME '00:00:14.123456') AS gr_tfs,
          typeof(GREATEST(time_from_seconds(14.123456789BD), TIME '00:00:14.123456')) AS gr_tfs_tp,
          GREATEST(TIME '00:00:01', TIME '00:00:01.1234567') AS gr_7,
          typeof(GREATEST(TIME '00:00:01', TIME '00:00:01.1234567')) AS gr_7_tp,
          LEAST(TIME '00:00:01.1234567', TIME '00:00:01.12345678') AS ls_8,
          typeof(LEAST(TIME '00:00:01.1234567', TIME '00:00:01.12345678')) AS ls_8_tp,
          NULLIF(TIME '00:00:01.1234567', TIME '00:00:01.12345678') AS ni_7,
          typeof(NULLIF(TIME '00:00:01.1234567', TIME '00:00:01.12345678')) AS ni_7_tp,
          NULLIF(TIME '00:00:01.12345678', TIME '00:00:01.1234567') AS ni_8,
          typeof(NULLIF(TIME '00:00:01.12345678', TIME '00:00:01.1234567')) AS ni_8_tp,
          NULLIF(time_from_seconds(14.123456789BD), NULL) AS ni_tfs,
          typeof(NULLIF(time_from_seconds(14.123456789BD), NULL)) AS ni_tfs_tp,
          NULLIF(TIME '00:00:01', TIME '00:00:01.0000000') AS ni_eq,
          typeof(NULLIF(TIME '00:00:01', TIME '00:00:01.0000000')) AS ni_eq_tp,
          COALESCE(n, TIME '00:00:01.1234567') AS coal_n_7,
          typeof(COALESCE(n, TIME '00:00:01.1234567')) AS coal_n_7_tp,
          COALESCE(n, time_from_seconds(14.123456789BD)) AS coal_n_tfs,
          typeof(COALESCE(n, time_from_seconds(14.123456789BD))) AS coal_n_tfs_tp,
          typeof(map(time_from_seconds(14.123456789BD), 'a', TIME '00:00:02', 'b')) AS map_tp,
          size(map(time_from_seconds(14.123456789BD), 'a', TIME '00:00:02', 'b')) AS map_sz
        FROM s
        """
      Then query result
        | gr_tfs             | gr_tfs_tp | gr_7             | gr_7_tp | ls_8             | ls_8_tp | ni_7             | ni_7_tp | ni_8              | ni_8_tp | ni_tfs             | ni_tfs_tp | ni_eq | ni_eq_tp | coal_n_7         | coal_n_7_tp | coal_n_tfs         | coal_n_tfs_tp | map_tp              | map_sz |
        | 00:00:14.123456789 | time(6)   | 00:00:01.1234567 | time(7) | 00:00:01.1234567 | time(8) | 00:00:01.1234567 | time(7) | 00:00:01.12345678 | time(8) | 00:00:14.123456789 | time(6)   | NULL  | time(6)  | 00:00:01.1234567 | time(7)     | 00:00:14.123456789 | time(6)       | map<time(6),string> | 2      |

    @spark-4.1
    @sail-only
    Scenario: Reordered-struct array_intersect preserves widened TIME precision by field name
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          array_intersect(
            array(named_struct('a', TIME '00:00:01', 'b', 1)),
            array(named_struct('b', 1L, 'a', TIME '00:00:01.0000000'))
          ) AS ai_reordered,
          typeof(array_intersect(
            array(named_struct('a', TIME '00:00:01', 'b', 1)),
            array(named_struct('b', 1L, 'a', TIME '00:00:01.0000000'))
          )) AS ai_reordered_tp
        """
      Then query result
        | ai_reordered      | ai_reordered_tp                 |
        | [{00:00:01, 1}]   | array<struct<a:time(7),b:bigint>> |

    @spark-4.1
    Scenario Outline: time_from_* raises DATETIME_FIELD_OUT_OF_BOUNDS even when ANSI is false: <case>
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT <expr>
        """
      Then query error (?i)DATETIME_FIELD_OUT_OF_BOUNDS

      Examples:
        | case                            | expr                                                 |
        | negative seconds                | time_from_seconds(-1)                                |
        | seconds == 86400                | time_from_seconds(86400)                             |
        | NaN seconds                     | time_from_seconds(CAST('NaN' AS DOUBLE))             |
        | sub-nanosecond decimal digits   | time_from_seconds(CAST(1.1234567891 AS DECIMAL(12,10))) |
        | millis == 86400000              | time_from_millis(86400000)                           |
        | negative micros                 | time_from_micros(-1)                                 |

  Rule: Non-null schema contract for current_date, curdate, current_time, localtime, and localtimestamp

    @spark-4.1
    Scenario: Current temporal functions emit non-null literal types
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          current_date() AS cd,
          curdate() AS cur,
          current_timestamp() AS cts,
          localtimestamp() AS lts,
          current_time() AS ct6,
          current_time(0) AS ct0,
          current_time(9) AS ct9,
          localtime AS lt
        FROM range(0)
        """
      Then query schema
        """
        root
         |-- cd: date (nullable = false)
         |-- cur: date (nullable = false)
         |-- cts: timestamp (nullable = false)
         |-- lts: timestamp_ntz (nullable = false)
         |-- ct6: time(6) (nullable = false)
         |-- ct0: time(0) (nullable = false)
         |-- ct9: time(9) (nullable = false)
         |-- lt: time(6) (nullable = false)
        """
