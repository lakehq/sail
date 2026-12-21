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
    Scenario: time_from_seconds returns TIME(6) while time_to_seconds uses ROUND_HALF_UP
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          time_from_seconds(0) AS t_min,
          time_from_seconds(14.123456BD) AS t_micros_dec,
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
         |-- t_ms_max: time(6) (nullable = true)
         |-- t_us_max: time(6) (nullable = true)
         |-- s_round: decimal(14,6) (nullable = true)
         |-- ms_floor: long (nullable = true)
         |-- us_floor: long (nullable = true)
        """
      And query result
        | t_min    | t_micros_dec    | t_ms_max     | t_us_max        | s_round      | ms_floor | us_floor    |
        | 00:00:00 | 00:00:14.123456 | 23:59:59.999 | 23:59:59.999999 | 52200.123457 | 52200123 | 52200123456 |

    @spark-4.1
    @sail-only
    Scenario: time_from_seconds truncates sub-microsecond inputs to canonical TIME(6)
      Given config spark.sql.timeType.enabled = true
      When query
        """
        WITH s AS (SELECT NULL AS n)
        SELECT
          CAST(time_from_seconds(14.123456789BD) AS STRING) AS t_trunc_str,
          typeof(time_from_seconds(14.123456789BD)) AS t_trunc_tp,
          array(time_from_seconds(14.123456789BD)) = array(TIME '00:00:14.123456') AS arr_eq_6,
          array(time_from_seconds(14.123456789BD)) = array(TIME '00:00:14.123456789') AS arr_eq_9,
          array_contains(array(time_from_seconds(14.123456789BD)), TIME '00:00:14.123456') AS has_6,
          array_contains(array(time_from_seconds(14.123456789BD)), TIME '00:00:14.123456789') AS has_9,
          map_contains_key(map(time_from_seconds(14.123456789BD), 'a'), TIME '00:00:14.123456') AS mck_6,
          map_contains_key(map(time_from_seconds(14.123456789BD), 'a'), TIME '00:00:14.123456789') AS mck_9,
          GREATEST(time_from_seconds(14.123456789BD), TIME '00:00:14.123456') AS gr_tfs,
          typeof(GREATEST(time_from_seconds(14.123456789BD), TIME '00:00:14.123456')) AS gr_tfs_tp,
          NULLIF(time_from_seconds(14.123456789BD), NULL) AS ni_tfs,
          typeof(NULLIF(time_from_seconds(14.123456789BD), NULL)) AS ni_tfs_tp,
          COALESCE(n, time_from_seconds(14.123456789BD)) AS coal_n_tfs,
          typeof(COALESCE(n, time_from_seconds(14.123456789BD))) AS coal_n_tfs_tp,
          typeof(map(time_from_seconds(14.123456789BD), 'a', TIME '00:00:02', 'b')) AS map_tp,
          size(map(time_from_seconds(14.123456789BD), 'a', TIME '00:00:02', 'b')) AS map_sz
        FROM s
        """
      Then query result
        | t_trunc_str     | t_trunc_tp | arr_eq_6 | arr_eq_9 | has_6 | has_9 | mck_6 | mck_9 | gr_tfs          | gr_tfs_tp | ni_tfs          | ni_tfs_tp | coal_n_tfs      | coal_n_tfs_tp | map_tp              | map_sz |
        | 00:00:14.123456 | time(6)    | true     | false    | true  | false | true  | false | 00:00:14.123456 | time(6)   | 00:00:14.123456 | time(6)   | 00:00:14.123456 | time(6)       | map<time(6),string> | 2      |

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
          array(time_from_seconds(14.123456BD)) = array(TIME '00:00:14.123456000') AS array_tfs_ns_eq,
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
          SELECT time_from_seconds(14.123456BD) AS t
          UNION
          SELECT TIME '00:00:14.123456000' AS t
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
        | t               | union_9 | union_8 | union_6 |
        | 00:00:14.123456 | time(9) | time(8) | time(6) |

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
          array_contains(array(time_from_seconds(14.123456BD)), TIME '00:00:14.123456000') AS has_tfs_9,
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
          map_contains_key(map(time_from_seconds(14.123456BD), 'a'), TIME '00:00:14.123456000') AS mck_tfs_9
        """
      Then query result
        | has_6_7 | has_tfs_9 | rem_6_7    | rem_tp         | union_6_7                    | union_tp       | exc_6_7    | exc_tp         | app_6_7                      | app_tp         | pre_6_7                      | pre_tp         | mck_6_7 | mck_tfs_9 |
        | true    | true      | [00:00:02] | array<time(7)> | [00:00:01, 00:00:02.1234567] | array<time(7)> | [00:00:02] | array<time(7)> | [00:00:01, 00:00:02.1234567] | array<time(7)> | [00:00:02.1234567, 00:00:01] | array<time(7)> | true    | true      |

    @spark-4.1
    Scenario: GREATEST, LEAST, NULLIF, COALESCE with NULL column, and map preserve widened TIME precision
      Given config spark.sql.timeType.enabled = true
      When query
        """
        WITH s AS (SELECT NULL AS n)
        SELECT
          GREATEST(time_from_seconds(14.123456BD), TIME '00:00:14.123456') AS gr_tfs,
          typeof(GREATEST(time_from_seconds(14.123456BD), TIME '00:00:14.123456')) AS gr_tfs_tp,
          GREATEST(TIME '00:00:01', TIME '00:00:01.1234567') AS gr_7,
          typeof(GREATEST(TIME '00:00:01', TIME '00:00:01.1234567')) AS gr_7_tp,
          LEAST(TIME '00:00:01.1234567', TIME '00:00:01.12345678') AS ls_8,
          typeof(LEAST(TIME '00:00:01.1234567', TIME '00:00:01.12345678')) AS ls_8_tp,
          NULLIF(TIME '00:00:01.1234567', TIME '00:00:01.12345678') AS ni_7,
          typeof(NULLIF(TIME '00:00:01.1234567', TIME '00:00:01.12345678')) AS ni_7_tp,
          NULLIF(TIME '00:00:01.12345678', TIME '00:00:01.1234567') AS ni_8,
          typeof(NULLIF(TIME '00:00:01.12345678', TIME '00:00:01.1234567')) AS ni_8_tp,
          NULLIF(time_from_seconds(14.123456BD), NULL) AS ni_tfs,
          typeof(NULLIF(time_from_seconds(14.123456BD), NULL)) AS ni_tfs_tp,
          NULLIF(TIME '00:00:01', TIME '00:00:01.0000000') AS ni_eq,
          typeof(NULLIF(TIME '00:00:01', TIME '00:00:01.0000000')) AS ni_eq_tp,
          COALESCE(n, TIME '00:00:01.1234567') AS coal_n_7,
          typeof(COALESCE(n, TIME '00:00:01.1234567')) AS coal_n_7_tp,
          COALESCE(n, time_from_seconds(14.123456BD)) AS coal_n_tfs,
          typeof(COALESCE(n, time_from_seconds(14.123456BD))) AS coal_n_tfs_tp,
          typeof(map(time_from_seconds(14.123456BD), 'a', TIME '00:00:02', 'b')) AS map_tp,
          size(map(time_from_seconds(14.123456BD), 'a', TIME '00:00:02', 'b')) AS map_sz
        FROM s
        """
      Then query result
        | gr_tfs          | gr_tfs_tp | gr_7             | gr_7_tp | ls_8             | ls_8_tp | ni_7             | ni_7_tp | ni_8              | ni_8_tp | ni_tfs          | ni_tfs_tp | ni_eq | ni_eq_tp | coal_n_7         | coal_n_7_tp | coal_n_tfs      | coal_n_tfs_tp | map_tp              | map_sz |
        | 00:00:14.123456 | time(6)   | 00:00:01.1234567 | time(7) | 00:00:01.1234567 | time(8) | 00:00:01.1234567 | time(7) | 00:00:01.12345678 | time(8) | 00:00:14.123456 | time(6)   | NULL  | time(6)  | 00:00:01.1234567 | time(7)     | 00:00:14.123456 | time(6)       | map<time(6),string> | 2      |

    @spark-4.1
    Scenario: map_concat, map_keys, array_insert, array_repeat, flatten, array_prepend, array_union, and array_except preserve TIME precision
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          typeof(map_concat(map(TIME '00:00:01', 'a'), map(TIME '00:00:02.1234567', 'b'))) AS mc_key_tp,
          size(map_concat(map(TIME '00:00:01', 'a'), map(TIME '00:00:02.1234567', 'b'))) AS mc_key_sz,
          typeof(map_concat(map('a', TIME '00:00:01'), map('b', TIME '00:00:02.1234567'))) AS mc_val_tp,
          typeof(map_concat(map(TIME '00:00:01', 'a'), map(time_from_seconds(1.5D), 'b'))) AS mc_tfs_tp,
          typeof(map_concat(map('a', CAST(NULL AS VOID)), map('b', TIME '00:00:01.1234567'))) AS mc_null_val_tp,
          map_keys(map(TIME '00:00:01.1234567', 1)) AS mk_val,
          typeof(map_keys(map(TIME '00:00:01.1234567', 1))) AS mk_tp,
          array_insert(array(TIME '00:00:01'), 1, TIME '00:00:02.1234567') AS ins_1,
          typeof(array_insert(array(TIME '00:00:01'), 1, TIME '00:00:02.1234567')) AS ins_1_tp,
          array_insert(array(TIME '00:00:01'), 2, TIME '00:00:02.1234567') AS ins_2,
          typeof(array_insert(array(TIME '00:00:01'), 2, TIME '00:00:02.1234567')) AS ins_2_tp,
          array_repeat(TIME '00:00:01.1234567', 2) AS rep_val,
          typeof(array_repeat(TIME '00:00:01.1234567', 2)) AS rep_tp,
          flatten(array(array(TIME '00:00:01.1234567'))) AS flat_val,
          typeof(flatten(array(array(TIME '00:00:01.1234567')))) AS flat_tp,
          array_prepend(NULL, TIME '00:00:01.1234567') AS pre_null,
          typeof(array_prepend(NULL, TIME '00:00:01.1234567')) AS pre_null_tp,
          typeof(array_union(array(NULL), array(TIME '00:00:01.1234567'))) AS union_null_tp,
          array_except(array(time_from_seconds(1), time_from_seconds(2)), array(TIME '00:00:01.0000000')) AS exc_tfs,
          typeof(array_except(array(time_from_seconds(1), time_from_seconds(2)), array(TIME '00:00:01.0000000'))) AS exc_tfs_tp
        """
      Then query result
        | mc_key_tp           | mc_key_sz | mc_val_tp           | mc_tfs_tp           | mc_null_val_tp      | mk_val             | mk_tp          | ins_1                        | ins_1_tp       | ins_2                        | ins_2_tp       | rep_val                              | rep_tp         | flat_val           | flat_tp        | pre_null | pre_null_tp    | union_null_tp  | exc_tfs    | exc_tfs_tp     |
        | map<time(7),string> | 2         | map<string,time(7)> | map<time(6),string> | map<string,time(7)> | [00:00:01.1234567] | array<time(7)> | [00:00:02.1234567, 00:00:01] | array<time(7)> | [00:00:01, 00:00:02.1234567] | array<time(7)> | [00:00:01.1234567, 00:00:01.1234567] | array<time(7)> | [00:00:01.1234567] | array<time(7)> | NULL     | array<time(7)> | array<time(7)> | [00:00:02] | array<time(7)> |

    @spark-4.1
    Scenario: Higher-order aggregate and transform, volatile nested NULLIF, mixed COALESCE typeof, and nullable CASE TIME
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          aggregate(array(time_from_seconds(1.5D)), TIME '00:00:00', (acc, x) -> greatest(acc, x)) AS agg_t,
          typeof(aggregate(array(time_from_seconds(1.5D)), TIME '00:00:00', (acc, x) -> greatest(acc, x))) AS agg_tp,
          transform(array(time_from_seconds(1.5D)), x -> x) AS tr_t,
          typeof(transform(array(time_from_seconds(1.5D)), x -> x)) AS tr_tp,
          NULLIF(
            CASE WHEN rand() >= 0 THEN array(TIME '00:00:01.1234567') ELSE array(TIME '00:00:02.1234567') END,
            array(TIME '00:00:01.12345678')
          ) AS ni_vol,
          typeof(NULLIF(
            CASE WHEN rand() >= 0 THEN array(TIME '00:00:01.1234567') ELSE array(TIME '00:00:02.1234567') END,
            array(TIME '00:00:01.12345678')
          )) AS ni_vol_tp,
          typeof(COALESCE(DATE '2024-01-01', TIMESTAMP '2024-01-02 00:00:00')) AS coal_dt_ts_tp,
          typeof(COALESCE(array(TIME '00:00:01'), array(TIME '00:00:01.1234567'))) AS coal_arr_tp
        """
      Then query result
        | agg_t      | agg_tp  | tr_t         | tr_tp          | ni_vol             | ni_vol_tp      | coal_dt_ts_tp | coal_arr_tp    |
        | 00:00:01.5 | time(6) | [00:00:01.5] | array<time(6)> | [00:00:01.1234567] | array<time(7)> | timestamp     | array<time(7)> |

    @spark-4.1
    Scenario: Nullable CASE branch with TIME(7) preserves precision and nullability
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          id,
          CASE WHEN id = 0 THEN TIME '14:30:45.1234567' ELSE NULL END AS t,
          typeof(CASE WHEN id = 0 THEN TIME '14:30:45.1234567' ELSE NULL END) AS tp
        FROM range(2)
        ORDER BY id
        """
      Then query schema
        """
        root
         |-- id: long (nullable = false)
         |-- t: time(7) (nullable = true)
         |-- tp: string (nullable = false)
        """
      And query result
        | id | t                | tp      |
        | 0  | 14:30:45.1234567 | time(7) |
        | 1  | NULL             | time(7) |

    @spark-4.1
    Scenario: Multi-column IN subquery and CTE nested comparisons work across cross-unit TIME types
      Given config spark.sql.timeType.enabled = true
      When query
        """
        WITH
          cte_arr AS (
            SELECT
              id,
              array(CASE WHEN 1 = 1 THEN TIME '00:00:01.1234567' END) AS a,
              array(TIME '00:00:01') AS b
            FROM range(2)
          ),
          l_scalar AS (SELECT id, TIME '00:00:01.0000000' AS t FROM range(2)),
          r_scalar AS (SELECT 0L AS id, TIME '00:00:01' AS t),
          l_arr AS (SELECT id, array(CASE WHEN 1 = 1 THEN TIME '00:00:01.0000000' END) AS a FROM range(2)),
          r_arr AS (SELECT 0L AS id, array(TIME '00:00:01') AS a),
          l_struct AS (SELECT id, named_struct('t', TIME '00:00:01.0000000') AS s FROM range(2)),
          r_struct AS (SELECT 0L AS id, named_struct('t', TIME '00:00:01') AS s)
        SELECT
          (SELECT count(*) FROM cte_arr WHERE a > b AND a != b) AS cte_gt_cnt,
          (SELECT count(*) FROM cte_arr WHERE a IN (b)) AS cte_in_cnt,
          (SELECT count(*) FROM l_arr WHERE a IN (SELECT a FROM r_arr)) AS single_in_cnt,
          (SELECT count(*) FROM l_scalar WHERE (id, t) IN (SELECT id, t FROM r_scalar)) AS mc_scalar_cnt,
          (SELECT count(*) FROM l_arr WHERE (id, a) IN (SELECT id, a FROM r_arr)) AS mc_arr_cnt,
          (SELECT count(*) FROM l_struct WHERE (id, s) IN (SELECT id, s FROM r_struct)) AS mc_struct_cnt
        """
      Then query result
        | cte_gt_cnt | cte_in_cnt | single_in_cnt | mc_scalar_cnt | mc_arr_cnt | mc_struct_cnt |
        | 2          | 0          | 2             | 1             | 1          | 1             |

    @spark-4.1
    @sail-only
    Scenario: Reordered structs with TIME and TIMESTAMP match fields by name across ARRAY, MAP, VALUES, and array_intersect
      Given config spark.sql.timeType.enabled = true
      When query
        """
        WITH v_reordered AS (
          SELECT col1
          FROM VALUES
            (named_struct('a', TIME '00:00:01', 'b', '05:00:00')),
            (named_struct('b', '06:00:00', 'a', TIME '00:00:02.1234567'))
        )
        SELECT
          CAST(array(
            named_struct('a', TIME '00:00:01', 'b', '05:00:00'),
            named_struct('b', '06:00:00', 'a', TIME '00:00:02.1234567')
          ) AS STRING) AS arr_time_str,
          CAST(array(
            named_struct('a', TIMESTAMP '2024-01-15 10:00:00', 'b', '2024-01-16 11:00:00'),
            named_struct('b', '2024-01-17 12:00:00', 'a', TIMESTAMP '2024-01-18 13:00:00')
          ) AS STRING) AS arr_ts_str,
          CAST(array(
            named_struct('a', TIME '00:00:01', 'b', 'hello'),
            named_struct('b', 'world', 'a', TIME '00:00:02.1234567')
          ) AS STRING) AS arr_time_word,
          CAST(map(
            1, named_struct('a', TIME '00:00:01', 'b', 'hello'),
            2, named_struct('b', 'world', 'a', TIME '00:00:02.1234567')
          )[2] AS STRING) AS map_val_2,
          (SELECT CAST(array_sort(collect_list(col1)) AS STRING) FROM v_reordered) AS values_str,
          CAST(array_intersect(
            array(named_struct('a', TIME '00:00:01', 'b', 'hello')),
            array(named_struct('b', 'hello', 'a', TIME '00:00:01.0000000'))
          ) AS STRING) AS ai_str,
          CAST(array(
            named_struct('a', TIME '00:00:01', 'b', 1, 'c', TIME '00:00:02.12345678'),
            named_struct('c', TIME '00:00:03', 'a', TIME '00:00:04.1234567', 'b', 2L)
          ) AS STRING) AS arr_3field,
          CAST(array(
            named_struct('x', named_struct('a', TIME '00:00:01', 'b', 1), 'y', 'hi'),
            named_struct('y', 'lo', 'x', named_struct('b', 2L, 'a', TIME '00:00:02.1234567'))
          ) AS STRING) AS arr_nested,
          typeof(map_concat(map(CAST(NULL AS VOID), 'a'), map(TIME '00:00:01.1234567', 'b'))) AS mc_null_key_tp
        """
      Then query result
        | arr_time_str                                     | arr_ts_str                                                                 | arr_time_word                                | map_val_2                 | values_str                                       | ai_str                | arr_3field                                                     | arr_nested                                           | mc_null_key_tp      |
        | [{00:00:01, 05:00:00}, {00:00:02.1234567, 06:00:00}] | [{2024-01-15 10:00:00, 2024-01-16 11:00:00}, {2024-01-18 13:00:00, 2024-01-17 12:00:00}] | [{00:00:01, hello}, {00:00:02.1234567, world}] | {00:00:02.1234567, world} | [{00:00:01, 05:00:00}, {00:00:02.1234567, 06:00:00}] | [{00:00:01, hello}]   | [{00:00:01, 1, 00:00:02.12345678}, {00:00:04.1234567, 2, 00:00:03}] | [{{00:00:01, 1}, hi}, {{00:00:02.1234567, 2}, lo}]   | map<time(7),string> |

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
    @sail-only
    Scenario: Reordered same-positional-type structs preserve widened TIME precision across ARRAY, concat, GREATEST, and array_intersect
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          typeof(array(
            named_struct('a', TIME '00:00:01.1234567', 'b', TIME '00:00:02'),
            named_struct('b', TIME '00:00:03.12345678', 'a', TIME '00:00:04')
          )) AS arr_tp,
          CAST(array(
            named_struct('a', TIME '00:00:01.1234567', 'b', TIME '00:00:02'),
            named_struct('b', TIME '00:00:03.12345678', 'a', TIME '00:00:04')
          ) AS STRING) AS arr_str,
          typeof(concat(
            array(named_struct('a', TIME '00:00:01.1234567', 'b', TIME '00:00:02')),
            array(named_struct('b', TIME '00:00:03.12345678', 'a', TIME '00:00:04'))
          )) AS concat_tp,
          CAST(concat(
            array(named_struct('a', TIME '00:00:01.1234567', 'b', TIME '00:00:02')),
            array(named_struct('b', TIME '00:00:03.12345678', 'a', TIME '00:00:04'))
          ) AS STRING) AS concat_str,
          typeof(greatest(
            named_struct('a', TIME '00:00:01.1234567', 'b', TIME '00:00:02'),
            named_struct('b', TIME '00:00:03.12345678', 'a', TIME '00:00:04')
          )) AS gr_tp,
          CAST(greatest(
            named_struct('a', TIME '00:00:01.1234567', 'b', TIME '00:00:02'),
            named_struct('b', TIME '00:00:03.12345678', 'a', TIME '00:00:04')
          ) AS STRING) AS gr_str,
          typeof(array_intersect(
            array(named_struct('a', TIME '00:00:01.0000000', 'b', TIME '00:00:02')),
            array(named_struct('b', TIME '00:00:02.00000000', 'a', TIME '00:00:01'))
          )) AS ai_tp,
          CAST(array_intersect(
            array(named_struct('a', TIME '00:00:01.0000000', 'b', TIME '00:00:02')),
            array(named_struct('b', TIME '00:00:02.00000000', 'a', TIME '00:00:01'))
          ) AS STRING) AS ai_str
        """
      Then query result
        | arr_tp                            | arr_str                                                  | concat_tp                         | concat_str                                               | gr_tp                     | gr_str                       | ai_tp                             | ai_str               |
        | array<struct<a:time(7),b:time(8)>> | [{00:00:01.1234567, 00:00:02}, {00:00:04, 00:00:03.12345678}] | array<struct<a:time(7),b:time(8)>> | [{00:00:01.1234567, 00:00:02}, {00:00:04, 00:00:03.12345678}] | struct<a:time(7),b:time(8)> | {00:00:04, 00:00:03.12345678} | array<struct<a:time(7),b:time(8)>> | [{00:00:01, 00:00:02}] |

    @spark-4.1
    @sail-only
    Scenario: Reordered same-positional-type structs preserve widened TIME precision across UNION ALL, VALUES, and CASE
      Given config spark.sql.timeType.enabled = true
      When query
        """
        WITH
          u AS (
            SELECT 0 AS ord, named_struct('a', TIME '00:00:01.1234567', 'b', TIME '00:00:02') AS s
            UNION ALL
            SELECT 1 AS ord, named_struct('b', TIME '00:00:03.12345678', 'a', TIME '00:00:04') AS s
          ),
          v AS (
            SELECT ord, s
            FROM VALUES
              (0, named_struct('a', TIME '00:00:01.1234567', 'b', TIME '00:00:02')),
              (1, named_struct('b', TIME '00:00:03.12345678', 'a', TIME '00:00:04')) AS t(ord, s)
          ),
          c AS (
            SELECT
              CAST(id AS INT) AS ord,
              CASE WHEN id = 0
                THEN named_struct('a', TIME '00:00:01.1234567', 'b', TIME '00:00:02')
                ELSE named_struct('b', TIME '00:00:03.12345678', 'a', TIME '00:00:04')
              END AS s
            FROM range(2)
          )
        SELECT
          u.ord,
          typeof(u.s) AS u_tp,
          CAST(u.s AS STRING) AS u_str,
          typeof(v.s) AS v_tp,
          CAST(v.s AS STRING) AS v_str,
          typeof(c.s) AS c_tp,
          CAST(c.s AS STRING) AS c_str
        FROM u
        JOIN v ON u.ord = v.ord
        JOIN c ON u.ord = c.ord
        ORDER BY u.ord
        """
      Then query result ordered
        | ord | u_tp                        | u_str                        | v_tp                        | v_str                        | c_tp                        | c_str                        |
        | 0   | struct<a:time(7),b:time(8)> | {00:00:01.1234567, 00:00:02} | struct<a:time(7),b:time(8)> | {00:00:01.1234567, 00:00:02} | struct<b:time(8),a:time(7)> | {00:00:02, 00:00:01.1234567} |
        | 1   | struct<a:time(7),b:time(8)> | {00:00:04, 00:00:03.12345678} | struct<a:time(7),b:time(8)> | {00:00:04, 00:00:03.12345678} | struct<b:time(8),a:time(7)> | {00:00:03.12345678, 00:00:04} |

    Scenario: Projection simplification preserves column qualifiers in subquery over transform
      When query
        """
        SELECT r, r[0] AS e0
        FROM (SELECT transform(array(CASE WHEN 1 = 1 THEN 1 END), x -> x) AS r)
        """
      Then query result
        | r   | e0 |
        | [1] | 1  |

    Scenario: Projection simplification preserves column qualifiers in CTE over transform
      When query
        """
        WITH q AS (SELECT transform(array(CASE WHEN 1 = 1 THEN 1 END), x -> x) AS r)
        SELECT r, r[0] AS e0 FROM q
        """
      Then query result
        | r   | e0 |
        | [1] | 1  |

    @spark-4.1
    @sail-only
    Scenario: Projection simplification preserves column qualifiers in transform over time_from_seconds
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT typeof(r) AS tp, CAST(r AS STRING) AS s, r[0] AS e0
        FROM (SELECT transform(array(time_from_seconds(14.123456789BD)), x -> x) AS r)
        """
      Then query result
        | tp             | s                 | e0              |
        | array<time(6)> | [00:00:14.123456] | 00:00:14.123456 |

    @spark-4.1
    Scenario: COALESCE with STRING and TIME(7) in ANSI mode and array indexing on TIME(7) preserve TIME(7)
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT
          COALESCE('14:30:45.1234567', TIME '14:30:45.1234567') AS coal_val,
          typeof(COALESCE('14:30:45.1234567', TIME '14:30:45.1234567')) AS coal_tp,
          get(array(TIME '00:00:01.1234567'), 0) AS get_val,
          typeof(get(array(TIME '00:00:01.1234567'), 0)) AS get_tp,
          typeof(element_at(array(TIME '00:00:01.1234567'), 1)) AS elem_tp,
          array(TIME '00:00:01.1234567')[0] AS idx_val,
          typeof(array(TIME '00:00:01.1234567')[0]) AS idx_tp
        """
      Then query result
        | coal_val         | coal_tp | get_val          | get_tp  | elem_tp | idx_val          | idx_tp  |
        | 14:30:45.1234567 | time(7) | 00:00:01.1234567 | time(7) | time(7) | 00:00:01.1234567 | time(7) |

    @spark-4.1
    @sail-only
    Scenario: GREATEST and LEAST with STRING and TIME(7) preserve TIME(7) precision
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          GREATEST('14:30:45.1234567', TIME '14:30:45.1234568') AS gr_val,
          typeof(GREATEST('14:30:45.1234567', TIME '14:30:45.1234568')) AS gr_tp,
          LEAST('14:30:45.1234567', TIME '14:30:45.1234568') AS ls_val,
          typeof(LEAST('14:30:45.1234567', TIME '14:30:45.1234568')) AS ls_tp
        """
      Then query result
        | gr_val           | gr_tp   | ls_val           | ls_tp   |
        | 14:30:45.1234568 | time(7) | 14:30:45.1234567 | time(7) |

    @spark-4.1
    Scenario: Volatile NULLIF with STRING or NULL first operand and TIME(7) keeps first operand type and value
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT
          NULLIF(CASE WHEN rand() >= 0 THEN 'abc' END, TIME '14:30:45.1234567') AS ni_str,
          typeof(NULLIF(CASE WHEN rand() >= 0 THEN 'abc' END, TIME '14:30:45.1234567')) AS ni_str_tp,
          NULLIF(CASE WHEN rand() >= 0 THEN NULL END, TIME '14:30:45.1234567') AS ni_null,
          typeof(NULLIF(CASE WHEN rand() >= 0 THEN NULL END, TIME '14:30:45.1234567')) AS ni_null_tp,
          typeof(array(TIME '00:00:01.1234567')[0]) AS idx_tp
        """
      Then query result
        | ni_str | ni_str_tp | ni_null | ni_null_tp | idx_tp  |
        | abc    | string    | NULL    | void       | time(7) |

    @spark-4.1
    Scenario: Volatile NULLIF over struct containing TIME and TIMESTAMP_NTZ respects session time zone
      Given config spark.sql.session.timeZone = America/Los_Angeles
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          NULLIF(
            CASE WHEN rand() >= 0
              THEN named_struct('a', TIME '00:00:01', 'b', TIMESTAMP_NTZ '2024-01-01 00:00:00')
              ELSE named_struct('a', TIME '00:00:02', 'b', TIMESTAMP_NTZ '2024-01-02 00:00:00')
            END,
            named_struct('a', TIME '00:00:01', 'b', TIMESTAMP '2024-01-01 00:00:00')
          ) AS ni_tz
        """
      Then query result
        | ni_tz |
        | NULL  |

    @spark-4.1
    @sail-only
    Scenario: Empty array() and map() do not widen containsNull or valueContainsNull while NULL elements do
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          concat(array(), array(1)) AS c_empty_int,
          map_concat(map(), map('a', 1)) AS mc_empty_int,
          array_union(array(), array(TIME '00:00:01.1234567')) AS au_empty_t7,
          array_union(array(NULL), array(TIME '00:00:01.1234567')) AS au_null_t7,
          map_concat(map('a', CAST(NULL AS VOID)), map('b', TIME '00:00:01.1234567')) AS mc_null_t7
        """
      Then query schema
        """
        root
         |-- c_empty_int: array (nullable = false)
         |    |-- element: integer (containsNull = false)
         |-- mc_empty_int: map (nullable = true)
         |    |-- key: string
         |    |-- value: integer (valueContainsNull = false)
         |-- au_empty_t7: array (nullable = true)
         |    |-- element: time(7) (containsNull = false)
         |-- au_null_t7: array (nullable = true)
         |    |-- element: time(7) (containsNull = true)
         |-- mc_null_t7: map (nullable = true)
         |    |-- key: string
         |    |-- value: time(7) (valueContainsNull = true)
        """
      And query result
        | c_empty_int | mc_empty_int | au_empty_t7        | au_null_t7               | mc_null_t7                         |
        | [1]         | {a -> 1}     | [00:00:01.1234567] | [NULL, 00:00:01.1234567] | {a -> NULL, b -> 00:00:01.1234567} |

    @spark-4.1
    Scenario: Projection simplification syncs explicit TIME(7) cast nullability inside transform and transform_values
      Given config spark.sql.timeType.enabled = true
      When query
        """
        WITH base AS (
          SELECT
            id,
            CASE WHEN id = 0 THEN TIME '00:00:01.1234567' ELSE TIME '00:00:02.1234567' END AS t
          FROM range(2)
        )
        SELECT
          id,
          transform(array(CASE WHEN 1 = 1 THEN t END), x -> x) AS tr_arr,
          transform_values(map(1, CASE WHEN 1 = 1 THEN t END), (k, v) -> v) AS tr_map
        FROM base
        ORDER BY id
        """
      Then query result ordered
        | id | tr_arr             | tr_map                  |
        | 0  | [00:00:01.1234567] | {1 -> 00:00:01.1234567} |
        | 1  | [00:00:02.1234567] | {1 -> 00:00:02.1234567} |

    @spark-4.1
    Scenario: ANSI COALESCE with TIME(7) and STRING short-circuits active rows in multi-row batches
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.ansi.enabled = true
      When query
        """
        WITH t AS (
          SELECT
            id,
            CASE WHEN id % 2 = 0 THEN TIME '00:00:01.1234567' ELSE NULL END AS t7,
            CASE WHEN id % 2 = 0 THEN 'abc' ELSE '00:00:02.1234567' END AS s
          FROM range(4)
        )
        SELECT
          id,
          typeof(COALESCE(t7, s)) AS tp,
          COALESCE(t7, s) AS v
        FROM t
        ORDER BY id
        """
      Then query result ordered
        | id | tp      | v                |
        | 0  | time(7) | 00:00:01.1234567 |
        | 1  | time(7) | 00:00:02.1234567 |
        | 2  | time(7) | 00:00:01.1234567 |
        | 3  | time(7) | 00:00:02.1234567 |

    @spark-4.1
    Scenario: STRING coerced against TIME(7) parses at TIME(7) across comparisons, joins, IN, BETWEEN, CASE, and NULLIF
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT
          TIME '00:00:01.1234567' = '00:00:01.12345678' AS eq_lr,
          '00:00:01.12345678' = TIME '00:00:01.1234567' AS eq_rl,
          TIME '00:00:01.1234567' < '00:00:01.12345678' AS lt_lr,
          TIME '00:00:01.1234567' IN ('00:00:01.12345678') AS in_list_lr,
          '00:00:01.12345678' IN (TIME '00:00:01.1234567') AS in_list_rl,
          TIME '00:00:01.1234567' BETWEEN '00:00:01.12345678' AND '00:00:01.12345679' AS bet_lr,
          CASE TIME '00:00:01.1234567' WHEN '00:00:01.12345678' THEN 1 ELSE 0 END AS case_when,
          (SELECT count(*) FROM (SELECT TIME '00:00:01.1234567' AS t) a JOIN (SELECT '00:00:01.12345678' AS s) b ON a.t = b.s) AS join_cnt,
          (SELECT count(*) FROM (SELECT TIME '00:00:01.1234567' AS t) WHERE t IN (SELECT '00:00:01.12345678')) AS in_subq_lr,
          (SELECT count(*) FROM (SELECT '00:00:01.12345678' AS s) WHERE s IN (SELECT TIME '00:00:01.1234567')) AS in_subq_rl,
          NULLIF(TIME '00:00:01.1234567', '00:00:01.12345678') AS ni_nv_lr,
          NULLIF('00:00:01.12345678', TIME '00:00:01.1234567') AS ni_nv_rl,
          NULLIF(CASE WHEN rand() >= 0 THEN TIME '00:00:01.1234567' END, '00:00:01.12345678') AS ni_vol_lr,
          NULLIF(CASE WHEN rand() >= 0 THEN '00:00:01.12345678' END, TIME '00:00:01.1234567') AS ni_vol_rl
        """
      Then query result
        | eq_lr | eq_rl | lt_lr | in_list_lr | in_list_rl | bet_lr | case_when | join_cnt | in_subq_lr | in_subq_rl | ni_nv_lr | ni_nv_rl | ni_vol_lr | ni_vol_rl |
        | true  | true  | false | true       | true       | true   | 1         | 1        | 1          | 1          | NULL     | NULL     | NULL      | NULL      |

    @spark-4.1
    Scenario Outline: ANSI invalid STRING coerced against TIME(7) reports TIME(7) target: <case>
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.ansi.enabled = true
      When query
        """
        <query>
        """
      Then query error (?i)TIME\(7\)

      Examples:
        | case        | query                                                                                 |
        | binary eq   | SELECT TIME '00:00:01.1234567' = 'invalid'                                            |
        | CASE result | SELECT CASE WHEN id = 0 THEN 'invalid' ELSE TIME '00:00:01.1234567' END FROM range(2) |
        | NULLIF      | SELECT NULLIF('invalid', TIME '00:00:01.1234567')                                     |
        | IN list     | SELECT TIME '00:00:01.1234567' IN ('invalid')                                         |
        | IN subquery | SELECT count(*) FROM (SELECT TIME '00:00:01.1234567' AS t) WHERE t IN (SELECT 'invalid') |

    @spark-4.1
    Scenario: NULLIF compares structs positionally for swapped and duplicate leaf-widened fields
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          typeof(NULLIF(
            named_struct('a', TIME '00:00:01', 'b', TIME '00:00:02'),
            named_struct('b', TIME '00:00:02', 'a', TIME '00:00:01')
          )) AS nv_swap_tp,
          CAST(NULLIF(
            named_struct('a', TIME '00:00:01', 'b', TIME '00:00:02'),
            named_struct('b', TIME '00:00:02', 'a', TIME '00:00:01')
          ) AS STRING) AS nv_swap_str,
          typeof(NULLIF(
            CASE WHEN rand() >= 0
              THEN named_struct('a', TIME '00:00:01', 'b', TIME '00:00:02')
              ELSE named_struct('a', TIME '00:00:03', 'b', TIME '00:00:04')
            END,
            named_struct('b', TIME '00:00:02', 'a', TIME '00:00:01')
          )) AS vol_swap_tp,
          CAST(NULLIF(
            CASE WHEN rand() >= 0
              THEN named_struct('a', TIME '00:00:01', 'b', TIME '00:00:02')
              ELSE named_struct('a', TIME '00:00:03', 'b', TIME '00:00:04')
            END,
            named_struct('b', TIME '00:00:02', 'a', TIME '00:00:01')
          ) AS STRING) AS vol_swap_str,
          typeof(NULLIF(
            named_struct('a', TIME '00:00:05', 'a', 1),
            named_struct('a', TIME '00:00:05', 'a', 1L)
          )) AS nv_dup_tp,
          CAST(NULLIF(
            named_struct('a', TIME '00:00:05', 'a', 1),
            named_struct('a', TIME '00:00:05', 'a', 1L)
          ) AS STRING) AS nv_dup_str,
          typeof(NULLIF(
            CASE WHEN rand() >= 0
              THEN named_struct('a', TIME '00:00:05', 'a', 1)
              ELSE named_struct('a', TIME '00:00:06', 'a', 2)
            END,
            named_struct('a', TIME '00:00:05', 'a', 1L)
          )) AS vol_dup_tp,
          CAST(NULLIF(
            CASE WHEN rand() >= 0
              THEN named_struct('a', TIME '00:00:05', 'a', 1)
              ELSE named_struct('a', TIME '00:00:06', 'a', 2)
            END,
            named_struct('a', TIME '00:00:05', 'a', 1L)
          ) AS STRING) AS vol_dup_str
        """
      Then query result
        | nv_swap_tp                  | nv_swap_str          | vol_swap_tp                 | vol_swap_str         | nv_dup_tp               | nv_dup_str | vol_dup_tp              | vol_dup_str |
        | struct<a:time(6),b:time(6)> | {00:00:01, 00:00:02} | struct<a:time(6),b:time(6)> | {00:00:01, 00:00:02} | struct<a:time(6),a:int> | NULL       | struct<a:time(6),a:int> | NULL        |

    @spark-4.1
    Scenario Outline: NULLIF rejects disjoint-name leaf-widened structs: <case>
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT <expr>
        """
      Then query error (?i)cannot coerce struct fields|DATATYPE_MISMATCH

      Examples:
        | case         | expr                                                                                                                                                                     |
        | non-volatile | NULLIF(named_struct('a', TIME '00:00:01', 'b', 1), named_struct('x', TIME '00:00:01', 'y', 1L))                                                                          |
        | volatile     | NULLIF(CASE WHEN rand() >= 0 THEN named_struct('a', TIME '00:00:01', 'b', 1) ELSE named_struct('a', TIME '00:00:03', 'b', 2) END, named_struct('x', TIME '00:00:01', 'y', 1L)) |

    Scenario: Volatile NULLIF with NULL or void array left operand and duplicate-name struct right operand preserves left type
      When query
        """
        SELECT
          typeof(NULLIF(CASE WHEN rand() >= 0 THEN NULL END, named_struct('a', 1, 'a', 2))) AS null_tp,
          NULLIF(CASE WHEN rand() >= 0 THEN NULL END, named_struct('a', 1, 'a', 2)) AS null_val,
          typeof(NULLIF(CASE WHEN rand() >= 0 THEN array(NULL) END, array(named_struct('a', 1, 'a', 2)))) AS arr_null_tp,
          NULLIF(CASE WHEN rand() >= 0 THEN array(NULL) END, array(named_struct('a', 1, 'a', 2))) AS arr_null_val,
          typeof(NULLIF(CASE WHEN rand() >= 0 THEN array() END, array(named_struct('a', 1, 'a', 2)))) AS arr_empty_tp,
          NULLIF(CASE WHEN rand() >= 0 THEN array() END, array(named_struct('a', 1, 'a', 2))) AS arr_empty_val
        """
      Then query result
        | null_tp | null_val | arr_null_tp | arr_null_val | arr_empty_tp | arr_empty_val |
        | void    | NULL     | array<void> | [NULL]       | array<void>  | []            |

    @spark-4.1
    Scenario: COALESCE with TIME(9), volatile TIME(7), and STRING preserves TIME(9) precision
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT
          id,
          typeof(COALESCE(
            CASE WHEN id = 0 THEN TIME '00:00:01.123456789' END,
            CASE WHEN id = 1 AND rand() >= 0 THEN TIME '00:00:02.1234567' END,
            '00:00:03.123456789'
          )) AS tp,
          CAST(COALESCE(
            CASE WHEN id = 0 THEN TIME '00:00:01.123456789' END,
            CASE WHEN id = 1 AND rand() >= 0 THEN TIME '00:00:02.1234567' END,
            '00:00:03.123456789'
          ) AS STRING) AS v
        FROM range(3)
        ORDER BY id
        """
      Then query result ordered
        | id | tp      | v                  |
        | 0  | time(9) | 00:00:01.123456789 |
        | 1  | time(9) | 00:00:02.1234567   |
        | 2  | time(9) | 00:00:03.123456789 |

    @spark-4.1
    @sail-only
    Scenario: array_position coerces STRING against ARRAY<TIME(7)> at TIME(7) precision
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT
          array_position(array(TIME '00:00:01.1234567'), '00:00:01.12345678') AS pos_arr_t7,
          array_position(array('00:00:01.12345678'), TIME '00:00:01.1234567') AS pos_elem_t7
        """
      Then query result
        | pos_arr_t7 | pos_elem_t7 |
        | 1          | 1           |

    @spark-4.1
    @sail-only
    Scenario: Non-ANSI STRING to TIME(7) coercion in COALESCE, array_union, concat, and map_concat widens nested nullability
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT
          id,
          CAST(COALESCE(
            CASE WHEN id = 0 THEN named_struct('t', TIME '00:00:01.1234567') ELSE NULL END,
            named_struct('t', 'not-a-time')
          ) AS STRING) AS coal_struct,
          CAST(array_union(
            array(named_struct('t', TIME '00:00:01.1234567')),
            array(named_struct('t', 'not-a-time'))
          ) AS STRING) AS au_struct,
          concat(array(TIME '00:00:01.1234567'), array('not-a-time')) AS cat_arr,
          map_concat(map(1, TIME '00:00:01.1234567'), map(2, 'not-a-time')) AS mc_map
        FROM range(2)
        ORDER BY id
        """
      Then query result ordered
        | id | coal_struct        | au_struct                    | cat_arr                  | mc_map                             |
        | 0  | {00:00:01.1234567} | [{00:00:01.1234567}, {null}] | [00:00:01.1234567, NULL] | {1 -> 00:00:01.1234567, 2 -> NULL} |
        | 1  | {null}             | [{00:00:01.1234567}, {null}] | [00:00:01.1234567, NULL] | {1 -> 00:00:01.1234567, 2 -> NULL} |

    @spark-4.1
    Scenario: VALUES of Map widens TIME precision, DATE to TIMESTAMP, NULL rows, and map value nullability
      Given config spark.sql.session.timeZone = UTC
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT id, m_val, m_key, m_dt, m_null, m_empty, m_null_val
        FROM VALUES
          (
            1,
            map(1, TIME '00:00:01'),
            map(TIME '00:00:01', 1),
            map(1, DATE '2024-01-15'),
            NULL,
            map(),
            map(1, CAST(NULL AS VOID))
          ),
          (
            2,
            map(1, TIME '00:00:02.1234567'),
            map(TIME '00:00:02.1234567', 2),
            map(1, TIMESTAMP '2024-01-15 12:34:56'),
            map(1, TIME '00:00:01.1234567'),
            map(1, 2),
            map(1, 2)
          ) AS t(id, m_val, m_key, m_dt, m_null, m_empty, m_null_val)
        ORDER BY id
        """
      Then query schema
        """
        root
         |-- id: integer (nullable = false)
         |-- m_val: map (nullable = false)
         |    |-- key: integer
         |    |-- value: time(7) (valueContainsNull = false)
         |-- m_key: map (nullable = false)
         |    |-- key: time(7)
         |    |-- value: integer (valueContainsNull = false)
         |-- m_dt: map (nullable = false)
         |    |-- key: integer
         |    |-- value: timestamp (valueContainsNull = false)
         |-- m_null: map (nullable = true)
         |    |-- key: integer
         |    |-- value: time(7) (valueContainsNull = false)
         |-- m_empty: map (nullable = false)
         |    |-- key: integer
         |    |-- value: integer (valueContainsNull = false)
         |-- m_null_val: map (nullable = false)
         |    |-- key: integer
         |    |-- value: integer (valueContainsNull = true)
        """
      And query result ordered
        | id | m_val                   | m_key                   | m_dt                       | m_null                  | m_empty  | m_null_val  |
        | 1  | {1 -> 00:00:01}         | {00:00:01 -> 1}         | {1 -> 2024-01-15 00:00:00} | NULL                    | {}       | {1 -> NULL} |
        | 2  | {1 -> 00:00:02.1234567} | {00:00:02.1234567 -> 2} | {1 -> 2024-01-15 12:34:56} | {1 -> 00:00:01.1234567} | {1 -> 2} | {1 -> 2}    |

    @spark-4.1
    @sail-only
    Scenario: VALUES of Map aligns reordered structs by field name and preserves widened TIME precision
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          id,
          typeof(mv) AS mv_tp,
          CAST(mv AS STRING) AS mv_str,
          typeof(mk) AS mk_tp,
          CAST(mk AS STRING) AS mk_str
        FROM VALUES
          (
            1,
            map(1, named_struct('a', TIME '00:00:01.1234567', 'b', TIME '00:00:02')),
            map(named_struct('a', TIME '00:00:01.1234567', 'b', TIME '00:00:02'), 1)
          ),
          (
            2,
            map(1, named_struct('b', TIME '00:00:03.12345678', 'a', TIME '00:00:04')),
            map(named_struct('b', TIME '00:00:03.12345678', 'a', TIME '00:00:04'), 2)
          ) AS t(id, mv, mk)
        ORDER BY id
        """
      Then query result ordered
        | id | mv_tp                                | mv_str                             | mk_tp                                | mk_str                             |
        | 1  | map<int,struct<a:time(7),b:time(8)>> | {1 -> {00:00:01.1234567, 00:00:02}} | map<struct<a:time(7),b:time(8)>,int> | {{00:00:01.1234567, 00:00:02} -> 1} |
        | 2  | map<int,struct<a:time(7),b:time(8)>> | {1 -> {00:00:04, 00:00:03.12345678}} | map<struct<a:time(7),b:time(8)>,int> | {{00:00:04, 00:00:03.12345678} -> 2} |

    @spark-4.1
    Scenario: Dynamic-index element_at and try_element_at preserve TIME(7) precision
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          id,
          element_at(array(TIME '00:00:01.1234567', TIME '00:00:02.1234567'), CAST(id + 1 AS INT)) AS elem_val,
          typeof(element_at(array(TIME '00:00:01.1234567', TIME '00:00:02.1234567'), CAST(id + 1 AS INT))) AS elem_tp,
          try_element_at(array(TIME '00:00:01.1234567'), CAST(id + 1 AS INT)) AS try_val,
          typeof(try_element_at(array(TIME '00:00:01.1234567'), CAST(id + 1 AS INT))) AS try_tp
        FROM range(2)
        ORDER BY id
        """
      Then query schema
        """
        root
         |-- id: long (nullable = false)
         |-- elem_val: time(7) (nullable = true)
         |-- elem_tp: string (nullable = false)
         |-- try_val: time(7) (nullable = true)
         |-- try_tp: string (nullable = false)
        """
      And query result ordered
        | id | elem_val         | elem_tp | try_val          | try_tp  |
        | 0  | 00:00:01.1234567 | time(7) | 00:00:01.1234567 | time(7) |
        | 1  | 00:00:02.1234567 | time(7) | NULL             | time(7) |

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
