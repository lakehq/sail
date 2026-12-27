# SPDX-License-Identifier: Apache-2.0

Feature: Epoch timestamp, date, and time conversions and TIME precision coercion
  Validates timestamp_seconds/millis/micros, unix_seconds/millis/micros,
  unix_date, date_from_unix_date, time_from_seconds/millis/micros, time_to_seconds/millis/micros,
  and TIME(p) precision preservation across operators and containers.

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

    Scenario Outline: timestamp_seconds and unix_seconds/unix_date reject invalid inputs even when ANSI is false: <case>
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT <expr>
        """
      Then query error <error>

      Examples:
        | case                             | expr                                    | error                               |
        | integer overflow                 | timestamp_seconds(9223372036854775807L) | (?i)DATETIME_OVERFLOW               |
        | decimal sub-microsecond rounding | timestamp_seconds(1.1234567BD)          | (?i)(Rounding necessary\|Arithmetic) |
        | unix_seconds on DATE             | unix_seconds(DATE '2024-01-15')         | (?i)DATATYPE_MISMATCH               |
        | unix_date on STRING              | unix_date('2024-01-15')                 | (?i)DATATYPE_MISMATCH               |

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

    # Sail truncates sub-microsecond DECIMAL inputs to canonical TIME(6) in time_from_seconds rather than leaking sub-microsecond nanoseconds into TIME(6).
    @spark-4.1
    @sail-only
    Scenario: time_from_seconds truncates sub-microsecond inputs to canonical TIME(6)
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          CAST(time_from_seconds(14.123456789BD) AS STRING) AS t_trunc_str,
          typeof(time_from_seconds(14.123456789BD)) AS t_trunc_tp,
          array(time_from_seconds(14.123456789BD)) = array(TIME '00:00:14.123456') AS arr_eq_6,
          array(time_from_seconds(14.123456789BD)) = array(TIME '00:00:14.123456789') AS arr_eq_9,
          CAST(time_from_seconds(14.123456789BD) + INTERVAL 1 SECOND AS STRING) AS trunc_add,
          typeof(time_from_seconds(14.123456789BD) - INTERVAL 1 SECOND) AS trunc_sub_type
        """
      Then query result
        | t_trunc_str     | t_trunc_tp | arr_eq_6 | arr_eq_9 | trunc_add       | trunc_sub_type |
        | 00:00:14.123456 | time(6)    | true     | false    | 00:00:15.123456 | time(6)        |

    @spark-4.1
    Scenario: time_from_seconds coerces with TIME literals and preserves time(6) across interval arithmetic
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          time_from_seconds(1) = TIME '00:00:01' AS eq_time,
          CAST(time_from_seconds(1) + INTERVAL '1' SECOND AS STRING) AS added_str,
          typeof(time_from_seconds(1) + INTERVAL '1' SECOND) AS added_type
        """
      Then query result
        | eq_time | added_str | added_type |
        | true    | 00:00:02  | time(6)    |

    @spark-4.1
    Scenario: VALUES, UNION, CASE, COALESCE, GREATEST, LEAST, and NULLIF widen mixed TIME precisions
      Given config spark.sql.timeType.enabled = true
      When query
        """
        WITH v AS (
          SELECT t6, t8
          FROM VALUES
            (time_from_seconds(1), TIME '00:00:01.1234567'),
            (TIME '00:00:02', TIME '00:00:01.12345678')
          AS t(t6, t8)
        )
        SELECT
          (SELECT typeof(t8) FROM v LIMIT 1) AS values_tp,
          (SELECT typeof(t) FROM (SELECT TIME '00:00:01.12345678' AS t UNION ALL SELECT TIME '00:00:01.1234567' AS t) LIMIT 1) AS union_tp,
          typeof(CASE WHEN id = 0 THEN TIME '00:00:01.1234567' ELSE NULL END) AS case_null_tp,
          typeof(COALESCE(CAST(NULL AS TIME(6)), TIME '00:00:01.1234567')) AS coal_7_tp,
          typeof(GREATEST(TIME '00:00:01', TIME '00:00:01.1234567')) AS greatest_7_tp,
          typeof(LEAST(TIME '00:00:01.1234567', TIME '00:00:01.12345678')) AS least_8_tp,
          typeof(NULLIF(TIME '00:00:01.1234567', TIME '00:00:01.12345678')) AS nullif_7_tp,
          NULLIF(TIME '00:00:01', TIME '00:00:01.0000000') AS nullif_eq
        FROM range(1)
        """
      Then query result
        | values_tp | union_tp | case_null_tp | coal_7_tp | greatest_7_tp | least_8_tp | nullif_7_tp | nullif_eq |
        | time(8)   | time(8)  | time(7)      | time(7)   | time(7)       | time(8)    | time(7)     | NULL      |

    @spark-4.1
    Scenario: ARRAY, MAP, concat, array_intersect, array_append, slice, array_agg, map_keys, and element_at preserve TIME(7)
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          typeof(concat(array(TIME '00:00:01.1234567'), array(TIME '00:00:02.1234567'))) AS concat_tp,
          typeof(array_intersect(array(TIME '00:00:01'), array(TIME '00:00:01.0000000', TIME '00:00:02.1234567'))) AS ai_tp,
          typeof(array_append(array(TIME '00:00:01'), TIME '00:00:02.1234567')) AS app_tp,
          typeof(slice(array(TIME '00:00:01.1234567', TIME '00:00:02.1234567'), 1, 1)) AS slice_tp,
          typeof(map_keys(map(TIME '00:00:01.1234567', 1))) AS mk_tp,
          typeof(element_at(array(TIME '00:00:01.1234567', TIME '00:00:02.1234567'), CAST(id + 1 AS INT))) AS elem_tp,
          (SELECT typeof(arr) FROM (SELECT array_agg(t) AS arr FROM VALUES (TIME '00:00:01.1234567'), (TIME '00:00:02.1234567') AS a(t))) AS agg_tp,
          map_contains_key(map(TIME '00:00:01', 'a'), TIME '00:00:01.0000000') AS mck_6_7
        FROM range(1)
        """
      Then query result
        | concat_tp      | ai_tp          | app_tp         | slice_tp       | mk_tp          | elem_tp | agg_tp         | mck_6_7 |
        | array<time(7)> | array<time(7)> | array<time(7)> | array<time(7)> | array<time(7)> | time(7) | array<time(7)> | true    |

    @spark-4.1
    Scenario: Multi-column IN subquery and nested comparisons coerce cross-unit TIME types
      Given config spark.sql.timeType.enabled = true
      When query
        """
        WITH
          l_scalar AS (SELECT id, TIME '00:00:01.0000000' AS t FROM range(2)),
          r_scalar AS (SELECT 0L AS id, TIME '00:00:01' AS t),
          l_arr AS (SELECT id, array(CASE WHEN 1 = 1 THEN TIME '00:00:01.0000000' END) AS a FROM range(2)),
          r_arr AS (SELECT 0L AS id, array(TIME '00:00:01') AS a),
          l_struct AS (SELECT id, named_struct('t', TIME '00:00:01.0000000') AS s FROM range(2)),
          r_struct AS (SELECT 0L AS id, named_struct('t', TIME '00:00:01') AS s)
        SELECT
          (SELECT count(*) FROM l_scalar WHERE (id, t) IN (SELECT id, t FROM r_scalar)) AS mc_scalar_cnt,
          (SELECT count(*) FROM l_arr WHERE (id, a) IN (SELECT id, a FROM r_arr)) AS mc_arr_cnt,
          (SELECT count(*) FROM l_struct WHERE (id, s) IN (SELECT id, s FROM r_struct)) AS mc_struct_cnt
        """
      Then query result
        | mc_scalar_cnt | mc_arr_cnt | mc_struct_cnt |
        | 1             | 1          | 1             |

    @spark-4.1
    Scenario: STRING coerced against TIME(7) parses at TIME(7) across comparisons, COALESCE, and volatile NULLIF
      Given config spark.sql.session.timeZone = America/Los_Angeles
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT
          TIME '00:00:01.1234567' = '00:00:01.12345678' AS eq_lr,
          TIME '00:00:01.1234567' IN ('00:00:01.12345678') AS in_list_lr,
          TIME '00:00:01.1234567' BETWEEN '00:00:01.12345678' AND '00:00:01.12345679' AS bet_lr,
          CASE TIME '00:00:01.1234567' WHEN '00:00:01.12345678' THEN 1 ELSE 0 END AS case_when,
          typeof(COALESCE('14:30:45.1234567', TIME '14:30:45.1234567')) AS coal_tp,
          COALESCE(CASE WHEN id = 0 THEN TIME '00:00:01.1234567' END, CASE WHEN id = 0 THEN 'bad' ELSE '00:00:02.1234567' END) AS coal_sc,
          NULLIF(
            CASE WHEN rand() >= 0
              THEN named_struct('a', TIME '00:00:01', 'b', TIMESTAMP_NTZ '2024-01-01 00:00:00')
              ELSE named_struct('a', TIME '00:00:02', 'b', TIMESTAMP_NTZ '2024-01-02 00:00:00')
            END,
            named_struct('a', TIME '00:00:01', 'b', TIMESTAMP '2024-01-01 00:00:00')
          ) AS ni_tz
        FROM range(2)
        ORDER BY id
        """
      Then query result ordered
        | eq_lr | in_list_lr | bet_lr | case_when | coal_tp | coal_sc          | ni_tz |
        | true  | true       | true   | 1         | time(7) | 00:00:01.1234567 | NULL  |
        | true  | true       | true   | 1         | time(7) | 00:00:02.1234567 | NULL  |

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

    @spark-4.1
    Scenario: VALUES of Map widens TIME precision, DATE to TIMESTAMP, and preserves try_element_at precision
      Given config spark.sql.session.timeZone = UTC
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          id,
          m_val,
          m_dt,
          try_element_at(array(TIME '00:00:01.1234567'), CAST(id AS INT)) AS try_elem
        FROM VALUES
          (1, map(1, TIME '00:00:01'), map(1, DATE '2024-01-15')),
          (2, map(1, TIME '00:00:02.1234567'), map(1, TIMESTAMP '2024-01-15 12:34:56'))
        AS t(id, m_val, m_dt)
        ORDER BY id
        """
      Then query schema
        """
        root
         |-- id: integer (nullable = false)
         |-- m_val: map (nullable = false)
         |    |-- key: integer
         |    |-- value: time(7) (valueContainsNull = false)
         |-- m_dt: map (nullable = false)
         |    |-- key: integer
         |    |-- value: timestamp (valueContainsNull = false)
         |-- try_elem: time(7) (nullable = true)
        """
      And query result ordered
        | id | m_val                   | m_dt                       | try_elem         |
        | 1  | {1 -> 00:00:01}         | {1 -> 2024-01-15 00:00:00} | 00:00:01.1234567 |
        | 2  | {1 -> 00:00:02.1234567} | {1 -> 2024-01-15 12:34:56} | NULL             |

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
        | case                          | expr                                                  |
        | negative seconds              | time_from_seconds(-1)                                 |
        | seconds == 86400              | time_from_seconds(86400)                              |
        | NaN seconds                   | time_from_seconds(CAST('NaN' AS DOUBLE))              |
        | sub-nanosecond decimal digits | time_from_seconds(CAST(1.1234567891 AS DECIMAL(12,10))) |
        | millis == 86400000            | time_from_millis(86400000)                            |
        | negative micros               | time_from_micros(-1)                                  |
