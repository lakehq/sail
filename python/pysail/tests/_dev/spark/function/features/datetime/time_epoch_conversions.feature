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
          time_from_seconds(14.123456789BD) = TIME '00:00:14.123456' AS eq_6,
          CAST(time_from_seconds(14.123456789BD) AS TIME(9)) = TIME '00:00:14.123456789' AS eq_9,
          CAST(time_from_seconds(14.123456789BD) + INTERVAL 1 SECOND AS STRING) AS trunc_add,
          typeof(time_from_seconds(14.123456789BD) - INTERVAL 1 SECOND) AS trunc_sub_type
        """
      Then query result
        | t_trunc_str     | t_trunc_tp | eq_6 | eq_9  | trunc_add       | trunc_sub_type |
        | 00:00:14.123456 | time(6)    | true | false | 00:00:15.123456 | time(6)        |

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
    Scenario Outline: time_from_* raises DATETIME_FIELD_OUT_OF_BOUNDS even when ANSI is false: <case>
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT <expr>
        """
      Then query error (?i)DATETIME_FIELD_OUT_OF_BOUNDS

      Examples:
        | case                          | expr                                                    |
        | negative seconds              | time_from_seconds(-1)                                   |
        | seconds == 86400              | time_from_seconds(86400)                                |
        | NaN seconds                   | time_from_seconds(CAST('NaN' AS DOUBLE))                |
        | sub-nanosecond decimal digits | time_from_seconds(CAST(1.1234567891 AS DECIMAL(12,10))) |
        | millis == 86400000            | time_from_millis(86400000)                              |
        | negative micros               | time_from_micros(-1)                                    |
