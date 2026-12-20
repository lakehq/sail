# SPDX-License-Identifier: Apache-2.0

Feature: Temporal SQL literals, special values, explicit CAST / TRY_CAST, and SQL castAlias functions
  Validates temporal literal resolution, special datetime values,
  Numeric <-> TIMESTAMP_LTZ / TIMESTAMP_NTZ rules across ANSI / Legacy / TRY_CAST,
  TIME <-> Numeric / TIMESTAMP / STRING casts, SQL castAlias functions, and
  STRING -> INTERVAL casts.

  Rule: Special datetime literals and explicit offset / TIMESTAMP_NTZ interactions

    Scenario Outline: Special literals resolve in session timezone <tz> under timestampType <ts_type>
      Given config spark.sql.session.timeZone = <tz>
      Given config spark.sql.timestampType = <ts_type>
      When query
        """
        SELECT
          unix_micros(TIMESTAMP 'epoch') AS ep_us,
          DATE 'epoch' AS ep_date,
          datediff(DATE 'tomorrow', DATE 'today') AS tom_minus_tod,
          datediff(DATE 'today', DATE 'yesterday') AS tod_minus_yes,
          typeof(TIMESTAMP 'today') AS today_type,
          typeof(TIMESTAMP '2024-01-15 10:00:00+02:00') AS explicit_offset_type
        """
      Then query result
        | ep_us | ep_date    | tom_minus_tod | tod_minus_yes | today_type   | explicit_offset_type |
        | 0     | <ep_date>  | 1             | 1             | <today_type> | timestamp            |
      And query schema
        """
        root
         |-- ep_us: long (nullable = false)
         |-- ep_date: date (nullable = false)
         |-- tom_minus_tod: integer (nullable = false)
         |-- tod_minus_yes: integer (nullable = false)
         |-- today_type: string (nullable = false)
         |-- explicit_offset_type: string (nullable = false)
        """

      Examples:
        | tz                  | ts_type       | ep_date    | today_type    |
        | UTC                 | TIMESTAMP_LTZ | 1970-01-01 | timestamp     |
        | America/Los_Angeles | TIMESTAMP_LTZ | 1970-01-01 | timestamp     |
        | Asia/Tokyo          | TIMESTAMP_NTZ | 1970-01-01 | timestamp_ntz |
        | +05:30:45           | TIMESTAMP_NTZ | 1970-01-01 | timestamp_ntz |

    Scenario: Trailing timezone on 'now' is not treated as a special value and fails timestamp parse
      When query
        """
        SELECT CAST('now UTC' AS TIMESTAMP)
        """
      Then query error (?i)(CANNOT_PARSE_TIMESTAMP|CAST_INVALID_INPUT)

    Scenario: TIMESTAMP_NTZ literal validates embedded timezone name before discarding offset
      When query
        """
        SELECT TIMESTAMP_NTZ '2024-01-15 10:20:30 Not/AZone'
        """
      Then query error (?i)(INVALID_TYPED_LITERAL|CANNOT_PARSE_TIMESTAMP|INVALID_TIMEZONE)

  Rule: TIME literal precisions and invalid TIME literal rejections

    @spark-4.1
    Scenario: TIME literals infer time(6) up to 6 fractional digits and preserve time(7), time(8), and time(9)
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          TIME '00:00:00' AS t0,
          TIME '14:30:45.123456' AS t6,
          TIME '14:30:45.1234567' AS t7,
          TIME '14:30:45.12345678' AS t8,
          TIME '14:30:45.123456789' AS t9
        """
      Then query schema
        """
        root
         |-- t0: time(6) (nullable = false)
         |-- t6: time(6) (nullable = false)
         |-- t7: time(7) (nullable = false)
         |-- t8: time(8) (nullable = false)
         |-- t9: time(9) (nullable = false)
        """

    @spark-4.1
    Scenario Outline: Invalid TIME literal <lit> is rejected
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT TIME '<lit>'
        """
      Then query error <error>

      Examples:
        | lit                   | error                                           |
        | 14:30:45.1234567891   | (?i)(INVALID_TIME_LITERAL_PRECISION\|precision) |
        | 23:59:60              | (?i)(CANNOT_PARSE_TIME\|SecondOfMinute\|60)     |
        | 24:00:00              | (?i)(CANNOT_PARSE_TIME\|HourOfDay\|24)          |

  Rule: Numeric <-> TIMESTAMP_LTZ across ANSI, Legacy, and TRY_CAST, and TIMESTAMP_NTZ rejection

    Scenario: Integer and Decimal -> TIMESTAMP_LTZ saturate or truncate consistently
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT
          unix_micros(CAST(9223372036854775807L AS TIMESTAMP)) AS max_i64_sat,
          unix_micros(CAST(-9223372036854775808L AS TIMESTAMP)) AS min_i64_sat,
          unix_micros(TRY_CAST(9223372036854775807L AS TIMESTAMP)) AS try_max_i64_sat,
          unix_micros(CAST(CAST(0.123456789 AS DECIMAL(10, 9)) AS TIMESTAMP)) AS dec_trunc
        """
      Then query result
        | max_i64_sat         | min_i64_sat          | try_max_i64_sat     | dec_trunc |
        | 9223372036854775807 | -9223372036854775808 | 9223372036854775807 | 123456    |

    Scenario: Floating-point -> TIMESTAMP_LTZ differs between ANSI, Legacy, and TRY_CAST on overflow and NaN
      Given config spark.sql.session.timeZone = UTC
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT
          unix_micros(CAST(1e30D AS TIMESTAMP)) AS legacy_pos_sat,
          unix_micros(CAST(-1e30D AS TIMESTAMP)) AS legacy_neg_sat,
          CAST(CAST('NaN' AS DOUBLE) AS TIMESTAMP) AS legacy_nan,
          TRY_CAST(1e30D AS TIMESTAMP) AS try_pos_ovf,
          TRY_CAST(CAST('Infinity' AS DOUBLE) AS TIMESTAMP) AS try_inf
        """
      Then query result
        | legacy_pos_sat      | legacy_neg_sat       | legacy_nan | try_pos_ovf | try_inf |
        | 9223372036854775807 | -9223372036854775808 | NULL       | NULL        | NULL    |

    Scenario Outline: ANSI floating-point -> TIMESTAMP_LTZ fails on <case>
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT CAST(<expr> AS TIMESTAMP)
        """
      Then query error <error>

      Examples:
        | case            | expr                      | error                  |
        | finite overflow | 1e30D                     | (?i)CAST_OVERFLOW      |
        | NaN             | CAST('NaN' AS DOUBLE)     | (?i)CAST_INVALID_INPUT |

    Scenario: TIMESTAMP_LTZ -> Numeric uses floorDiv pre-1970 and ROUND_HALF_UP for Decimal
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT
          CAST(timestamp_micros(-1) AS BIGINT) AS pre_epoch_i64,
          CAST(timestamp_micros(-1000001) AS INT) AS pre_epoch_i32,
          TRY_CAST(timestamp_micros(9223372036854775807L) AS INT) AS try_narrow_ovf,
          CAST(timestamp_micros(-1500000L) AS DECIMAL(10, 0)) AS dec_neg_half_up,
          CAST(timestamp_micros(123456500L) AS DECIMAL(10, 3)) AS dec_pos_half_up,
          TRY_CAST(timestamp_micros(123456789L) AS DECIMAL(4, 2)) AS try_dec_ovf
        """
      Then query result
        | pre_epoch_i64 | pre_epoch_i32 | try_narrow_ovf | dec_neg_half_up | dec_pos_half_up | try_dec_ovf |
        | -1            | -2            | NULL           | -2              | 123.457         | NULL        |

    Scenario Outline: Numeric <-> TIMESTAMP_NTZ is rejected at analysis: <expr>
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT <expr>
        """
      Then query error (?i)(DATATYPE_MISMATCH\.CAST_WITHOUT_SUGGESTION|cannot cast)

      Examples:
        | expr                                                    |
        | CAST(1 AS TIMESTAMP_NTZ)                                |
        | TRY_CAST(1L AS TIMESTAMP_NTZ)                           |
        | CAST(TIMESTAMP_NTZ '2024-01-01 00:00:00' AS BIGINT)     |
        | TRY_CAST(TIMESTAMP_NTZ '2024-01-01 00:00:00' AS DOUBLE) |

  Rule: TIME <-> Numeric, TIMESTAMP, and SQL castAlias functions

    @spark-4.1
    Scenario: TIME -> Integer and Decimal casts use whole seconds and ROUND_HALF_UP
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          CAST(TIME '14:30:45.987654' AS INT) AS i32_sec,
          CAST(TIME '00:02:07' AS TINYINT) AS i8_ok,
          TRY_CAST(TIME '01:00:00' AS TINYINT) AS i8_try_ovf,
          CAST(TIME '14:30:45.123456789' AS DECIMAL(14, 6)) AS dec_6,
          CAST(TIME '14:30:45.5' AS DECIMAL(8, 0)) AS dec_0,
          TRY_CAST(TIME '14:30:45.5' AS DECIMAL(4, 2)) AS dec_try_ovf
        """
      Then query result
        | i32_sec | i8_ok | i8_try_ovf | dec_6        | dec_0 | dec_try_ovf |
        | 52245   | 127   | NULL       | 52245.123457 | 52246 | NULL        |

    @spark-4.1
    Scenario Outline: Unsupported TIME <-> Numeric cast <expr> is rejected at analysis
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT <expr>
        """
      Then query error (?i)(DATATYPE_MISMATCH\.CAST_WITHOUT_SUGGESTION|cannot cast)

      Examples:
        | expr                            |
        | CAST(TIME '12:00:00' AS DOUBLE) |
        | CAST(100 AS TIME)               |
        | TRY_CAST(100L AS TIME)          |

    @spark-4.1
    Scenario: SQL castAlias functions route through session-timezone temporal cast semantics
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.session.timeZone = Asia/Shanghai
      When query
        """
        SELECT
          string(timestamp_micros(0)) AS s_ts,
          date(timestamp_micros(0)) AS d_ts,
          int(timestamp_micros(-1)) AS i_ts,
          bigint(timestamp_micros(-1)) AS bi_ts,
          string(TIME '14:30:00.120000') AS s_tm,
          time('14:30:00.123') AS tm_fn
        """
      Then query result
        | s_ts                | d_ts       | i_ts | bi_ts | s_tm        | tm_fn        |
        | 1970-01-01 08:00:00 | 1970-01-01 | -1   | -1    | 14:30:00.12 | 14:30:00.123 |

    Scenario Outline: Container TRY_CAST rejects legacy Boolean <-> Timestamp cast <expr> even when ANSI is false
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT <expr>
        """
      Then query error (?i)(DATATYPE_MISMATCH\.CAST_WITHOUT_SUGGESTION|cannot cast)

      Examples:
        | expr                                                                             |
        | TRY_CAST(named_struct('b', true) AS STRUCT<b: TIMESTAMP>)                        |
        | TRY_CAST(named_struct('ts', TIMESTAMP '2024-01-15 00:00:00') AS STRUCT<ts: BOOLEAN>) |

    Scenario: Container CAST reports CAST_INVALID_INPUT for malformed sibling field under ANSI mode
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT CAST(named_struct('ts', '2024-01-15 10:00:00', 'i', 'not-an-int') AS STRUCT<ts: TIMESTAMP, i: INT>)
        """
      Then query error (?i)CAST_INVALID_INPUT

    Scenario: Day-time interval to numeric and container decimal to interval casts preserve unit and precision
      When query
        """
        SELECT
          CAST(INTERVAL '2' DAY AS BIGINT) AS day_i64,
          CAST(INTERVAL '3' HOUR AS BIGINT) AS hour_i64,
          CAST(INTERVAL '2' DAY AS DECIMAL(10, 2)) AS day_dec,
          CAST(INTERVAL '1 02:03:04.5' DAY TO SECOND AS DECIMAL(12, 3)) AS sec_dec,
          CAST(named_struct('d', INTERVAL '2' DAY) AS STRUCT<d: BIGINT>).d AS struct_day_i64,
          CAST(
            TIMESTAMP_NTZ '2024-01-01 00:00:00'
            + CAST(named_struct('d', CAST(1.15 AS DECIMAL(10, 2))) AS STRUCT<d: INTERVAL DAY>).d
            AS STRING
          ) AS struct_dec_day_exact
        """
      Then query result
        | day_i64 | hour_i64 | day_dec | sec_dec   | struct_day_i64 | struct_dec_day_exact |
        | 2       | 3        | 2.00    | 93784.500 | 2              | 2024-01-02 03:36:00  |

    Scenario: Temporal cast and expression schema nullability matches Spark
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT
          TRY_CAST(TIMESTAMP '2024-01-15 00:00:00' AS TIMESTAMP_NTZ) AS try_ts_to_ntz,
          CAST(DATE '2024-01-15' AS TIMESTAMP_NTZ) AS date_to_ntz,
          make_date('2024', 2.0, 29BD) AS md_coerced,
          add_months(DATE '2024-01-31', '1') AS add_m,
          sequence(TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-01-03 00:00:00', INTERVAL 1 DAY) AS seq_ts,
          TIMESTAMP_NTZ 'today' AS ntz_today
        """
      Then query schema
        """
        root
         |-- try_ts_to_ntz: timestamp_ntz (nullable = false)
         |-- date_to_ntz: timestamp_ntz (nullable = true)
         |-- md_coerced: date (nullable = true)
         |-- add_m: date (nullable = true)
         |-- seq_ts: array (nullable = false)
         |    |-- element: timestamp (containsNull = false)
         |-- ntz_today: timestamp_ntz (nullable = false)
        """

    @spark-4.1
    Scenario: TIME subtraction and second extraction schema nullability matches Spark
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          TIME '00:00:01.000000400' - TIME '00:00:00.000000900' AS t_diff,
          EXTRACT(SECOND FROM TIME '14:30:45') AS ext_sec,
          second(TIME '14:30:45') AS fn_sec
        """
      Then query schema
        """
        root
         |-- t_diff: interval hour to second (nullable = true)
         |-- ext_sec: decimal(8,6) (nullable = true)
         |-- fn_sec: integer (nullable = true)
        """

    @spark-4.1
    Scenario: Explicit TIME CAST updates precision cleanly across typeof, CASE, and VALUES
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          typeof(CAST(TIME '14:30:45.1234567' AS TIME(0))) AS t0_tp,
          CAST(TIME '14:30:45.1234567' AS TIME(0)) AS t0_val,
          typeof(CAST(TIME '14:30:45.1234567' AS TIME(3))) AS t3_tp,
          CAST(TIME '14:30:45.1234567' AS TIME(3)) AS t3_val,
          typeof(CAST(TIME '14:30:45.1234567' AS TIME(6))) AS t6_tp,
          CAST(TIME '14:30:45.1234567' AS TIME(6)) AS t6_val,
          typeof(CAST(TIME '14:30:45.1234567' AS TIME(9))) AS t9_tp,
          CAST(TIME '14:30:45.1234567' AS TIME(9)) AS t9_val,
          typeof(CASE WHEN id = 0 THEN CAST(TIME '14:30:45.1234567' AS TIME(9)) ELSE TIME '14:30:45.123456' END) AS case_tp,
          CASE WHEN id = 0 THEN CAST(TIME '14:30:45.1234567' AS TIME(9)) ELSE TIME '14:30:45.123456' END AS case_val,
          CAST(CASE WHEN id = 0 THEN TIME '14:30:45.123456789' ELSE TIME '14:30:45.1234567' END AS TIME(6)) AS case_trunc,
          (SELECT typeof(v) FROM VALUES (CAST(TIME '14:30:45.1234567' AS TIME(9))) AS t(v)) AS vals_tp
        FROM range(1)
        """
      Then query result
        | t0_tp   | t0_val   | t3_tp   | t3_val       | t6_tp   | t6_val          | t9_tp   | t9_val           | case_tp | case_val         | case_trunc      | vals_tp |
        | time(0) | 14:30:45 | time(3) | 14:30:45.123 | time(6) | 14:30:45.123456 | time(9) | 14:30:45.1234567 | time(9) | 14:30:45.1234567 | 14:30:45.123456 | time(9) |

    @spark-4.1
    Scenario: TRY_CAST between TIME precisions matches Spark nullability
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          TRY_CAST(TIME '14:30:45.1234567' AS TIME(9)) AS try_7_to_9,
          TRY_CAST(TIME '14:30:45.12345678' AS TIME(9)) AS try_8_to_9,
          TRY_CAST(TIME '14:30:45.123456' AS TIME(6)) AS try_6_to_6,
          TRY_CAST(TIME '14:30:45.123456789' AS TIME(9)) AS try_9_to_9
        """
      Then query schema
        """
        root
         |-- try_7_to_9: time(9) (nullable = true)
         |-- try_8_to_9: time(9) (nullable = true)
         |-- try_6_to_6: time(6) (nullable = false)
         |-- try_9_to_9: time(9) (nullable = false)
        """
      And query result
        | try_7_to_9       | try_8_to_9        | try_6_to_6      | try_9_to_9         |
        | 14:30:45.1234567 | 14:30:45.12345678 | 14:30:45.123456 | 14:30:45.123456789 |

    Scenario Outline: Legacy container interval and numeric overflow errors on CAST: <case>
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT <expr>
        """
      Then query error (?i)(CAST_OVERFLOW|ARITHMETIC_OVERFLOW|NUMERIC_VALUE_OUT_OF_RANGE|Can't cast|overflow|too large)

      Examples:
        | case                     | expr                                                                           |
        | DAY to TINYINT struct    | CAST(named_struct('d', INTERVAL '200' DAY) AS STRUCT<d: TINYINT>)              |
        | YEAR to TINYINT struct   | CAST(named_struct('y', INTERVAL '200' YEAR) AS STRUCT<y: TINYINT>)             |
        | DECIMAL to DAY struct    | CAST(named_struct('d', 106751992.0BD) AS STRUCT<d: INTERVAL DAY>)              |
        | SECOND to DECIMAL struct | CAST(named_struct('d', INTERVAL '1234.56' SECOND) AS STRUCT<d: DECIMAL(5, 2)>) |

    Scenario: Legacy container TRY_CAST returns NULL on interval and numeric overflow
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT
          TRY_CAST(named_struct('d', INTERVAL '200' DAY) AS STRUCT<d: TINYINT>).d AS day_i8,
          TRY_CAST(named_struct('y', INTERVAL '200' YEAR) AS STRUCT<y: TINYINT>).y AS year_i8,
          TRY_CAST(named_struct('d', 106751992.0BD) AS STRUCT<d: INTERVAL DAY>).d AS dec_day
        """
      Then query result
        | day_i8 | year_i8 | dec_day |
        | NULL   | NULL    | NULL    |

    Scenario: Special datetime CAST stays nullable while typed literal and container temporal CAST keep outer non-nullability
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT
          CAST('today' AS TIMESTAMP) AS cast_ts_today,
          CAST('today' AS TIMESTAMP_NTZ) AS cast_ntz_today,
          TIMESTAMP_NTZ 'today' AS lit_ntz_today,
          TIMESTAMP_NTZ 'tomorrow' AS lit_ntz_tomorrow,
          TIMESTAMP_NTZ 'yesterday' AS lit_ntz_yesterday,
          CAST(array(DATE '2024-01-01') AS ARRAY<TIMESTAMP_NTZ>) AS arr_date_to_ntz
        """
      Then query schema
        """
        root
         |-- cast_ts_today: timestamp (nullable = true)
         |-- cast_ntz_today: timestamp_ntz (nullable = true)
         |-- lit_ntz_today: timestamp_ntz (nullable = false)
         |-- lit_ntz_tomorrow: timestamp_ntz (nullable = false)
         |-- lit_ntz_yesterday: timestamp_ntz (nullable = false)
         |-- arr_date_to_ntz: array (nullable = false)
         |    |-- element: timestamp_ntz (containsNull = true)
        """

    @spark-4.1
    Scenario: Explicit SQL CAST on swapped struct field names matches positionally
      Given config spark.sql.session.timeZone = UTC
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          CAST(CAST(named_struct('b', 1700000000L, 'a', 1) AS STRUCT<a: TIMESTAMP, b: BIGINT>) AS STRING) AS ts_swap,
          CAST(CAST(named_struct('outer', named_struct('b', 1700000000L, 'a', 1)) AS STRUCT<outer: STRUCT<a: TIMESTAMP, b: BIGINT>>) AS STRING) AS nested_ts_swap,
          CAST(CAST(named_struct('b', '06:00:00', 'a', TIME '00:00:02') AS STRUCT<a: STRING, b: TIME>) AS STRING) AS time_swap_keep,
          CAST(CAST(named_struct('b', '06:00:00', 'a', TIME '00:00:02') AS STRUCT<a: TIME, b: STRING>) AS STRING) AS time_swap_conv
        """
      Then query result
        | ts_swap                     | nested_ts_swap                | time_swap_keep       | time_swap_conv       |
        | {2023-11-14 22:13:20, 1}    | {{2023-11-14 22:13:20, 1}}    | {06:00:00, 00:00:02} | {06:00:00, 00:00:02} |

    @spark-4.1
    Scenario: Explicit SQL CAST and TRY_CAST on swapped-name structs with TIME and ARRAY keep positional matching
      Given config spark.sql.session.timeZone = America/New_York
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          CAST(CAST(array(named_struct('b', 1700000000L, 'a', 1)) AS ARRAY<STRUCT<a: TIMESTAMP, b: BIGINT>>) AS STRING) AS arr_ts_swap,
          CAST(TRY_CAST(named_struct('b', 'not-a-time', 'a', TIME '00:00:02') AS STRUCT<a: TIME, b: STRING>) AS STRING) AS try_time_swap,
          CAST(CAST(named_struct('b', TIME '00:00:03.12345678', 'a', TIME '00:00:04') AS STRUCT<a: TIME(6), b: TIME(9)>) AS STRING) AS time_prec_swap
        """
      Then query result
        | arr_ts_swap                | try_time_swap    | time_prec_swap              |
        | [{2023-11-14 17:13:20, 1}] | {null, 00:00:02} | {00:00:03.123456, 00:00:04} |
