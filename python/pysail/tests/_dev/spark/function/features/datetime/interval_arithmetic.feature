# SPDX-License-Identifier: Apache-2.0

Feature: Interval parsing, temporal + / - / try_add / try_subtract, and Interval * / div arithmetic
  Validates Milestone M3 interval grammar and error classes, DATE / TIMESTAMP / TIME / STRING
  interval addition and subtraction across DST transitions, and unified IntervalMultiply /
  IntervalDivide / Div behavior across ANSI and CalendarInterval types.

  Rule: Interval literal validation and qualified field bounds

    Scenario Outline: Malformed interval literal <expr> raises expected Spark error class
      When query
        """
        SELECT <expr>
        """
      Then query error <error>

      Examples:
        | expr                                     | error                                         |
        | INTERVAL 1.5 HOURS                       | (?i)INVALID_FRACTION                          |
        | INTERVAL 1.1234567891 SECONDS            | (?i)INVALID_PRECISION                         |
        | INTERVAL 1 NANOSECONDS                   | (?i)INVALID_UNIT                              |
        | INTERVAL '1' YEAR TO DAY                 | (?i)UNSUPPORTED_FROM_TO_EXPRESSION            |
        | INTERVAL '1 25:00:00' DAY TO SECOND      | (?i)(INVALID_INTERVAL_FORMAT\|ILLEGAL_ARGUMENT\|25) |

  Rule: DATE, TIMESTAMP, and STRING interval arithmetic in session timezone

    Scenario: DATE + DayTimeInterval(DAY) stays DATE while sub-day DayTimeInterval promotes to TIMESTAMP_LTZ
      Given config spark.sql.session.timeZone = America/Los_Angeles
      Given config spark.sql.timestampType = TIMESTAMP_NTZ
      When query
        """
        SELECT
          typeof(DATE '2024-03-10' + INTERVAL '1' DAY) AS day_type,
          DATE '2024-03-10' + INTERVAL '1' DAY AS day_add,
          typeof(DATE '2024-03-10' + INTERVAL '02:30:00' HOUR TO SECOND) AS subday_type,
          CAST(DATE '2024-03-10' + INTERVAL '02:30:00' HOUR TO SECOND AS STRING) AS subday_dst_gap,
          DATE '2024-03-15' - DATE '2024-03-10' AS d_sub_d,
          '2024-03-15' - DATE '2024-03-10' AS str_sub_d
        """
      Then query result
        | day_type | day_add    | subday_type | subday_dst_gap      | d_sub_d         | str_sub_d       |
        | date     | 2024-03-11 | timestamp   | 2024-03-10 03:30:00 | INTERVAL '5' DAY | INTERVAL '5' DAY |

    Scenario: DATE + CalendarInterval with microseconds differs between ANSI, Legacy, and try_add
      Given config spark.sql.session.timeZone = America/Los_Angeles
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT
          DATE '2024-01-15' + make_interval(0, 0, 0, 1, 30, 0, 0) AS legacy_add,
          try_add(DATE '2024-01-15', make_interval(0, 0, 0, 1, 2, 0, 0)) AS try_add_us
        """
      Then query result
        | legacy_add | try_add_us |
        | 2024-01-17 | NULL       |

    Scenario: ANSI DATE + CalendarInterval with nonzero microseconds raises INVALID_INTERVAL_WITH_MICROSECONDS_ADDITION
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT DATE '2024-01-15' + make_interval(0, 0, 0, 1, 2, 0, 0)
        """
      Then query error (?i)INVALID_INTERVAL_WITH_MICROSECONDS_ADDITION

    Scenario: TIMESTAMP - DATE localizes DATE at midnight in session timezone across midnight DST spring-forward
      Given config spark.sql.session.timeZone = America/Sao_Paulo
      When query
        """
        SELECT
          TIMESTAMP '2018-11-04 02:00:00' - DATE '2018-11-04' AS ts_minus_midnight_dst_date,
          '2018-11-04 02:00:00' + INTERVAL '1' HOUR AS str_plus_hour
        """
      Then query result
        | ts_minus_midnight_dst_date          | str_plus_hour       |
        | INTERVAL '0 01:00:00' DAY TO SECOND | 2018-11-04 03:00:00 |

  Rule: TIME interval addition and subtraction

    @spark-4.1
    Scenario: TIME +/- DayTimeInterval widens precision, returns NULL in try_add/try_subtract on overflow, and subtracts in nanoseconds
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          TIME '10:00:00' + INTERVAL '02:30' HOUR TO MINUTE AS t_add,
          TIME '10:00:00.123456789' - INTERVAL '1' SECOND AS t9_sub,
          try_add(TIME '23:00:00', INTERVAL '2' HOUR) AS try_ovf,
          try_subtract(TIME '01:00:00', INTERVAL '2' HOUR) AS try_und,
          TIME '00:00:01.000000400' - TIME '00:00:00.000000900' AS sub_ns_trunc,
          '14:30:00.123456789' - TIME '14:30:00.000000000' AS str_sub_t6
        """
      Then query result
        | t_add    | t9_sub             | try_ovf | try_und | sub_ns_trunc                              | str_sub_t6                                |
        | 12:30:00 | 09:59:59.123456789 | NULL    | NULL    | INTERVAL '00:00:00.999999' HOUR TO SECOND | INTERVAL '00:00:00.123456' HOUR TO SECOND |

    @spark-4.1
    Scenario: TIME + DayTimeInterval outside [00:00:00, 24:00:00) raises DATETIME_OVERFLOW even when ANSI is false
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT TIME '23:00:00' + INTERVAL '2' HOUR
        """
      Then query error (?i)DATETIME_OVERFLOW

  Rule: Interval multiplication, division, try_multiply, try_divide, and div

    Scenario: ANSI and CalendarInterval multiplication and division preserve Spark rounding and qualifier rules
      When query
        """
        SELECT
          typeof(INTERVAL '3' MONTH / 2) AS ym_div_type,
          INTERVAL '3' MONTH / 2 AS ym_div_half_up,
          typeof(INTERVAL '1' DAY / 2) AS dt_div_type,
          INTERVAL '1' DAY / 2 AS dt_div_12h,
          CAST(make_interval(0, 3, 0, 1, 0, 0, 0) / 2 AS STRING) AS cal_div_frac_day,
          try_divide(INTERVAL '1' DAY, 0) AS try_div_zero,
          INTERVAL '10' DAY div INTERVAL '3' DAY AS dt_div_int,
          abs(INTERVAL '-2-03' YEAR TO MONTH) AS abs_ym
        """
      Then query result
        | ym_div_type            | ym_div_half_up              | dt_div_type            | dt_div_12h                          | cal_div_frac_day  | try_div_zero | dt_div_int | abs_ym                       |
        | interval year to month | INTERVAL '0-2' YEAR TO MONTH | interval day to second | INTERVAL '0 12:00:00' DAY TO SECOND | 1 months 12 hours | NULL         | 3          | INTERVAL '2-3' YEAR TO MONTH |

    Scenario: ANSI interval division by zero raises INTERVAL_DIVIDED_BY_ZERO even when ANSI mode is false
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT INTERVAL '1' DAY / 0
        """
      Then query error (?i)INTERVAL_DIVIDED_BY_ZERO

    Scenario: Commuted Numeric / Interval is rejected at analysis
      When query
        """
        SELECT 10 / INTERVAL '1' DAY
        """
      Then query error (?i)DATATYPE_MISMATCH
