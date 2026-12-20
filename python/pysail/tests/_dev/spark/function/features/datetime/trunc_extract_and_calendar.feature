# SPDX-License-Identifier: Apache-2.0

Feature: Truncation, extraction, calendar helpers, timestampadd/diff, months_between, sequence, and window
  Validates date_trunc / trunc / time_trunc / time_diff, complete EXTRACT /
  date_part matrix (YEAROFWEEK, TIME(p) Decimal(2+p,p), DATE midnight DST HOUR, interval
  Int8/Int32 fields, NULL field), wide-year last_day/next_day/year, timestampadd physical
  vs calendar DST rules, timestampdiff, datediff, months_between, sequence, and window.

  Rule: date_trunc, trunc, time_trunc, and time_diff across DST overlaps and mixed TIME precisions

    Scenario: date_trunc preserves distinct first and second instants across DST fall-back overlap
      Given config spark.sql.session.timeZone = America/Los_Angeles
      When query
        """
        SELECT
          u,
          unix_seconds(date_trunc(u, timestamp_seconds(1730622600))) AS first_overlap_s,
          unix_seconds(date_trunc(u, timestamp_seconds(1730626200))) AS second_overlap_s
        FROM VALUES ('HOUR'), ('DAY') AS t(u)
        ORDER BY u
        """
      Then query result ordered
        | u    | first_overlap_s | second_overlap_s |
        | DAY  | 1730617200      | 1730617200       |
        | HOUR | 1730620800      | 1730624400       |

    Scenario: date_trunc and trunc return NULL on unknown or sub-minimum units and handle wide dates
      When query
        """
        SELECT
          date_trunc('century', TIMESTAMP '2024-05-19 10:20:30') AS dt_unknown,
          trunc(DATE '2024-05-19', 'HOUR') AS tr_sub_min,
          trunc(DATE '+400000-02-20', 'MM') AS tr_wide_mm,
          last_day(DATE '+400000-02-10') AS ld_wide_leap,
          next_day(DATE '+400000-02-10', 'Fri') AS nd_wide
        """
      Then query result
        | dt_unknown | tr_sub_min | tr_wide_mm    | ld_wide_leap  | nd_wide       |
        | NULL       | NULL       | +400000-02-01 | +400000-02-29 | +400000-02-11 |

    @spark-4.1
    Scenario: time_trunc preserves input TIME precision including TIME(7) and TIME(8) and time_diff handles mixed precisions
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          time_trunc('MILLISECOND', CAST(TIME '14:30:45' AS TIME(0))) AS tt_finer_t0,
          time_trunc('SECOND', TIME '12:34:56.1234567') AS tt_t7,
          time_trunc('MILLISECOND', TIME '12:34:56.12345678') AS tt_t8,
          time_trunc('MINUTE', TIME '14:30:45.123456789') AS tt_t9,
          time_diff('MILLISECOND', CAST(TIME '10:00:00' AS TIME(0)), TIME '10:00:01.234567891') AS td_mixed
        """
      Then query schema
        """
        root
         |-- tt_finer_t0: time(0) (nullable = true)
         |-- tt_t7: time(7) (nullable = true)
         |-- tt_t8: time(8) (nullable = true)
         |-- tt_t9: time(9) (nullable = true)
         |-- td_mixed: long (nullable = true)
        """
      And query result
        | tt_finer_t0 | tt_t7    | tt_t8        | tt_t9    | td_mixed |
        | 14:30:45    | 12:34:56 | 12:34:56.123 | 14:30:00 | 1234     |

    @spark-4.1
    Scenario: time_diff rejects invalid non-ASCII unit with INVALID_PARAMETER_VALUE.TIME_UNIT
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT time_diff('MİLLİSECOND', TIME '00:00:00', TIME '00:00:01')
        """
      Then query error (?i)INVALID_PARAMETER_VALUE\.TIME_UNIT

  Rule: EXTRACT and date_part return types and session-timezone coercions

    @spark-4.1
    Scenario: EXTRACT return types match Spark 4.3.0 across DATE midnight DST, TIME(p), intervals, and NULL field
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.session.timeZone = America/Sao_Paulo
      When query
        """
        SELECT
          EXTRACT(YEAROFWEEK FROM DATE '2021-01-01') AS yow,
          EXTRACT(HOUR FROM DATE '2018-11-04') AS midnight_dst_hour,
          EXTRACT(SECOND FROM CAST(TIME '14:30:45' AS TIME(0))) AS sec_t0,
          EXTRACT(SECOND FROM CAST(TIME '14:30:45.123' AS TIME(3))) AS sec_t3,
          EXTRACT(SECOND FROM TIME '14:30:45.123456') AS sec_t6,
          EXTRACT(SECOND FROM TIME '14:30:45.123456789') AS sec_t9,
          second(TIME '14:30:45.123456789') AS fn_sec_int,
          EXTRACT(MONTH FROM INTERVAL '2-05' YEAR TO MONTH) AS iv_month_i8,
          EXTRACT(HOUR FROM INTERVAL '12 03:04:05.678901' DAY TO SECOND) AS iv_hour_i8,
          date_part(CAST(NULL AS STRING), TIMESTAMP '2024-01-15 10:20:30') AS null_field
        """
      Then query column types
        | column            | type          |
        | yow               | int           |
        | midnight_dst_hour | int           |
        | sec_t0            | decimal(2,0)  |
        | sec_t3            | decimal(5,3)  |
        | sec_t6            | decimal(8,6)  |
        | sec_t9            | decimal(11,9) |
        | fn_sec_int        | int           |
        | iv_month_i8       | tinyint       |
        | iv_hour_i8        | tinyint       |
        | null_field        | double        |
      And query result
        | yow  | midnight_dst_hour | sec_t0 | sec_t3 | sec_t6    | sec_t9       | fn_sec_int | iv_month_i8 | iv_hour_i8 | null_field |
        | 2020 | 1                 | 45     | 45.123 | 45.123456 | 45.123456789 | 45         | 5           | 3          | NULL       |

  Rule: timestampadd, timestampdiff, datediff, months_between, sequence, and window

    Scenario: timestampadd distinguishes physical 24 HOURS from 1 calendar DAY across DST and preserves NTZ
      Given config spark.sql.session.timeZone = America/Los_Angeles
      Given config spark.sql.timestampType = TIMESTAMP_NTZ
      When query
        """
        SELECT
          unix_seconds(timestampadd(HOUR, 24, TIMESTAMP_LTZ '2024-03-09 12:00:00')) - unix_seconds(TIMESTAMP_LTZ '2024-03-09 12:00:00') AS elapsed_24h_s,
          unix_seconds(timestampadd(DAY, 1, TIMESTAMP_LTZ '2024-03-09 12:00:00')) - unix_seconds(TIMESTAMP_LTZ '2024-03-09 12:00:00') AS cal_1d_s,
          typeof(timestampadd(HOUR, 2, TIMESTAMP_NTZ '2024-03-10 01:00:00')) AS ntz_type,
          typeof(timestampadd(HOUR, 2, DATE '2024-03-10')) AS date_to_ltz_type
        """
      Then query result
        | elapsed_24h_s | cal_1d_s | ntz_type      | date_to_ltz_type |
        | 86400         | 82800    | timestamp_ntz | timestamp        |

    Scenario: timestampdiff, 2-arg datediff Int32, months_between NULL roundOff, add_months, and sub-minute sequence
      Given config spark.sql.session.timeZone = +05:30:45
      When query
        """
        SELECT
          timestampdiff(MONTH, TIMESTAMP '2024-01-31 12:00:00', TIMESTAMP '2024-02-29 12:00:00') AS tdiff_jan31_feb29,
          timestampdiff(MONTH, TIMESTAMP '2024-01-29 12:00:00', TIMESTAMP '2024-02-29 12:00:00') AS tdiff_jan29_feb29,
          timestampdiff(YEAR, TIMESTAMP '-100000-01-01 00:00:00', TIMESTAMP '+100000-01-01 00:00:00') AS tdiff_wide_y,
          typeof(datediff(DATE '2024-03-15', DATE '2024-03-10')) AS ddiff_type,
          months_between(TIMESTAMP '2024-03-15 12:00:00', TIMESTAMP '2024-01-01 00:00:00', true) AS mb_round,
          months_between(TIMESTAMP '2024-03-15 12:00:00', TIMESTAMP '2024-01-01 00:00:00', CAST(NULL AS BOOLEAN)) AS mb_null,
          add_months(DATE '2024-01-31', '1') AS add_m_str,
          size(sequence(TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-01-03 00:00:00', INTERVAL 1 DAY)) AS seq_len
        """
      Then query result
        | tdiff_jan31_feb29 | tdiff_jan29_feb29 | tdiff_wide_y | ddiff_type | mb_round   | mb_null | add_m_str  | seq_len |
        | 0                 | 1                 | 200000       | int        | 2.46774194 | NULL    | 2024-02-29 | 3       |

    Scenario: window bucket grouping returns expected window struct and window_time
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT
          window,
          window_time(window) AS wt
        FROM (
          SELECT window(ts, '5 minutes') AS window, count(*) AS cnt
          FROM (SELECT TIMESTAMP '2024-01-15 10:02:00' AS ts)
          GROUP BY window(ts, '5 minutes')
        )
        """
      Then query result
        | window                                      | wt                         |
        | {2024-01-15 10:00:00, 2024-01-15 10:05:00} | 2024-01-15 10:04:59.999999 |

    @sail-only
    Scenario: Dynamic column unit in trunc and foldable duration expression in window
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT
          CAST(trunc(DATE '2024-05-15', fmt) AS STRING) AS tr_dyn,
          CAST(window(TIMESTAMP '2024-01-15 10:02:00', concat('5', ' minutes')).start AS STRING) AS win_start
        FROM VALUES ('MM') AS t(fmt)
        """
      Then query result
        | tr_dyn     | win_start           |
        | 2024-05-01 | 2024-01-15 10:00:00 |
