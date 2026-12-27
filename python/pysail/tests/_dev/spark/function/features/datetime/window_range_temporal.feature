# SPDX-License-Identifier: Apache-2.0

Feature: Temporal RANGE window frames across timezones, DST transitions, month-end clamping, and NULL orderings
  Validates temporal RANGE window parity for sliding, half-unbounded, and free
  RANGE window frames over TIMESTAMP_LTZ, TIMESTAMP_NTZ, DATE, and TIME across all
  (ASC | DESC) x (NULLS FIRST | NULLS LAST) combinations and non-retractable aggregates.

  Rule: Sliding and half-unbounded RANGE frames handle NULLS FIRST and NULLS LAST accurately

    Scenario Outline: RANGE frames under <order_dir> <null_pos> in <tz> across DST spring-forward
      Given config spark.sql.session.timeZone = <tz>
      When query
        """
        SELECT
          id,
          count(*) OVER (ORDER BY ts <order_dir> <null_pos> RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND INTERVAL 1 DAY FOLLOWING) AS cnt_slide,
          count(*) OVER (ORDER BY ts <order_dir> <null_pos> RANGE BETWEEN UNBOUNDED PRECEDING AND INTERVAL 1 DAY FOLLOWING) AS cnt_unb_pre,
          count(*) OVER (ORDER BY ts <order_dir> <null_pos> RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND UNBOUNDED FOLLOWING) AS cnt_unb_fol,
          sum(v) OVER (ORDER BY ts <order_dir> <null_pos> RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW) AS sum_to_cur
        FROM VALUES
          (1, CAST(NULL AS TIMESTAMP), 10),
          (2, TIMESTAMP '2024-03-09 12:00:00', 20),
          (3, TIMESTAMP '2024-03-10 12:00:00', 30),
          (4, TIMESTAMP '2024-03-11 12:00:00', 40),
          (5, CAST(NULL AS TIMESTAMP), 50)
        AS t(id, ts, v)
        ORDER BY id
        """
      Then query result ordered
        | id | cnt_slide | cnt_unb_pre | cnt_unb_fol | sum_to_cur |
        | 1  | <c1>      | <up1>       | <uf1>       | <s1>       |
        | 2  | <c2>      | <up2>       | <uf2>       | <s2>       |
        | 3  | <c3>      | <up3>       | <uf3>       | <s3>       |
        | 4  | <c4>      | <up4>       | <uf4>       | <s4>       |
        | 5  | <c5>      | <up5>       | <uf5>       | <s5>       |

      Examples:
        | tz                  | order_dir | null_pos    | c1 | up1 | uf1 | s1 | c2 | up2 | uf2 | s2 | c3 | up3 | uf3 | s3 | c4 | up4 | uf4 | s4 | c5 | up5 | uf5 | s5 |
        | America/Los_Angeles | ASC       | NULLS FIRST | 2  | 2   | 5   | 60 | 2  | 4   | 3   | 20 | 3  | 5   | 3   | 50 | 2  | 5   | 2   | 70 | 2  | 2   | 5   | 60 |
        | America/Los_Angeles | ASC       | NULLS LAST  | 2  | 5   | 2   | 60 | 2  | 2   | 5   | 20 | 3  | 3   | 5   | 50 | 2  | 3   | 4   | 70 | 2  | 5   | 2   | 60 |
        | America/Los_Angeles | DESC      | NULLS FIRST | 2  | 2   | 5   | 60 | 2  | 5   | 2   | 50 | 3  | 5   | 3   | 70 | 2  | 4   | 3   | 40 | 2  | 2   | 5   | 60 |
        | America/Los_Angeles | DESC      | NULLS LAST  | 2  | 5   | 2   | 60 | 2  | 3   | 4   | 50 | 3  | 3   | 5   | 70 | 2  | 2   | 5   | 40 | 2  | 5   | 2   | 60 |
        | +05:30:45           | ASC       | NULLS FIRST | 2  | 2   | 5   | 60 | 2  | 4   | 3   | 20 | 3  | 5   | 3   | 50 | 2  | 5   | 2   | 70 | 2  | 2   | 5   | 60 |
        | SystemV/PST8PDT     | ASC       | NULLS LAST  | 2  | 5   | 2   | 60 | 2  | 2   | 5   | 20 | 3  | 3   | 5   | 50 | 2  | 3   | 4   | 70 | 2  | 5   | 2   | 60 |

  Rule: Calendar-day vs elapsed-hour RANGE frames across DST transitions and month-end clamping

    Scenario: INTERVAL 1 DAY vs INTERVAL 23:30 HOUR TO MINUTE RANGE bounds differ across 23-hour DST spring-forward day
      Given config spark.sql.session.timeZone = America/Los_Angeles
      When query
        """
        SELECT
          id,
          count(*) OVER (ORDER BY ts ASC RANGE BETWEEN CURRENT ROW AND INTERVAL '1' DAY FOLLOWING) AS cnt_cal_day,
          count(*) OVER (ORDER BY ts ASC RANGE BETWEEN CURRENT ROW AND INTERVAL '23:30' HOUR TO MINUTE FOLLOWING) AS cnt_23h30m
        FROM VALUES
          (1, TIMESTAMP '2024-03-09 12:00:00'),
          (2, TIMESTAMP '2024-03-10 12:30:00')
        AS t(id, ts)
        ORDER BY id
        """
      Then query result ordered
        | id | cnt_cal_day | cnt_23h30m |
        | 1  | 1           | 2          |
        | 2  | 1           | 1          |

    Scenario: Calendar month-end clamping with non-retractable aggregates (collect_list, collect_set, approx_percentile)
      Given config spark.sql.session.timeZone = America/Los_Angeles
      When query
        """
        SELECT
          id,
          CAST(collect_list(id) OVER (ORDER BY ts ASC RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND INTERVAL 1 MONTH FOLLOWING) AS STRING) AS ids_in_frame,
          approx_percentile(v, 0.5) OVER (ORDER BY ts ASC RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND CURRENT ROW) AS p50_pre,
          size(collect_set(tag) OVER (ORDER BY ts ASC RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND INTERVAL 1 MONTH FOLLOWING)) AS dist_tags
        FROM VALUES
          (1, TIMESTAMP '2024-01-31 12:00:00', 10.0D, 'x'),
          (2, TIMESTAMP '2024-02-29 12:00:00', 20.0D, 'y'),
          (3, TIMESTAMP '2024-03-30 12:00:00', 40.0D, 'x'),
          (4, TIMESTAMP '2024-03-31 12:00:00', 80.0D, 'z')
        AS t(id, ts, v, tag)
        ORDER BY id
        """
      Then query result ordered
        | id | ids_in_frame | p50_pre | dist_tags |
        | 1  | [1, 2]       | 10.0    | 2         |
        | 2  | [1, 2]       | 10.0    | 2         |
        | 3  | [2, 3, 4]    | 20.0    | 3         |
        | 4  | [2, 3, 4]    | 40.0    | 3         |

    Scenario: first_value and last_value with and without IGNORE NULLS over temporal RANGE frame across DST
      Given config spark.sql.session.timeZone = America/Los_Angeles
      When query
        """
        SELECT
          id,
          first_value(v) OVER (ORDER BY ts ASC RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND INTERVAL 1 DAY FOLLOWING) AS fv,
          last_value(v) OVER (ORDER BY ts ASC RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND INTERVAL 1 DAY FOLLOWING) AS lv,
          first_value(v) IGNORE NULLS OVER (ORDER BY ts ASC RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW) AS fv_ign,
          last_value(v) IGNORE NULLS OVER (ORDER BY ts ASC RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND INTERVAL 1 DAY FOLLOWING) AS lv_ign
        FROM VALUES
          (1, TIMESTAMP '2024-03-09 12:00:00', CAST(NULL AS INT)),
          (2, TIMESTAMP '2024-03-10 12:00:00', 20),
          (3, TIMESTAMP '2024-03-11 12:00:00', CAST(NULL AS INT)),
          (4, TIMESTAMP '2024-03-13 12:00:00', 40)
        AS t(id, ts, v)
        ORDER BY id
        """
      Then query result ordered
        | id | fv   | lv   | fv_ign | lv_ign |
        | 1  | NULL | 20   | NULL   | 20     |
        | 2  | NULL | NULL | 20     | 20     |
        | 3  | 20   | NULL | 20     | 20     |
        | 4  | 40   | 40   | 40     | 40     |

  Rule: DATE, TIMESTAMP_NTZ, and TIME RANGE frame boundary rules

    Scenario: DATE and TIMESTAMP_NTZ RANGE frames accept integer day and calendar interval offsets
      When query
        """
        SELECT
          id,
          count(*) OVER (ORDER BY d ASC RANGE BETWEEN 1 PRECEDING AND 2 FOLLOWING) AS c_int_days,
          count(*) OVER (ORDER BY d ASC RANGE BETWEEN INTERVAL '1' MONTH PRECEDING AND CURRENT ROW) AS c_ym,
          count(*) OVER (ORDER BY ntz ASC RANGE BETWEEN INTERVAL '2' HOUR PRECEDING AND INTERVAL '2' HOUR FOLLOWING) AS c_ntz
        FROM VALUES
          (1, DATE '2024-01-31', TIMESTAMP_NTZ '2024-03-10 01:00:00'),
          (2, DATE '2024-02-01', TIMESTAMP_NTZ '2024-03-10 02:30:00'),
          (3, DATE '2024-02-29', TIMESTAMP_NTZ '2024-03-10 04:00:00')
        AS t(id, d, ntz)
        ORDER BY id
        """
      Then query result ordered
        | id | c_int_days | c_ym | c_ntz |
        | 1  | 2          | 1    | 2     |
        | 2  | 2          | 2    | 3     |
        | 3  | 1          | 3    | 2     |

    @spark-4.1
    Scenario: TIME supports free RANGE frames (UNBOUNDED / CURRENT ROW)
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          id,
          count(*) OVER (ORDER BY tm ASC RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS c_peer
        FROM VALUES
          (1, TIME '09:00:00'),
          (2, TIME '09:00:00'),
          (3, TIME '10:30:00')
        AS t(id, tm)
        ORDER BY id
        """
      Then query result ordered
        | id | c_peer |
        | 1  | 2      |
        | 2  | 2      |
        | 3  | 3      |

    @spark-4.1
    Scenario: TIME rejects finite RANGE interval offsets with RANGE_FRAME_INVALID_TYPE
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT count(*) OVER (ORDER BY tm ASC RANGE BETWEEN INTERVAL '1' HOUR PRECEDING AND CURRENT ROW)
        FROM VALUES (TIME '09:00:00') AS t(tm)
        """
      Then query error (?i)(RANGE_FRAME_INVALID_TYPE|DATATYPE_MISMATCH)

    Scenario: Sub-day interval offset on DATE RANGE frame is rejected
      When query
        """
        SELECT count(*) OVER (ORDER BY d ASC RANGE BETWEEN INTERVAL '2' HOUR PRECEDING AND CURRENT ROW)
        FROM VALUES (DATE '2024-01-15') AS t(d)
        """
      Then query error (?i)(RANGE_FRAME_INVALID_TYPE|DATATYPE_MISMATCH)

    Scenario: Mixed RANGE bound types on DATE and TIMESTAMP are rejected with SPECIFIED_WINDOW_FRAME_DIFF_TYPES
      When query
        """
        SELECT count(*) OVER (ORDER BY d ASC RANGE BETWEEN 1 PRECEDING AND INTERVAL '1' DAY FOLLOWING)
        FROM VALUES (DATE '2024-01-15') AS t(d)
        """
      Then query error SPECIFIED_WINDOW_FRAME_DIFF_TYPES
      When query
        """
        SELECT count(*) OVER (ORDER BY ts ASC RANGE BETWEEN INTERVAL '1' DAY PRECEDING AND INTERVAL '2' HOUR FOLLOWING)
        FROM VALUES (TIMESTAMP '2024-03-10 12:00:00') AS t(ts)
        """
      Then query error SPECIFIED_WINDOW_FRAME_DIFF_TYPES
      When query
        """
        SELECT count(*) OVER (ORDER BY ts ASC RANGE BETWEEN INTERVAL '1' DAY PRECEDING AND INTERVAL 24 HOURS FOLLOWING)
        FROM VALUES (TIMESTAMP '2024-03-10 12:00:00') AS t(ts)
        """
      Then query error SPECIFIED_WINDOW_FRAME_DIFF_TYPES

    Scenario: Unordered non-unbounded RANGE frames are rejected with RANGE_FRAME_WITHOUT_ORDER
      When query
        """
        SELECT count(*) OVER (RANGE BETWEEN 1 PRECEDING AND CURRENT ROW)
        FROM VALUES (1) AS t(v)
        """
      Then query error RANGE_FRAME_WITHOUT_ORDER
      When query
        """
        SELECT count(*) OVER (RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
        FROM VALUES (1) AS t(v)
        """
      Then query error RANGE_FRAME_WITHOUT_ORDER

    Scenario: Inverted zero-offset RANGE value bounds are rejected with SPECIFIED_WINDOW_FRAME_WRONG_COMPARISON
      When query
        """
        SELECT count(*) OVER (ORDER BY v ASC RANGE BETWEEN 2 FOLLOWING AND 0 FOLLOWING)
        FROM VALUES (1) AS t(v)
        """
      Then query error SPECIFIED_WINDOW_FRAME_WRONG_COMPARISON
      When query
        """
        SELECT count(*) OVER (ORDER BY v ASC RANGE BETWEEN 0 PRECEDING AND 2 PRECEDING)
        FROM VALUES (1) AS t(v)
        """
      Then query error SPECIFIED_WINDOW_FRAME_WRONG_COMPARISON

  Rule: Advanced RANGE frames: nth_value, conditional sum, percentile, view TZ pinning, physical 24 HOURS, flipped bounds, and projection pruning

    Scenario: nth_value with and without IGNORE NULLS and sliding conditional sum over DST RANGE frame
      Given config spark.sql.session.timeZone = America/Los_Angeles
      When query
        """
        SELECT
          id,
          nth_value(v, 2) OVER (ORDER BY ts ASC RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW) AS nv2,
          nth_value(v, 2) IGNORE NULLS OVER (ORDER BY ts ASC RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW) AS nv2_ign,
          sum(CASE WHEN flag THEN v END) OVER (ORDER BY ts ASC RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW) AS sum_filt
        FROM VALUES
          (1, TIMESTAMP '2024-03-09 12:00:00', 10, true),
          (2, TIMESTAMP '2024-03-10 12:00:00', CAST(NULL AS INT), false),
          (3, TIMESTAMP '2024-03-10 18:00:00', 30, false),
          (4, TIMESTAMP '2024-03-11 12:00:00', 40, true)
        AS t(id, ts, v, flag)
        ORDER BY id
        """
      Then query result ordered
        | id | nv2  | nv2_ign | sum_filt |
        | 1  | NULL | NULL    | 10       |
        | 2  | NULL | NULL    | 10       |
        | 3  | 30   | NULL    | NULL     |
        | 4  | 30   | 40      | 40       |

    Scenario: percentile and percentile_approx with array constant parameters and projection pruning over temporal RANGE
      Given config spark.sql.session.timeZone = America/Los_Angeles
      Given final statement
        """
        DROP VIEW IF EXISTS v_range_pruned
        """
      Given statement
        """
        CREATE OR REPLACE TEMP VIEW v_range_pruned AS
        SELECT
          id,
          unused_str,
          sum(v) OVER (ORDER BY ts ASC RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW) AS s,
          percentile(v, array(0.25, 0.75)) OVER (ORDER BY ts ASC RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW) AS pct,
          percentile_approx(v, array(0.25, 0.75)) OVER (ORDER BY ts ASC RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW) AS apct
        FROM VALUES
          (1, 'drop-a', TIMESTAMP '2024-03-09 12:00:00', 10),
          (2, 'drop-b', TIMESTAMP '2024-03-10 12:00:00', 30)
        AS t(id, unused_str, ts, v)
        """
      When query
        """
        SELECT id, s, pct, apct FROM v_range_pruned ORDER BY id
        """
      Then query result ordered
        | id | s  | pct          | apct     |
        | 1  | 10 | [10.0, 10.0] | [10, 10] |
        | 2  | 40 | [15.0, 25.0] | [10, 30] |

    Scenario: Calendar INTERVAL 24 HOURS, physical sub-day hours, uniform HOUR TO MINUTE bounds, post-flip empty frames, end_bound PRECEDING, and wide DATE
      Given config spark.sql.session.timeZone = America/Los_Angeles
      When query
        """
        SELECT
          id,
          count(*) OVER (ORDER BY ts ASC RANGE BETWEEN CURRENT ROW AND INTERVAL 24 HOURS FOLLOWING) AS cnt_24h,
          count(*) OVER (ORDER BY ts ASC RANGE BETWEEN CURRENT ROW AND INTERVAL '23:30' HOUR TO MINUTE FOLLOWING) AS cnt_23h30m,
          count(*) OVER (ORDER BY ts ASC RANGE BETWEEN INTERVAL '24:00' HOUR TO MINUTE PRECEDING AND INTERVAL '23:30' HOUR TO MINUTE FOLLOWING) AS cnt_hm,
          count(*) OVER (ORDER BY ntz ASC RANGE BETWEEN INTERVAL '1 DAY -36 HOURS' PRECEDING AND CURRENT ROW) AS cnt_flipped_empty,
          count(*) OVER (ORDER BY ntz ASC RANGE BETWEEN INTERVAL 2 DAY PRECEDING AND INTERVAL 1 DAY PRECEDING) AS cnt_end_pre,
          count(*) OVER (ORDER BY wide_d ASC RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND INTERVAL 1 DAY FOLLOWING) AS cnt_wide_d
        FROM VALUES
          (1, TIMESTAMP '2024-03-09 12:00:00', TIMESTAMP_NTZ '2024-03-09 12:00:00', DATE '+200000-01-01'),
          (2, TIMESTAMP '2024-03-10 12:30:00', TIMESTAMP_NTZ '2024-03-10 12:00:00', DATE '+200000-01-02'),
          (3, TIMESTAMP '2024-03-11 12:00:00', TIMESTAMP_NTZ '2024-03-11 12:00:00', DATE '+200000-01-05')
        AS t(id, ts, ntz, wide_d)
        ORDER BY id
        """
      Then query result ordered
        | id | cnt_24h | cnt_23h30m | cnt_hm | cnt_flipped_empty | cnt_end_pre | cnt_wide_d |
        | 1  | 1       | 2          | 2      | 0                 | 0           | 2          |
        | 2  | 2       | 2          | 2      | 0                 | 1           | 2          |
        | 3  | 1       | 1          | 2      | 0                 | 2           | 1          |

    Scenario: DATE constant-day RANGE frames near and beyond 6-digit proleptic year bounds remain exact
      When query
        """
        SELECT
          id,
          SUM(1) OVER (ORDER BY d_straddle RANGE BETWEEN 10 PRECEDING AND 10 FOLLOWING) AS cnt_straddle,
          SUM(1) OVER (ORDER BY d_beyond RANGE BETWEEN 10 PRECEDING AND 10 FOLLOWING) AS cnt_beyond_10,
          SUM(1) OVER (ORDER BY d_beyond RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS cnt_beyond_1,
          SUM(v) OVER (ORDER BY d_pos_wide RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW) AS sum_pos_wide,
          SUM(v) OVER (ORDER BY d_neg_wide RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS sum_neg_wide
        FROM VALUES
          (1, date_add(DATE '1970-01-01', 95026231), date_add(DATE '1970-01-01', 100000000), DATE '+400000-01-01', DATE '-300000-01-01', 10),
          (2, date_add(DATE '1970-01-01', 95026236), date_add(DATE '1970-01-01', 100000001), DATE '+400000-01-02', DATE '-300000-01-02', 20),
          (3, date_add(DATE '1970-01-01', 95026251), date_add(DATE '1970-01-01', 100000015), DATE '+400000-01-05', DATE '-300000-01-05', 30)
        AS t(id, d_straddle, d_beyond, d_pos_wide, d_neg_wide, v)
        ORDER BY id
        """
      Then query result ordered
        | id | cnt_straddle | cnt_beyond_10 | cnt_beyond_1 | sum_pos_wide | sum_neg_wide |
        | 1  | 2            | 2             | 2            | 10           | 10           |
        | 2  | 2            | 2             | 2            | 30           | 30           |
        | 3  | 1            | 1             | 1            | 30           | 30           |

    Scenario: Temp views pin RANGE window timezone (DST view under UTC and UTC view under DST) and preserve dynamic window args
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        DROP VIEW IF EXISTS v_range_la
        """
      Given final statement
        """
        DROP VIEW IF EXISTS v_range_utc
        """
      Given statement
        """
        SET TIME ZONE 'America/Los_Angeles'
        """
      Given statement
        """
        CREATE OR REPLACE TEMP VIEW v_range_la AS
        SELECT
          id,
          count(*) OVER (ORDER BY ts ASC RANGE BETWEEN CURRENT ROW AND INTERVAL '1' DAY FOLLOWING) AS la_day,
          nth_value(id, 1 + 1) OVER (ORDER BY ts ASC RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS nv_expr,
          ntile(1 + 1) OVER (ORDER BY ts ASC) AS nt_expr,
          lag(id, 1 + 1) OVER (ORDER BY ts ASC) AS lag_expr
        FROM VALUES
          (1, TIMESTAMP '2024-03-09 12:00:00'),
          (2, TIMESTAMP '2024-03-10 12:30:00')
        AS t(id, ts)
        """
      Given statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        CREATE OR REPLACE TEMP VIEW v_range_utc AS
        SELECT
          id,
          count(*) OVER (ORDER BY ts ASC RANGE BETWEEN CURRENT ROW AND INTERVAL '1' DAY FOLLOWING) AS utc_day,
          count(*) OVER (ORDER BY ts ASC RANGE BETWEEN CURRENT ROW AND INTERVAL 24 HOURS FOLLOWING) AS utc_24h
        FROM VALUES
          (1, timestamp_seconds(1709996400)),
          (2, timestamp_seconds(1710081000))
        AS t(id, ts)
        """
      When query
        """
        SELECT id, la_day, nv_expr, nt_expr, lag_expr FROM v_range_la ORDER BY id
        """
      Then query result ordered
        | id | la_day | nv_expr | nt_expr | lag_expr |
        | 1  | 1      | 2       | 1       | NULL     |
        | 2  | 1      | 2       | 2       | NULL     |
      Given statement
        """
        SET TIME ZONE 'America/Los_Angeles'
        """
      When query
        """
        SELECT id, utc_day, utc_24h FROM v_range_utc ORDER BY id
        """
      Then query result ordered
        | id | utc_day | utc_24h |
        | 1  | 2       | 2       |
        | 2  | 1       | 1       |

    # Intentional fix over JVM Spark's one-way iterator bug (WindowFunctionFrame.scala:493-510):
    # across a DST fall-back overlap, adding a calendar day to the second overlap instant moves the
    # window lower bound backward in UTC ticks relative to the prior row; Sail re-checks start monotonicity.
    @sail-only
    Scenario: DST fall-back calendar-day RANGE window accurately handles non-monotone lower bound
      Given config spark.sql.session.timeZone = America/Los_Angeles
      When query
        """
        SELECT
          id,
          count(*) OVER (ORDER BY ts ASC RANGE BETWEEN INTERVAL '1' DAY PRECEDING AND CURRENT ROW) AS cnt_fallback
        FROM VALUES
          (1, TIMESTAMP '2024-11-02 01:15:00'),
          (2, timestamp_seconds(1730623500)),
          (3, timestamp_seconds(1730624400))
        AS t(id, ts)
        ORDER BY id
        """
      Then query result ordered
        | id | cnt_fallback |
        | 1  | 1            |
        | 2  | 1            |
        | 3  | 3            |

  Rule: Distributed IGNORE NULLS nth_value and co-located mixed ASC/DESC collect_list over temporal RANGE frames

    Scenario: Distributed nth_value IGNORE NULLS across sub-day DST, calendar-day DST, fixed-offset, DATE, and TIMESTAMP_NTZ RANGE frames
      Given config spark.sql.session.timeZone = America/Los_Angeles
      When query
        """
        SELECT
          /*+ REPARTITION(2, grp) */
          id,
          nth_value(v, 2) IGNORE NULLS OVER (
            PARTITION BY grp ORDER BY ts ASC
            RANGE BETWEEN INTERVAL 2 HOURS PRECEDING AND CURRENT ROW
          ) AS nth_subday_ign,
          nth_value(v, 2) IGNORE NULLS OVER (
            PARTITION BY grp ORDER BY ts ASC
            RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW
          ) AS nth_calday_ign,
          nth_value(v, 2) IGNORE NULLS OVER (
            PARTITION BY grp ORDER BY d ASC
            RANGE BETWEEN 2 PRECEDING AND CURRENT ROW
          ) AS nth_date_ign,
          nth_value(v, 2) IGNORE NULLS OVER (
            PARTITION BY grp ORDER BY ntz ASC
            RANGE BETWEEN INTERVAL 1 HOUR PRECEDING AND CURRENT ROW
          ) AS nth_ntz_ign
        FROM VALUES
          (1, 'g', TIMESTAMP '2024-03-10 01:00:00', DATE '2024-03-09', TIMESTAMP_NTZ '2024-03-10 01:00:00', 10),
          (2, 'g', TIMESTAMP '2024-03-10 01:30:00', DATE '2024-03-10', TIMESTAMP_NTZ '2024-03-10 01:30:00', CAST(NULL AS INT)),
          (3, 'g', TIMESTAMP '2024-03-10 03:30:00', DATE '2024-03-11', TIMESTAMP_NTZ '2024-03-10 02:00:00', 30),
          (4, 'g', TIMESTAMP '2024-03-11 03:00:00', DATE '2024-03-12', TIMESTAMP_NTZ '2024-03-10 02:30:00', 40)
        AS t(id, grp, ts, d, ntz, v)
        ORDER BY id
        """
      Then query result ordered
        | id | nth_subday_ign | nth_calday_ign | nth_date_ign | nth_ntz_ign |
        | 1  | NULL           | NULL           | NULL         | NULL        |
        | 2  | NULL           | NULL           | NULL         | NULL        |
        | 3  | 30             | 30             | 30           | 30          |
        | 4  | NULL           | 40             | 40           | 40          |
      Given config spark.sql.session.timeZone = +05:30:45
      When query
        """
        SELECT
          /*+ REPARTITION(2, grp) */
          id,
          nth_value(v, 2) IGNORE NULLS OVER (
            PARTITION BY grp ORDER BY ts ASC
            RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW
          ) AS nth_fixed_asc,
          nth_value(v, 2) IGNORE NULLS OVER (
            PARTITION BY grp ORDER BY ts DESC
            RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW
          ) AS nth_fixed_desc
        FROM VALUES
          (1, 'g', TIMESTAMP '2024-03-09 12:00:00', 10),
          (2, 'g', TIMESTAMP '2024-03-10 00:00:00', CAST(NULL AS INT)),
          (3, 'g', TIMESTAMP '2024-03-10 12:00:00', 30)
        AS t(id, grp, ts, v)
        ORDER BY id
        """
      Then query result ordered
        | id | nth_fixed_asc | nth_fixed_desc |
        | 1  | NULL          | 10             |
        | 2  | NULL          | NULL           |
        | 3  | 30            | NULL           |

    Scenario: Co-located mixed ASC and DESC collect_list over DATE, TIMESTAMP_NTZ, and TIMESTAMP_LTZ RANGE frames
      Given config spark.sql.session.timeZone = America/Los_Angeles
      When query
        """
        SELECT
          /*+ REPARTITION(2, grp) */
          id,
          CAST(collect_list(id) OVER (
            PARTITION BY grp ORDER BY ts ASC
            RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND INTERVAL 1 DAY FOLLOWING
          ) AS STRING) AS ltz_asc,
          CAST(collect_list(id) OVER (
            PARTITION BY grp ORDER BY ts DESC
            RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND INTERVAL 1 DAY FOLLOWING
          ) AS STRING) AS ltz_desc,
          CAST(collect_list(id) OVER (
            PARTITION BY grp ORDER BY d ASC
            RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND INTERVAL 1 DAY FOLLOWING
          ) AS STRING) AS d_asc,
          CAST(collect_list(id) OVER (
            PARTITION BY grp ORDER BY d DESC
            RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND INTERVAL 1 DAY FOLLOWING
          ) AS STRING) AS d_desc,
          CAST(collect_list(id) OVER (
            PARTITION BY grp ORDER BY ntz ASC
            RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND INTERVAL 1 DAY FOLLOWING
          ) AS STRING) AS ntz_asc,
          CAST(collect_list(id) OVER (
            PARTITION BY grp ORDER BY ntz DESC
            RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND INTERVAL 1 DAY FOLLOWING
          ) AS STRING) AS ntz_desc
        FROM VALUES
          (1, 'g', TIMESTAMP '2024-03-09 12:00:00', DATE '2024-03-09', TIMESTAMP_NTZ '2024-03-09 12:00:00'),
          (2, 'g', TIMESTAMP '2024-03-10 12:00:00', DATE '2024-03-10', TIMESTAMP_NTZ '2024-03-10 12:00:00'),
          (3, 'g', TIMESTAMP '2024-03-11 12:00:00', DATE '2024-03-11', TIMESTAMP_NTZ '2024-03-11 12:00:00')
        AS t(id, grp, ts, d, ntz)
        ORDER BY id
        """
      Then query result ordered
        | id | ltz_asc   | ltz_desc  | d_asc     | d_desc    | ntz_asc   | ntz_desc  |
        | 1  | [1, 2]    | [2, 1]    | [1, 2]    | [2, 1]    | [1, 2]    | [2, 1]    |
        | 2  | [1, 2, 3] | [3, 2, 1] | [1, 2, 3] | [3, 2, 1] | [1, 2, 3] | [3, 2, 1] |
        | 3  | [2, 3]    | [3, 2]    | [2, 3]    | [3, 2]    | [2, 3]    | [3, 2]    |

    Scenario: Multi-batch bounded streaming execution over >8192 rows across DST spring-forward
      Given config spark.sql.session.timeZone = America/Los_Angeles
      When query
        """
        WITH base AS (
          SELECT
            id,
            timestamp_seconds(1709971200L + id * 60L) AS ts,
            CASE WHEN id % 3 = 0 THEN CAST(NULL AS LONG) ELSE id END AS v
          FROM range(0, 10000)
        ),
        win AS (
          SELECT
            id,
            count(*) OVER (ORDER BY ts ASC RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW) AS cnt_pre,
            count(*) OVER (ORDER BY ts ASC RANGE BETWEEN INTERVAL 1 HOUR PRECEDING AND INTERVAL 1 HOUR FOLLOWING) AS cnt_slide,
            nth_value(v, 2) IGNORE NULLS OVER (ORDER BY ts ASC RANGE BETWEEN INTERVAL 5 MINUTES PRECEDING AND CURRENT ROW) AS nth2_ign
          FROM base
        )
        SELECT id, cnt_pre, cnt_slide, nth2_ign
        FROM win
        WHERE id IN (0, 1620, 9999)
        ORDER BY id
        """
      Then query result ordered
        | id   | cnt_pre | cnt_slide | nth2_ign |
        | 0    | 1       | 61        | NULL     |
        | 1620 | 1381    | 121       | 1616     |
        | 9999 | 1441    | 61        | 9995     |

    Scenario: Multi-batch TIMESTAMP_NTZ 1 MONTH PRECEDING retains non-monotone month-end clamped prefix rows
      When query
        """
        WITH base AS (
          SELECT
            id,
            CASE
              WHEN id = 0 THEN TIMESTAMP_NTZ '2023-02-28 08:00:00'
              WHEN id <= 9000 THEN TIMESTAMP_NTZ '2023-03-28 23:00:00'
              ELSE TIMESTAMP_NTZ '2023-03-31 00:00:00'
            END AS ntz,
            CASE
              WHEN id = 0 THEN 100000L
              WHEN id <= 9000 THEN 1L
              ELSE 7L
            END AS v
          FROM range(0, 9002)
        ),
        win AS (
          SELECT
            id,
            sum(v) OVER (ORDER BY ntz ASC RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND CURRENT ROW) AS s
          FROM base
        )
        SELECT id, s
        FROM win
        WHERE id IN (0, 1, 9001)
        ORDER BY id
        """
      Then query result ordered
        | id   | s      |
        | 0    | 100000 |
        | 1    | 9000   |
        | 9001 | 109007 |
