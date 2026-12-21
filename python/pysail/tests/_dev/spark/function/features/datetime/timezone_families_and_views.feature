# SPDX-License-Identifier: Apache-2.0

Feature: Timezone families, Arrow wire labels, view scoping, container casts, and correlated subqueries
  Covers canonical TIMESTAMP_LTZ behavior across fixed offsets, sub-minute offsets,
  ZoneId.SHORT_IDS, SystemV zones, skipped days, historical LMT, post-2099 rules,
  outbound Arrow wire labels, temporary view timezone/ANSI pinning (including CTEs),
  parent-null container cast masking, concat/concat_ws, CSV/JSON table timezones, and
  correlated temporal subqueries.

  Rule: Timezone families distinguish fixed SHORT_IDS and SystemV zones from DST-observing zones

    Scenario Outline: Session timezone <tz> renders winter and summer UTC instants accurately
      Given config spark.sql.session.timeZone = <tz>
      When query
        """
        SELECT
          CAST(timestamp_micros(1705320000000000L) AS STRING) AS jan_2024,
          CAST(timestamp_micros(1721044800000000L) AS STRING) AS jul_2024
        """
      Then query result
        | jan_2024   | jul_2024   |
        | <jan_2024> | <jul_2024> |

      Examples:
        | tz                  | jan_2024            | jul_2024            |
        | UTC                 | 2024-01-15 12:00:00 | 2024-07-15 12:00:00 |
        | Z                   | 2024-01-15 12:00:00 | 2024-07-15 12:00:00 |
        | UT                  | 2024-01-15 12:00:00 | 2024-07-15 12:00:00 |
        | +05:30:45           | 2024-01-15 17:30:45 | 2024-07-15 17:30:45 |
        | UTC+05:30:45        | 2024-01-15 17:30:45 | 2024-07-15 17:30:45 |
        | GMT-04:15:30        | 2024-01-15 07:44:30 | 2024-07-15 07:44:30 |
        | +18:00              | 2024-01-16 06:00:00 | 2024-07-16 06:00:00 |
        | -18:00              | 2024-01-14 18:00:00 | 2024-07-14 18:00:00 |
        | EST                 | 2024-01-15 07:00:00 | 2024-07-15 07:00:00 |
        | MST                 | 2024-01-15 05:00:00 | 2024-07-15 05:00:00 |
        | HST                 | 2024-01-15 02:00:00 | 2024-07-15 02:00:00 |
        | PST                 | 2024-01-15 04:00:00 | 2024-07-15 05:00:00 |
        | CST                 | 2024-01-15 06:00:00 | 2024-07-15 07:00:00 |
        | IST                 | 2024-01-15 17:30:00 | 2024-07-15 17:30:00 |
        | SystemV/EST5        | 2024-01-15 07:00:00 | 2024-07-15 07:00:00 |
        | SystemV/PST8        | 2024-01-15 04:00:00 | 2024-07-15 04:00:00 |
        | SystemV/EST5EDT     | 2024-01-15 07:00:00 | 2024-07-15 08:00:00 |
        | SystemV/PST8PDT     | 2024-01-15 04:00:00 | 2024-07-15 05:00:00 |
        | America/Los_Angeles | 2024-01-15 04:00:00 | 2024-07-15 05:00:00 |
        | Australia/Sydney    | 2024-01-15 23:00:00 | 2024-07-15 22:00:00 |

    Scenario: Historical 1974 energy-crisis SystemV DST, pre-1900 LMT, and post-2099 rules
      Given config spark.sql.session.timeZone = SystemV/PST8PDT
      When query
        """
        SELECT
          CAST(timestamp_micros(127483200000000L) AS STRING) AS sysv_1974_jan15,
          CAST(timestamp_micros(5697139200000000L) AS STRING) AS sysv_2150_jul15,
          date_format(timestamp_micros(-2824555200000000L), 'yyyy-MM-dd HH:mm:ss') AS sysv_1880
        """
      Then query result
        | sysv_1974_jan15     | sysv_2150_jul15     | sysv_1880           |
        | 1974-01-15 05:00:00 | 2150-07-14 19:40:00 | 1880-06-29 01:20:00 |

    Scenario: Pacific/Apia skipped calendar day 2011-12-30 preserves exact comparison and date casting
      Given config spark.sql.session.timeZone = Pacific/Apia
      When query
        """
        SELECT
          id,
          CAST(ts AS DATE) = DATE '2011-12-30' AS eq_skipped,
          CAST(ts AS DATE) < DATE '2011-12-30' AS lt_skipped,
          CAST(ts AS DATE) > DATE '2011-12-30' AS gt_skipped
        FROM VALUES
          (1, TIMESTAMP '2011-12-29 23:30:00'),
          (2, TIMESTAMP '2011-12-31 00:30:00')
        AS t(id, ts)
        ORDER BY id
        """
      Then query result ordered
        | id | eq_skipped | lt_skipped | gt_skipped |
        | 1  | false      | true       | false      |
        | 2  | false      | false      | true       |

  Rule: Outbound Arrow wire schema normalizes TIMESTAMP_LTZ to UTC instants across all session timezones

    @spark-4
    Scenario Outline: toArrow returns timestamp[us, tz=UTC] with localized UTC instant under session timezone <tz>
      Given config spark.sql.session.timeZone = <tz>
      When query
        """
        SELECT TIMESTAMP '1970-01-01 12:00:00' AS ts, TIMESTAMP_NTZ '1970-01-01 12:00:00' AS ntz
        """
      Then query arrow column types
        | column | type                  |
        | ts     | timestamp[us, tz=UTC] |
        | ntz    | timestamp[us]         |
      And query arrow result ordered
        | ts          | ntz                 |
        | <utc_arrow> | 1970-01-01 12:00:00 |

      Examples:
        | tz                  | utc_arrow                 |
        | UTC                 | 1970-01-01 12:00:00+00:00 |
        | America/Los_Angeles | 1970-01-01 20:00:00+00:00 |
        | IST                 | 1970-01-01 06:30:00+00:00 |
        | EST                 | 1970-01-01 17:00:00+00:00 |
        | SystemV/PST8        | 1970-01-01 20:00:00+00:00 |
        | SystemV/PST8PDT     | 1970-01-01 20:00:00+00:00 |
        | +05:30:45           | 1970-01-01 06:29:15+00:00 |

  Rule: Temporary views pin internal expression timezone and ANSI mode while raw TIMESTAMP columns adapt

    Scenario: Temporary view with CTE pins view-creation timezone on internal casts while raw TIMESTAMP adapts
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        DROP VIEW IF EXISTS v_tz_pin_cte
        """
      Given statement
        """
        SET TIME ZONE 'America/Los_Angeles'
        """
      Given statement
        """
        CREATE OR REPLACE TEMP VIEW v_tz_pin_cte AS
        WITH base_cte AS (
          SELECT
            timestamp_micros(0) AS raw_ts,
            CAST(timestamp_micros(0) AS STRING) AS view_pinned_str,
            EXTRACT(HOUR FROM timestamp_micros(0)) AS view_pinned_hour,
            CAST('epoch' AS TIMESTAMP) AS special_ep,
            rand(42) AS volatile_marker
        )
        SELECT raw_ts, view_pinned_str, view_pinned_hour, special_ep
        FROM base_cte
        WHERE volatile_marker >= 0.0
        """
      Given statement
        """
        SET TIME ZONE 'Asia/Tokyo'
        """
      When query
        """
        SELECT
          CAST(raw_ts AS STRING) AS outer_tokyo_str,
          EXTRACT(HOUR FROM raw_ts) AS outer_tokyo_hour,
          view_pinned_str,
          view_pinned_hour,
          unix_micros(special_ep) AS ep_us
        FROM v_tz_pin_cte
        """
      Then query result
        | outer_tokyo_str     | outer_tokyo_hour | view_pinned_str     | view_pinned_hour | ep_us |
        | 1970-01-01 09:00:00 | 9                | 1969-12-31 16:00:00 | 16               | 0     |

  Rule: Bijective-monotone comparisons across DST spring-forward gaps and fall-back overlaps

    Scenario: TIMESTAMP_NTZ vs TIMESTAMP_LTZ comparisons remain exact across DST gap and overlap
      Given config spark.sql.session.timeZone = America/Los_Angeles
      When query
        """
        SELECT
          id,
          ntz = TIMESTAMP_LTZ '2024-03-10 03:30:00' AS eq_post_gap,
          ntz < TIMESTAMP_LTZ '2024-03-10 03:30:00' AS lt_post_gap,
          ntz <= TIMESTAMP_LTZ '2024-03-10 03:30:00' AS le_post_gap,
          ntz = timestamp_seconds(1730622600) AS eq_overlap_first,
          ntz = timestamp_seconds(1730626200) AS eq_overlap_second
        FROM VALUES
          (1, TIMESTAMP_NTZ '2024-03-10 01:30:00'),
          (2, TIMESTAMP_NTZ '2024-03-10 02:30:00'),
          (3, TIMESTAMP_NTZ '2024-03-10 03:30:00'),
          (4, TIMESTAMP_NTZ '2024-11-03 01:30:00')
        AS t(id, ntz)
        ORDER BY id
        """
      Then query result ordered
        | id | eq_post_gap | lt_post_gap | le_post_gap | eq_overlap_first | eq_overlap_second |
        | 1  | false       | true        | true        | false            | false             |
        | 2  | true        | false       | true        | false            | false             |
        | 3  | true        | false       | true        | false            | false             |
        | 4  | false       | false       | false       | true             | false             |

  Rule: Recursive container casts mask hidden children under NULL parents and concat formats in session timezone

    Scenario: ANSI container casts do not fail on malformed child values hidden inside NULL structs or arrays
      Given config spark.sql.session.timeZone = America/Los_Angeles
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT
          id,
          CAST(CAST(CASE WHEN id = 0 THEN NULL ELSE named_struct('ts', raw) END AS STRUCT<ts: TIMESTAMP>) AS STRING) AS st,
          CAST(CAST(CASE WHEN id = 0 THEN NULL ELSE array(raw) END AS ARRAY<DATE>) AS STRING) AS arr
        FROM VALUES
          (0, 'malformed-hidden-child'),
          (1, '2024-07-15 12:30:00')
        AS t(id, raw)
        ORDER BY id
        """
      Then query result ordered
        | id | st                    | arr          |
        | 0  | NULL                  | NULL         |
        | 1  | {2024-07-15 12:30:00} | [2024-07-15] |

    Scenario: concat and concat_ws format scalar and array timestamps in sub-minute session timezones
      Given config spark.sql.session.timeZone = +05:30:45
      When query
        """
        SELECT
          concat('epoch=', timestamp_micros(0), '|d=', DATE '2024-01-15') AS c_str,
          concat_ws(';', array(timestamp_micros(0), timestamp_micros(60000000L))) AS c_ws,
          CAST(concat(array(DATE '2024-01-15'), array(timestamp_micros(0))) AS STRING) AS c_arr
        """
      Then query result
        | c_str                                    | c_ws                                    | c_arr                                      |
        | epoch=1970-01-01 05:30:45\|d=2024-01-15 | 1970-01-01 05:30:45;1970-01-01 05:31:45 | [2024-01-15 00:00:00, 1970-01-01 05:30:45] |

  Rule: Correlated scalar, EXISTS, and IN subqueries lift session-aware temporal cast keys across Aggregate and Window

    Scenario: Correlated subqueries with session-timezone temporal cast predicates decorrelate accurately
      Given config spark.sql.session.timeZone = Asia/Shanghai
      When query
        """
        SELECT
          o.id,
          (
            SELECT sum(i.v)
            FROM VALUES
              (timestamp_micros(1704124800000000L), 100),
              (timestamp_micros(1704153600000000L), 200)
            AS i(ts, v)
            WHERE CAST(i.ts AS DATE) = o.d
          ) AS agg_sum,
          EXISTS (
            SELECT 1
            FROM (
              SELECT ts, row_number() OVER (PARTITION BY CAST(ts AS STRING) ORDER BY v) AS rn
              FROM VALUES
                (timestamp_micros(1704124800000000L), 100),
                (timestamp_micros(1704153600000000L), 200)
              AS i2(ts, v)
            ) w
            WHERE CAST(w.ts AS STRING) = o.local_str AND w.rn = 1
          ) AS win_exists
        FROM VALUES
          (1, DATE '2024-01-02', '2024-01-02 00:00:00'),
          (2, DATE '2024-01-03', '2024-01-03 00:00:00')
        AS o(id, d, local_str)
        ORDER BY o.id
        """
      Then query result ordered
        | id | agg_sum | win_exists |
        | 1  | 300     | true       |
        | 2  | NULL    | false      |

    Scenario Outline: Non-UTC EXISTS count-bug compensation on CAST(ts AS TIMESTAMP_NTZ) in <tz>
      Given config spark.sql.session.timeZone = <tz>
      When query
        """
        WITH i(ts) AS (
          VALUES
            (timestamp_micros(1577880000000000L)),
            (timestamp_micros(1577966400000000L)),
            (CAST(NULL AS TIMESTAMP))
        ),
        o(id, ntz) AS (
          VALUES
            (0, TIMESTAMP_NTZ '<t1>'),
            (1, TIMESTAMP_NTZ '<t2>'),
            (2, TIMESTAMP_NTZ '<t3>'),
            (3, CAST(NULL AS TIMESTAMP_NTZ))
        )
        SELECT 'hav0' AS kind, o.id FROM o
        WHERE EXISTS (SELECT 1 FROM i WHERE CAST(i.ts AS TIMESTAMP_NTZ) = o.ntz HAVING COUNT(*) = 0)
        UNION ALL
        SELECT 'selcnt' AS kind, o.id FROM o
        WHERE EXISTS (SELECT COUNT(*) FROM i WHERE CAST(i.ts AS TIMESTAMP_NTZ) = o.ntz)
        UNION ALL
        SELECT 'not_hav0' AS kind, o.id FROM o
        WHERE NOT EXISTS (SELECT 1 FROM i WHERE CAST(i.ts AS TIMESTAMP_NTZ) = o.ntz HAVING COUNT(*) = 0)
        ORDER BY kind, id
        """
      Then query result ordered
        | kind     | id |
        | hav0     | 2  |
        | hav0     | 3  |
        | not_hav0 | 0  |
        | not_hav0 | 1  |
        | selcnt   | 0  |
        | selcnt   | 1  |
        | selcnt   | 2  |
        | selcnt   | 3  |

      Examples:
        | tz               | t1                  | t2                  | t3                  |
        | America/New_York | 2020-01-01 07:00:00 | 2020-01-02 07:00:00 | 2020-01-03 07:00:00 |
        | +05:30           | 2020-01-01 17:30:00 | 2020-01-02 17:30:00 | 2020-01-03 17:30:00 |

    Scenario: Injective CAST(ARRAY<DATE> AS ARRAY<STRING>) decorrelates in nested EXISTS and volatile subqueries
      When query
        """
        WITH s_in(seq, v, arr_d) AS (
          VALUES
            (0, 10, array(DATE '2020-01-01', CAST(NULL AS DATE))),
            (1, 20, array(DATE '2020-01-01', CAST(NULL AS DATE))),
            (2, 30, array(DATE '2020-01-02')),
            (3, 40, CAST(NULL AS ARRAY<DATE>))
        ),
        s_out(id, arr_s) AS (
          VALUES
            (0, array('2020-01-01', CAST(NULL AS STRING))),
            (1, array('2020-01-02')),
            (2, array('2020-01-03')),
            (3, CAST(NULL AS ARRAY<STRING>))
        )
        SELECT 'nested_ex' AS kind, o.id, CAST(NULL AS BIGINT) AS val
        FROM s_out o
        WHERE EXISTS (
          SELECT 1 FROM s_in i
          WHERE CAST(i.arr_d AS ARRAY<STRING>) = o.arr_s
            AND EXISTS (SELECT 1 FROM s_in j WHERE j.v = i.v)
          HAVING COUNT(*) = 2
        )
        UNION ALL
        SELECT 'vol_ex' AS kind, o.id, CAST(NULL AS BIGINT) AS val
        FROM s_out o
        WHERE EXISTS (
          SELECT 1 FROM s_in i
          WHERE CAST(i.arr_d AS ARRAY<STRING>) = o.arr_s AND rand(1) >= 0
          HAVING COUNT(*) = 2
        )
        UNION ALL
        SELECT
          'vol_sc' AS kind,
          o.id,
          (
            SELECT SUM(i.v) + CAST(FLOOR(rand(1)) AS BIGINT)
            FROM s_in i
            WHERE CAST(i.arr_d AS ARRAY<STRING>) = o.arr_s
          ) AS val
        FROM s_out o
        UNION ALL
        SELECT 'vol_lat' AS kind, o.id, l.s AS val
        FROM s_out o
        LEFT JOIN LATERAL (
          SELECT SUM(i.v) + CAST(FLOOR(rand(1)) AS BIGINT) AS s
          FROM s_in i
          WHERE CAST(i.arr_d AS ARRAY<STRING>) = o.arr_s
        ) l ON true
        ORDER BY kind, id
        """
      Then query result ordered
        | kind      | id | val  |
        | nested_ex | 0  | NULL |
        | vol_ex    | 0  | NULL |
        | vol_lat   | 0  | 30   |
        | vol_lat   | 1  | 30   |
        | vol_lat   | 2  | NULL |
        | vol_lat   | 3  | NULL |
        | vol_sc    | 0  | 30   |
        | vol_sc    | 1  | 30   |
        | vol_sc    | 2  | NULL |
        | vol_sc    | 3  | NULL |

    Scenario: Correlated scalar subqueries with ORDER BY below collect_list and nested ScalarSubquery over CAST(ts AS DATE)
      Given config spark.sql.session.timeZone = America/New_York
      When query
        """
        WITH i(id, ts, v) AS (
          VALUES
            (2, TIMESTAMP '2020-01-01 12:00:00', 'b'),
            (1, TIMESTAMP '2020-01-01 06:00:00', 'a'),
            (3, TIMESTAMP '2020-01-02 08:00:00', 'c')
        ),
        o(id, d) AS (
          VALUES
            (0, DATE '2020-01-01'),
            (1, DATE '2020-01-02'),
            (2, DATE '2020-01-03')
        ),
        other_t(x) AS (VALUES (10), (20))
        SELECT
          o.id,
          (
            SELECT collect_list(v)
            FROM (
              SELECT v FROM i WHERE CAST(i.ts AS DATE) = o.d ORDER BY i.id
            )
          ) AS ordered_vals,
          (
            SELECT COUNT(*) + (SELECT MAX(x) FROM other_t)
            FROM i WHERE CAST(i.ts AS DATE) = o.d
          ) AS nested_sum
        FROM o
        ORDER BY o.id
        """
      Then query result ordered
        | id | ordered_vals | nested_sum |
        | 0  | [a, b]       | 22         |
        | 1  | [c]          | 21         |
        | 2  | []           | 20         |

  Rule: CSV and JSON file data sources honor session and option timezones including sub-minute offsets

    Scenario: Explicit-schema CSV and JSON tables parse and write naive timestamps in session timezone
      Given variable csv_dir for temporary directory csv_tz_src
      Given variable json_dir for temporary directory json_tz_src
      Given final statement
        """
        DROP TABLE IF EXISTS csv_tz_tbl
        """
      Given final statement
        """
        DROP TABLE IF EXISTS json_tz_tbl
        """
      Given config spark.sql.session.timeZone = +05:30:45
      Given statement template
        """
        CREATE TABLE csv_tz_tbl (id INT, ts TIMESTAMP)
        USING csv
        LOCATION {{ csv_dir.sql }}
        """
      Given statement template
        """
        CREATE TABLE json_tz_tbl (id INT, ts TIMESTAMP)
        USING json
        LOCATION {{ json_dir.sql }}
        """
      Given statement
        """
        INSERT INTO csv_tz_tbl VALUES (1, TIMESTAMP '1970-01-01 05:30:45'), (2, TIMESTAMP '2024-07-15 12:00:00')
        """
      Given statement
        """
        INSERT INTO json_tz_tbl VALUES (1, TIMESTAMP '1970-01-01 05:30:45'), (2, TIMESTAMP '2024-07-15 12:00:00')
        """
      When query
        """
        SELECT c.id, unix_seconds(c.ts) AS csv_epoch_s, unix_seconds(j.ts) AS json_epoch_s
        FROM csv_tz_tbl c
        JOIN json_tz_tbl j ON c.id = j.id
        ORDER BY c.id
        """
      Then query result ordered
        | id | csv_epoch_s | json_epoch_s |
        | 1  | 0           | 0            |
        | 2  | 1721024955  | 1721024955   |

  Rule: Constant timezone validation on runtime NULL timestamps

    Scenario: convert_timezone skips invalid timezone validation on runtime NULL timestamp
      When query
        """
        SELECT convert_timezone('Not/AZone', 'UTC', CAST(ts AS TIMESTAMP_NTZ)) AS r_conv
        FROM (
          SELECT CASE WHEN id = 0 THEN CAST(NULL AS TIMESTAMP) ELSE timestamp_micros(0) END AS ts
          FROM range(1)
        )
        """
      Then query result
        | r_conv |
        | NULL   |

    Scenario Outline: <fn> validates constant invalid timezone on runtime NULL timestamp
      When query
        """
        SELECT <fn>(ts, 'Not/AZone') AS r
        FROM (
          SELECT CASE WHEN id = 0 THEN CAST(NULL AS TIMESTAMP) ELSE timestamp_micros(0) END AS ts
          FROM range(1)
        )
        """
      Then query error INVALID_TIMEZONE

      Examples:
        | fn                 |
        | from_utc_timestamp |
        | to_utc_timestamp   |
