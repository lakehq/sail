# SPDX-License-Identifier: Apache-2.0

Feature: Timezone families, wide years, view scoping, container casts, correlated subqueries, and CSV/JSON tables
  Covers canonical TIMESTAMP_LTZ behavior across fixed offsets, sub-minute offsets,
  ZoneId.SHORT_IDS, SystemV zones, wide proleptic years, skipped days, post-2099 rules,
  outbound Arrow wire labels, temporary view timezone/ANSI/clock pinning (including CTEs,
  analyze-first constant folding, dynamic PIVOT, and EXISTS LIMIT), container cast masking,
  correlated temporal subqueries, and CSV/JSON table temporal round-trips.

  Rule: Timezone families, wide proleptic years, post-2099 DST, and SystemV zones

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

    Scenario Outline: Extreme LONG_MAX/LONG_MIN and proleptic wide years round-trip cleanly in <zone>
      Given config spark.sql.session.timeZone = <zone>
      When query
        """
        SELECT CAST(to_timestamp(<input>) AS STRING) AS formatted
        """
      Then query result
        | formatted   |
        | <formatted> |

      Examples:
        | zone                | input                      | formatted                      |
        | UTC                 | 9223372036854775807L       | +294247-01-10 04:00:54.775807  |
        | UTC                 | -9223372036854775807L - 1L | -290308-12-21 19:59:05.224192  |
        | Asia/Tokyo          | 9223372036854775807L       | +294247-01-10 13:00:54.775807  |
        | America/Los_Angeles | -9223372036854775807L - 1L | -290308-12-21 12:06:07.224192  |
        | UTC                 | '0000-02-29 12:34:56.5'    | 0000-02-29 12:34:56.5          |
        | UTC                 | '-0044-03-15 09:30:00'     | -0044-03-15 09:30:00           |
        | UTC                 | '+10000-01-05 00:00:00'    | +10000-01-05 00:00:00          |
        | UTC                 | '294247-01-01 00:00:00'    | +294247-01-01 00:00:00         |

    Scenario Outline: Post-2099 timestamps and historical SystemV DST transitions resolve accurately in <zone>
      Given config spark.sql.session.timeZone = <zone>
      When query
        """
        SELECT
          unix_micros(TIMESTAMP '<local>') AS lit_us,
          unix_micros(to_timestamp('<local>')) AS parsed_us,
          CAST(to_timestamp('<local>') AS STRING) AS formatted
        """
      Then query result
        | lit_us   | parsed_us | formatted   |
        | <micros> | <micros>  | <formatted> |

      Examples:
        | zone                | local               | micros            | formatted           |
        | America/Los_Angeles | 2150-07-01 12:00:00 | 5695988400000000  | 2150-07-01 12:00:00 |
        | America/Los_Angeles | 2150-01-15 12:00:00 | 5681563200000000  | 2150-01-15 12:00:00 |
        | Australia/Sydney    | 2150-01-15 12:00:00 | 5681494800000000  | 2150-01-15 12:00:00 |
        | Australia/Lord_Howe | 2024-10-06 02:15:00 | 1728143100000000  | 2024-10-06 02:45:00 |
        | SystemV/EST5EDT     | 1899-07-01 12:00:00 | -2224825200000000 | 1899-07-01 12:00:00 |
        | SystemV/EST5EDT     | 1974-01-06 02:30:00 | 126689400000000   | 1974-01-06 03:30:00 |
        | SystemV/EST5EDT     | 1975-02-23 02:30:00 | 162372600000000   | 1975-02-23 03:30:00 |
        | SystemV/EST5EDT     | 2024-04-28 02:30:00 | 1714289400000000  | 2024-04-28 03:30:00 |
        | SystemV/EST5EDT     | 2024-10-27 01:30:00 | 1730007000000000  | 2024-10-27 01:30:00 |
        | SystemV/EST5EDT     | 2150-07-01 12:00:00 | 5695977600000000  | 2150-07-01 12:00:00 |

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

  Rule: Temporary views pin expression timezone/ANSI mode while keeping query-time clock and dynamic current_timezone

    Scenario: Temporary view with CTE pins view-creation timezone on internal casts and array_join while current_timezone and 2-arg convert_timezone adapt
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
            array_join(array(timestamp_micros(0), CAST(NULL AS TIMESTAMP)), timestamp_micros(0), timestamp_micros(60000000L)) AS aj_pinned,
            current_timezone() AS dynamic_tz,
            convert_timezone('UTC', TIMESTAMP_NTZ '2024-01-15 12:00:00') AS dynamic_ctz,
            TIMESTAMP_NTZ 'today' AS lit_ntz_today,
            TIMESTAMP '10:00:00' AS lit_just_time,
            rand(42) AS volatile_marker
        )
        SELECT raw_ts, view_pinned_str, view_pinned_hour, special_ep, aj_pinned, dynamic_tz, dynamic_ctz, lit_ntz_today, lit_just_time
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
          unix_micros(special_ep) AS ep_us,
          aj_pinned,
          dynamic_tz,
          CAST(dynamic_ctz AS STRING) AS dynamic_ctz_str
        FROM v_tz_pin_cte
        """
      Then query result
        | outer_tokyo_str     | outer_tokyo_hour | view_pinned_str     | view_pinned_hour | ep_us | aj_pinned                                                      | dynamic_tz | dynamic_ctz_str     |
        | 1970-01-01 09:00:00 | 9                | 1969-12-31 16:00:00 | 16               | 0     | 1969-12-31 16:00:001969-12-31 16:00:001969-12-31 16:01:00      | Asia/Tokyo | 2024-01-15 03:00:00 |
      When query
        """
        SELECT lit_ntz_today, lit_just_time FROM v_tz_pin_cte
        """
      Then query schema
        """
        root
         |-- lit_ntz_today: timestamp_ntz (nullable = false)
         |-- lit_just_time: timestamp (nullable = false)
        """

    @spark-4.1
    Scenario: Temporary view defers clock-dependent LIMIT, TIME/ARRAY/VARIANT casts, from_csv, and EXISTS LIMIT to query time
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        DROP VIEW IF EXISTS v_clock_limit_today
        """
      Given final statement
        """
        DROP VIEW IF EXISTS v_clock_limit_hour
        """
      Given final statement
        """
        DROP VIEW IF EXISTS v_clock_limit_time
        """
      Given final statement
        """
        DROP VIEW IF EXISTS v_clock_structured
        """
      Given statement
        """
        CREATE OR REPLACE TEMP VIEW v_clock_limit_today AS
        SELECT id FROM range(40) LIMIT day(CAST('today' AS DATE))
        """
      Given statement
        """
        CREATE OR REPLACE TEMP VIEW v_clock_limit_hour AS
        SELECT id FROM range(40) LIMIT hour(CAST('10:00:00' AS TIMESTAMP))
        """
      Given statement
        """
        CREATE OR REPLACE TEMP VIEW v_clock_limit_time AS
        SELECT id FROM range(40) LIMIT day(CAST(TIME '10:00:00' AS TIMESTAMP))
        """
      Given statement
        """
        CREATE OR REPLACE TEMP VIEW v_clock_structured AS
        SELECT
          CAST(TIME '10:00:00' AS TIMESTAMP) AS t_as_ts,
          CAST(ARRAY('today') AS ARRAY<DATE>) AS arr_today,
          CAST(ARRAY(parse_json('"10:00:00"')) AS ARRAY<TIMESTAMP>) AS arr_var_ts,
          variant_get(parse_json('"10:00:00"'), '$', 'TIMESTAMP') AS vg_ts,
          from_csv('10:00:00', 'ts TIMESTAMP').ts AS csv_ts
        """
      When query
        """
        SELECT
          (SELECT count(*) FROM v_clock_limit_today) = day(current_date()) AS lim_today_ok,
          (SELECT count(*) FROM v_clock_limit_hour) = 10 AS lim_hour_ok,
          (SELECT count(*) FROM v_clock_limit_time) = day(current_date()) AS lim_time_ok,
          (SELECT count(*) FROM range(2) WHERE (day(CAST('today' AS DATE)) = day(current_date())) = (id IN (SELECT 1L))) = 1 AS filt_subq_ok,
          (SELECT count(*) FROM range(1) WHERE EXISTS (SELECT 1 FROM range(40) LIMIT day(current_date()))) = 1 AS where_exists_pos,
          (SELECT count(*) FROM range(1) WHERE EXISTS (SELECT 1 FROM range(40) LIMIT (day(current_date()) - day(current_date())))) = 0 AS where_exists_zero,
          EXISTS (SELECT 1 FROM range(40) LIMIT day(current_date())) AS proj_exists_pos,
          EXISTS (SELECT 1 FROM range(40) LIMIT (day(current_date()) - day(current_date()))) AS proj_exists_zero,
          CAST(t_as_ts AS DATE) = current_date() AS t_as_ts_ok,
          arr_today[0] = current_date() AS arr_today_ok,
          CAST(arr_var_ts[0] AS DATE) = current_date() AS arr_var_ok,
          CAST(vg_ts AS DATE) = current_date() AS vg_ok,
          CAST(csv_ts AS DATE) = current_date() AS csv_ok
        FROM v_clock_structured
        """
      Then query result
        | lim_today_ok | lim_hour_ok | lim_time_ok | filt_subq_ok | where_exists_pos | where_exists_zero | proj_exists_pos | proj_exists_zero | t_as_ts_ok | arr_today_ok | arr_var_ok | vg_ok | csv_ok |
        | true         | true        | true        | true         | true             | true              | true            | false            | true       | true         | true       | true  | true   |

    Scenario: Dynamic PIVOT (non-CTE and CTE) and from_json constant folding honor active session timezone
      Given config spark.sql.session.timeZone = Asia/Tokyo
      When query
        """
        SELECT * FROM (
          SELECT CAST(timestamp_micros(0) AS STRING) AS k, 1 AS v
        ) PIVOT (SUM(v) FOR k IN ('1970-01-01 09:00:00'))
        """
      Then query result
        | 1970-01-01 09:00:00 |
        | 1                   |
      When query
        """
        WITH src AS (SELECT CAST(timestamp_micros(0) AS STRING) AS k, 2 AS v)
        SELECT * FROM src PIVOT (SUM(v) FOR k IN ('1970-01-01 09:00:00'))
        """
      Then query result
        | 1970-01-01 09:00:00 |
        | 2                   |
      When query
        """
        SELECT unix_seconds(from_json('{"ts":"1970-01-01 09:00:00"}', 'ts TIMESTAMP').ts) AS js_epoch
        """
      Then query result
        | js_epoch |
        | 0        |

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
        | c_str                                   | c_ws                                    | c_arr                                      |
        | epoch=1970-01-01 05:30:45\|d=2024-01-15 | 1970-01-01 05:30:45;1970-01-01 05:31:45 | [2024-01-15 00:00:00, 1970-01-01 05:30:45] |

  Rule: Correlated scalar, EXISTS, and IN subqueries lift session-aware temporal cast keys cleanly

    Scenario: Correlated scalar, EXISTS, IN, partition-sensitive, volatile, and SubqueryAlias-over-Aggregate subqueries decorrelate accurately
      Given config spark.sql.session.timeZone = +08:00
      When query
        """
        WITH
          i(id, ts, v) AS (
            VALUES
              (1, timestamp_micros(1704124800000000L), 100),
              (2, timestamp_micros(1704153600000000L), 200),
              (3, CAST(NULL AS TIMESTAMP), 300)
          ),
          o(id, d, ntz, local_str) AS (
            VALUES
              (1, DATE '2024-01-02', TIMESTAMP_NTZ '2024-01-02 00:00:00', '2024-01-02 00:00:00'),
              (2, DATE '2024-01-03', TIMESTAMP_NTZ '2024-01-03 00:00:00', '2024-01-03 00:00:00')
          )
        SELECT
          o.id,
          (SELECT sum(i.v) FROM i WHERE CAST(i.ts AS DATE) = o.d) AS agg_sum,
          (SELECT sub.s FROM (SELECT sum(i.v) AS s FROM i WHERE CAST(i.ts AS DATE) = o.d) sub) AS alias_agg_sum,
          EXISTS (SELECT 1 FROM i WHERE CAST(i.ts AS TIMESTAMP_NTZ) = o.ntz AND rand(7) >= 0) AS vol_ex,
          (SELECT count(*) FROM (SELECT ts, spark_partition_id() AS pid FROM i) p WHERE CAST(p.ts AS STRING) = o.local_str AND p.pid >= 0) AS pid_cnt,
          o.ntz IN (SELECT CAST(i.ts AS TIMESTAMP_NTZ) FROM i) AS in_ntz
        FROM o
        ORDER BY o.id
        """
      Then query result ordered
        | id | agg_sum | alias_agg_sum | vol_ex | pid_cnt | in_ntz |
        | 1  | 300     | 300           | true   | 1       | true   |
        | 2  | NULL    | NULL          | false  | 0       | false  |
      When query
        """
        WITH
          i(id, ts) AS (
            VALUES
              (1, timestamp_micros(1704124800000000L)),
              (2, timestamp_micros(1704153600000000L)),
              (3, CAST(NULL AS TIMESTAMP))
          ),
          o(id, ntz) AS (
            VALUES
              (1, TIMESTAMP_NTZ '2024-01-02 00:00:00'),
              (2, TIMESTAMP_NTZ '2024-01-03 00:00:00'),
              (3, CAST(NULL AS TIMESTAMP_NTZ))
          )
        SELECT 'hav0' AS kind, o.id FROM o
        WHERE EXISTS (SELECT 1 FROM i WHERE CAST(i.ts AS TIMESTAMP_NTZ) = o.ntz HAVING COUNT(*) = 0)
        UNION ALL
        SELECT 'not_hav0' AS kind, o.id FROM o
        WHERE NOT EXISTS (SELECT 1 FROM i WHERE CAST(i.ts AS TIMESTAMP_NTZ) = o.ntz HAVING COUNT(*) = 0)
        ORDER BY kind, id
        """
      Then query result ordered
        | kind     | id |
        | hav0     | 2  |
        | hav0     | 3  |
        | not_hav0 | 1  |

    Scenario: Set comparison (ltz IN SELECT ntz) compares in active session timezone
      Given config spark.sql.session.timeZone = +08:00
      When query
        """
        SELECT id
        FROM VALUES (1, timestamp_micros(0)), (2, timestamp_micros(3600000000L)) AS l(id, ltz)
        WHERE ltz IN (SELECT TIMESTAMP_NTZ '1970-01-01 08:00:00')
        """
      Then query result
        | id |
        | 1  |

    @sail-only
    Scenario: Correlated scalar aggregate combining SparkCast with volatile rand() is still rejected
      When query
        """
        SELECT o.id,
               (SELECT count(*)
                FROM VALUES (TIMESTAMP '2024-01-01 00:00:00', 1),
                            (TIMESTAMP '2024-01-01 00:00:00', 2) AS i(ts, x)
                WHERE CAST(i.ts AS STRING) = o.s AND rand() >= 0.0) AS c
        FROM VALUES (1, '2024-01-01 00:00:00'), (2, '2024-01-01 00:00:00') AS o(id, s)
        ORDER BY o.id
        """
      Then query error (?i)(correlated scalar aggregate with volatile inner expressions|Physical plan does not support logical expression ScalarSubquery)

  Rule: CSV and JSON file data sources honor session timezones, wide years, nested structs, and multiLine JSON

    Scenario: Explicit-schema CSV and JSON tables round-trip wide years, DST gaps, post-2099, nested structs, and microseconds
      Given variable csv_dir for temporary directory csv_tz_src
      Given variable json_dir for temporary directory json_tz_src
      Given variable json_ml_dir for temporary directory json_ml_src
      Given final statement
        """
        DROP TABLE IF EXISTS csv_tz_tbl
        """
      Given final statement
        """
        DROP TABLE IF EXISTS json_tz_tbl
        """
      Given final statement
        """
        DROP TABLE IF EXISTS json_ml_tbl
        """
      Given config spark.sql.session.timeZone = +05:30:45
      Given statement template
        """
        CREATE TABLE csv_tz_tbl (id INT, d DATE, ts TIMESTAMP, ntz TIMESTAMP_NTZ)
        USING csv
        LOCATION {{ csv_dir.sql }}
        """
      Given statement template
        """
        CREATE TABLE json_tz_tbl (id INT, d DATE, ts TIMESTAMP, ntz TIMESTAMP_NTZ, nested STRUCT<ts: TIMESTAMP>)
        USING json
        LOCATION {{ json_dir.sql }}
        """
      Given statement
        """
        INSERT INTO csv_tz_tbl VALUES
          (1, DATE '0000-01-01', TIMESTAMP '0000-01-01 05:30:45.123456', TIMESTAMP_NTZ '0000-01-01 00:00:00.123456'),
          (2, DATE '+300000-07-04', TIMESTAMP '2150-07-01 12:00:00.654321', TIMESTAMP_NTZ '2150-07-01 12:00:00.654321')
        """
      Given statement
        """
        INSERT INTO json_tz_tbl VALUES
          (1, DATE '0000-01-01', TIMESTAMP '0000-01-01 05:30:45.123456', TIMESTAMP_NTZ '0000-01-01 00:00:00.123456', named_struct('ts', TIMESTAMP '1970-01-01 05:30:45.123456')),
          (2, DATE '+300000-07-04', TIMESTAMP '2150-07-01 12:00:00.654321', TIMESTAMP_NTZ '2150-07-01 12:00:00.654321', named_struct('ts', TIMESTAMP '2024-07-15 12:00:00.654321'))
        """
      When query
        """
        SELECT
          c.id,
          CAST(c.d AS STRING) AS csv_d,
          CAST(c.ts AS STRING) AS csv_ts,
          CAST(c.ntz AS STRING) AS csv_ntz,
          CAST(j.ts AS STRING) AS json_ts,
          CAST(j.ntz AS STRING) AS json_ntz,
          CAST(j.nested.ts AS STRING) AS json_nested_ts
        FROM csv_tz_tbl c
        JOIN json_tz_tbl j ON c.id = j.id
        ORDER BY c.id
        """
      Then query result ordered
        | id | csv_d         | csv_ts                     | csv_ntz                    | json_ts                    | json_ntz                   | json_nested_ts             |
        | 1  | 0000-01-01    | 0000-01-01 05:30:45.123456 | 0000-01-01 00:00:00.123456 | 0000-01-01 05:30:45.123456 | 0000-01-01 00:00:00.123456 | 1970-01-01 05:30:45.123456 |
        | 2  | +300000-07-04 | 2150-07-01 12:00:00.654321 | 2150-07-01 12:00:00.654321 | 2150-07-01 12:00:00.654321 | 2150-07-01 12:00:00.654321 | 2024-07-15 12:00:00.654321 |
      Given file multi.json in json_ml_dir is created
      Given file multi.json in json_ml_dir is replaced with
        """
        {
          "id": 1,
          "ts_epoch": 60,
          "ntz_num": 60,
          "d_num": 60,
          "ts_str": "2024-03-10 02:30:00"
        }
        """
      Given config spark.sql.session.timeZone = America/Los_Angeles
      Given statement template
        """
        CREATE TABLE json_ml_tbl (id INT, ts_epoch TIMESTAMP, ntz_num TIMESTAMP_NTZ, d_num DATE, ts_str TIMESTAMP)
        USING json
        OPTIONS (multiLine 'true')
        LOCATION {{ json_ml_dir.sql }}
        """
      When query
        """
        SELECT id, unix_seconds(ts_epoch) AS ep_s, ntz_num, d_num, CAST(ts_str AS STRING) AS gap_str
        FROM json_ml_tbl
        """
      Then query result
        | id | ep_s | ntz_num | d_num | gap_str             |
        | 1  | 60   | NULL    | NULL  | 2024-03-10 03:30:00 |
