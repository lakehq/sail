# SPDX-License-Identifier: Apache-2.0

Feature: End-to-end distributed cluster datetime, timezone, RANGE window, view, and cast matrix
  Validates distributed cluster execution (`SAIL_MODE=local-cluster`) across session ANSI mode,
  session timezone propagation, timestamp RANGE windows over DST transitions, container temporal
  casts, and datetime UDF physical plan serialization end-to-end.

  Scenario: Distributed shuffle, RANGE window over DST, container temporal cast, and view timezone pinning
    Given final statement
      """
      DROP VIEW IF EXISTS v_cluster_temporal_matrix
      """
    Given statement
      """
      SET TIME ZONE 'America/Los_Angeles'
      """
    Given statement
      """
      CREATE OR REPLACE TEMP VIEW v_cluster_temporal_matrix AS
      SELECT
        id,
        grp,
        ts,
        CAST(ts AS STRING) AS la_wall_str,
        date_trunc('HOUR', ts) AS la_hour_trunc
      FROM VALUES
        (1, 'g1', TIMESTAMP '2024-03-10 01:30:00'),
        (2, 'g1', TIMESTAMP '2024-03-10 03:30:00'),
        (3, 'g1', CAST(NULL AS TIMESTAMP)),
        (4, 'g2', TIMESTAMP '2024-11-03 01:30:00'),
        (5, 'g2', timestamp_seconds(1730626200))
      AS t(id, grp, ts)
      """
    Given statement
      """
      SET TIME ZONE '+05:30:45'
      """
    When query
      """
      SELECT
        /*+ REPARTITION(2, grp) */
        id,
        la_wall_str,
        CAST(ts AS STRING) AS submin_wall_str,
        count(*) OVER (
          PARTITION BY grp
          ORDER BY ts ASC NULLS LAST
          RANGE BETWEEN INTERVAL 3 HOURS PRECEDING AND CURRENT ROW
        ) AS range_cnt,
        CAST(
          CAST(
            CASE WHEN ts IS NULL THEN NULL ELSE named_struct('d', CAST(ts AS STRING)) END
            AS STRUCT<d: DATE>
          ) AS STRING
        ) AS container_date
      FROM v_cluster_temporal_matrix
      ORDER BY id
      """
    Then query result ordered
      | id | la_wall_str         | submin_wall_str     | range_cnt | container_date |
      | 1  | 2024-03-10 01:30:00 | 2024-03-10 15:00:45 | 1         | {2024-03-10}   |
      | 2  | 2024-03-10 03:30:00 | 2024-03-10 16:00:45 | 2         | {2024-03-10}   |
      | 3  | NULL                | NULL                | 1         | NULL           |
      | 4  | 2024-11-03 01:30:00 | 2024-11-03 14:00:45 | 1         | {2024-11-03}   |
      | 5  | 2024-11-03 01:30:00 | 2024-11-03 15:00:45 | 2         | {2024-11-03}   |

  Scenario: Distributed worker honors non-ANSI session mode on temporal cast
    Given config spark.sql.session.timeZone = SystemV/PST8PDT
    Given config spark.sql.ansi.enabled = false
    When query
      """
      SELECT
        /*+ REPARTITION(2, id) */
        id,
        CAST(raw_ts AS TIMESTAMP) AS parsed_ts
      FROM VALUES
        (1, 'not-a-timestamp'),
        (2, '2024-07-15 12:00:00')
      AS t(id, raw_ts)
      ORDER BY id
      """
    Then query result ordered
      | id | parsed_ts           |
      | 1  | NULL                |
      | 2  | 2024-07-15 12:00:00 |

  Scenario: Distributed shuffle round-trips date_part, date_trunc, date/timestamp/convert_tz casts, and unix_timestamp
    Given config spark.sql.session.timeZone = America/Los_Angeles
    Given config spark.sql.ansi.enabled = false
    When query
      """
      SELECT
        /*+ REPARTITION(2, id) */
        id,
        extract(SECOND FROM ts) AS ext_sec,
        second(ts) AS int_sec,
        extract(SECOND FROM INTERVAL '1 02:03:04.5' DAY TO SECOND) AS iv_sec,
        CAST(date_trunc('HOUR', ts) AS STRING) AS trunc_hr,
        CAST(CAST(raw_ts AS TIMESTAMP) AS STRING) AS cast_ts,
        CAST(TRY_CAST(raw_ts AS TIMESTAMP) AS STRING) AS try_cast_ts,
        CAST(CAST(raw_ts AS TIMESTAMP_NTZ) AS STRING) AS cast_ntz,
        CAST(CAST('12:34:56' AS TIMESTAMP) AS DATE) = current_date() AS just_time_today,
        TRY_CAST(1e30D AS TIMESTAMP) AS try_ovf_ts,
        CAST(raw_d AS DATE) AS cast_d,
        TRY_CAST(raw_d AS DATE) AS try_cast_d,
        CAST(ts AS DATE) AS ts_as_d,
        CAST(TRY_CAST(ntz AS TIMESTAMP) AS STRING) AS ntz_to_ts,
        CAST(TRY_CAST(ts AS TIMESTAMP_NTZ) AS STRING) AS ts_to_ntz,
        CAST(convert_timezone('America/Los_Angeles', 'UTC', ntz) AS STRING) AS ctz_utc,
        unix_timestamp(raw_ts, 'yyyy-MM-dd HH:mm:ss') AS unix_ts
      FROM VALUES
        (1, timestamp_micros(1705320004500000L), '2024-01-15 04:00:04', '2024-01-15', TIMESTAMP_NTZ '2024-01-15 04:00:00'),
        (2, timestamp_micros(1705320004500000L), 'not-a-timestamp', 'not-a-date', TIMESTAMP_NTZ '2024-01-15 04:00:00')
      AS t(id, ts, raw_ts, raw_d, ntz)
      ORDER BY id
      """
    Then query result ordered
      | id | ext_sec  | int_sec | iv_sec   | trunc_hr            | cast_ts             | try_cast_ts         | cast_ntz            | just_time_today | try_ovf_ts | cast_d     | try_cast_d | ts_as_d    | ntz_to_ts           | ts_to_ntz                  | ctz_utc             | unix_ts    |
      | 1  | 4.500000 | 4       | 4.500000 | 2024-01-15 04:00:00 | 2024-01-15 04:00:04 | 2024-01-15 04:00:04 | 2024-01-15 04:00:04 | true            | NULL       | 2024-01-15 | 2024-01-15 | 2024-01-15 | 2024-01-15 04:00:00 | 2024-01-15 04:00:04.5      | 2024-01-15 12:00:00 | 1705320004 |
      | 2  | 4.500000 | 4       | 4.500000 | 2024-01-15 04:00:00 | NULL                | NULL                | NULL                | true            | NULL       | NULL       | NULL       | 2024-01-15 | 2024-01-15 04:00:00 | 2024-01-15 04:00:04.5      | 2024-01-15 12:00:00 | NULL       |
    Given config spark.sql.session.timeZone = Asia/Tokyo
    Given config spark.sql.ansi.enabled = true
    When query
      """
      SELECT
        /*+ REPARTITION(2, id) */
        id,
        CAST(date_trunc('HOUR', ts) AS STRING) AS trunc_hr,
        CAST(CAST(raw_ts AS TIMESTAMP) AS STRING) AS cast_ts,
        CAST(TRY_CAST(ts AS TIMESTAMP_NTZ) AS STRING) AS ts_to_ntz,
        unix_timestamp(raw_ts, 'yyyy-MM-dd HH:mm:ss') AS unix_ts
      FROM VALUES
        (1, timestamp_micros(1705320004500000L), '2024-01-15 21:00:04'),
        (2, timestamp_micros(1705320004500000L), '2024-01-15 21:00:04')
      AS t(id, ts, raw_ts)
      ORDER BY id
      """
    Then query result ordered
      | id | trunc_hr            | cast_ts             | ts_to_ntz             | unix_ts    |
      | 1  | 2024-01-15 21:00:00 | 2024-01-15 21:00:04 | 2024-01-15 21:00:04.5 | 1705320004 |
      | 2  | 2024-01-15 21:00:00 | 2024-01-15 21:00:04 | 2024-01-15 21:00:04.5 | 1705320004 |

  @spark-4.1
  Scenario: Distributed query shares one QueryStartTimestamp between constant-folded clocks and worker-evaluated casts
    Given config spark.sql.timeType.enabled = true
    Given config spark.sql.session.timeZone = America/Los_Angeles
    When query
      """
      SELECT
        /*+ REPARTITION(2, id) */
        id,
        current_timestamp() = CAST('now' AS TIMESTAMP) AS ts_eq,
        current_date() = CAST('today' AS DATE) AS d_eq,
        CAST(CAST(raw_time AS TIMESTAMP) AS DATE) = current_date() AS worker_d_eq,
        current_time(9) = localtime(9) AS t9_eq
      FROM VALUES
        (0, '12:34:56'),
        (1, '23:45:00')
      AS t(id, raw_time)
      ORDER BY id
      """
    Then query result ordered
      | id | ts_eq | d_eq | worker_d_eq | t9_eq |
      | 0  | true  | true | true        | true  |
      | 1  | true  | true | true        | true  |

  @spark-4.1
  Scenario: Distributed shuffle round-trips SparkContextUdf, SparkFormattedParseUdf, SparkTimeAddIntervalUdf, SparkSchemaOfTemporalUdf, ConvertTzLazyUdf, SparkClockUdf, and full SparkTemporalRangeUdwf
    Given config spark.sql.timeType.enabled = true
    Given config spark.sql.session.timeZone = America/Los_Angeles
    When query
      """
      SELECT
        /*+ REPARTITION(2, id) */
        id,
        date_format(ts, 'yyyy-MM-dd HH:mm') AS df_s,
        from_unixtime(ep, 'yyyy-MM-dd HH:mm') AS fut_s,
        make_date(yr, 2, 29) AS md,
        CAST(make_timestamp(yr, 1, 15, 10, 0, 0) AS STRING) AS mts,
        timestampdiff(HOUR, ts, ts + INTERVAL 3 HOURS) AS tdiff,
        months_between(ts_later, ts) AS mb,
        d + INTERVAL '1' MONTH AS d_add,
        CAST(timestampadd(HOUR, 2, ts) AS STRING) AS ts_add,
        CAST(to_timestamp(raw_ts, 'yyyy/MM/dd HH:mm:ss') AS STRING) AS fp_ts,
        to_date(raw_d, 'yyyy/MM/dd') AS fp_d,
        CAST(to_timestamp_ntz(raw_ts, 'yyyy/MM/dd HH:mm:ss') AS STRING) AS fp_ntz,
        CAST(to_time(raw_tm, 'HH:mm:ss') AS STRING) AS fp_tm,
        CAST(tm + INTERVAL '1' HOUR - INTERVAL '30' MINUTE AS STRING) AS tm_arith,
        CAST(convert_timezone(tz_col, 'UTC', TIMESTAMP_NTZ '2024-01-15 10:00:00') AS STRING) AS ctz_lazy,
        CAST(localtimestamp() AS DATE) = current_date() AS lts_today,
        CAST('yesterday' AS DATE) < current_date() AND CAST('tomorrow' AS DATE) > current_date() AS yest_tom_ok
      FROM VALUES
        (1, TIMESTAMP '2024-01-15 04:00:00', TIMESTAMP '2024-03-15 04:00:00', 1705320000L, 2024, DATE '2024-01-15', '2024/02/29 12:34:56', '2024/02/29', '14:30:05', TIME '10:00:00', 'America/Los_Angeles'),
        (2, TIMESTAMP '2024-01-15 04:00:00', TIMESTAMP '2024-03-15 04:00:00', 1705320000L, 2024, DATE '2024-01-15', '2024/02/29 12:34:56', '2024/02/29', '14:30:05', TIME '10:00:00', 'Asia/Tokyo')
      AS t(id, ts, ts_later, ep, yr, d, raw_ts, raw_d, raw_tm, tm, tz_col)
      ORDER BY id
      """
    Then query result ordered
      | id | df_s             | fut_s            | md         | mts                 | tdiff | mb  | d_add      | ts_add              | fp_ts               | fp_d       | fp_ntz              | fp_tm    | tm_arith | ctz_lazy            | lts_today | yest_tom_ok |
      | 1  | 2024-01-15 04:00 | 2024-01-15 04:00 | 2024-02-29 | 2024-01-15 10:00:00 | 3     | 2.0 | 2024-02-15 | 2024-01-15 06:00:00 | 2024-02-29 12:34:56 | 2024-02-29 | 2024-02-29 12:34:56 | 14:30:05 | 10:30:00 | 2024-01-15 18:00:00 | true      | true        |
      | 2  | 2024-01-15 04:00 | 2024-01-15 04:00 | 2024-02-29 | 2024-01-15 10:00:00 | 3     | 2.0 | 2024-02-15 | 2024-01-15 06:00:00 | 2024-02-29 12:34:56 | 2024-02-29 | 2024-02-29 12:34:56 | 14:30:05 | 10:30:00 | 2024-01-15 01:00:00 | true      | true        |
    Given config spark.sql.timestampType = TIMESTAMP_NTZ
    When query
      """
      SELECT
        /*+ REPARTITION(2, id) */
        id,
        typeof(from_csv(raw_csv, 't TIMESTAMP').t) AS csv_ntz_ty,
        typeof(from_json(raw_json, 't TIMESTAMP').t) AS json_ntz_ty,
        schema_of_csv('2024-01-15,2024-01-15T10:20:30') AS csv_schema
      FROM VALUES
        (1, '2024-01-15 10:20:30', '{"t":"2024-01-15 10:20:30"}'),
        (2, '2024-01-15 10:20:30', '{"t":"2024-01-15 10:20:30"}')
      AS t(id, raw_csv, raw_json)
      ORDER BY id
      """
    Then query result ordered
      | id | csv_ntz_ty    | json_ntz_ty   | csv_schema                            |
      | 1  | timestamp_ntz | timestamp_ntz | STRUCT<_c0: DATE, _c1: TIMESTAMP_NTZ> |
      | 2  | timestamp_ntz | timestamp_ntz | STRUCT<_c0: DATE, _c1: TIMESTAMP_NTZ> |
    Given config spark.sql.timestampType = TIMESTAMP_LTZ
    When query
      """
      SELECT
        /*+ REPARTITION(2, grp) */
        id,
        first_value(v) IGNORE NULLS OVER (
          PARTITION BY grp ORDER BY ts ASC NULLS LAST
          RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW
        ) AS fv_ign,
        nth_value(v, 2) IGNORE NULLS OVER (
          PARTITION BY grp ORDER BY ts ASC NULLS LAST
          RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW
        ) AS nth_ign,
        sum(CASE WHEN v >= 20 THEN v END) OVER (
          PARTITION BY grp ORDER BY ts ASC NULLS LAST
          RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW
        ) AS sum_filt,
        count(DISTINCT v) OVER (
          PARTITION BY grp ORDER BY ts ASC NULLS LAST
          RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW
        ) AS cnt_dist,
        last_value(v) IGNORE NULLS OVER (
          PARTITION BY grp ORDER BY ts DESC NULLS FIRST
          RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW
        ) AS lv_desc_ign
      FROM VALUES
        (1, 'g', TIMESTAMP '2024-03-09 12:00:00', 10),
        (2, 'g', TIMESTAMP '2024-03-10 01:30:00', CAST(NULL AS INT)),
        (3, 'g', TIMESTAMP '2024-03-10 12:00:00', 30),
        (4, 'g', TIMESTAMP '2024-03-11 12:00:00', 30),
        (5, 'g', CAST(NULL AS TIMESTAMP),         50)
      AS t(id, grp, ts, v)
      ORDER BY id
      """
    Then query result ordered
      | id | fv_ign | nth_ign | sum_filt | cnt_dist | lv_desc_ign |
      | 1  | 10     | NULL    | NULL     | 1        | 10          |
      | 2  | 10     | NULL    | NULL     | 1        | 30          |
      | 3  | 10     | 30      | 30       | 2        | 30          |
      | 4  | 30     | 30      | 60       | 1        | 30          |
      | 5  | 50     | NULL    | 50       | 1        | 50          |
