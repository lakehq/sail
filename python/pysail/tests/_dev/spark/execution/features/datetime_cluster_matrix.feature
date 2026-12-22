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
