# SPDX-License-Identifier: Apache-2.0

Feature: End-to-end distributed cluster datetime, timezone, RANGE window, view, and cast matrix
  Validates distributed cluster execution (`SAIL_MODE=local-cluster`) across session ANSI mode,
  session timezone propagation, timestamp RANGE windows over DST transitions, container temporal
  casts, and datetime UDF physical plan serialization end-to-end.

  Scenario: Distributed shuffle, RANGE window over DST, container temporal cast, and view timezone pinning
    Given final statement
      """
      DROP VIEW IF EXISTS v_cluster_dt_tz
      """
    Given statement
      """
      SET TIME ZONE 'America/Los_Angeles'
      """
    Given statement
      """
      CREATE OR REPLACE TEMP VIEW v_cluster_dt_tz AS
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
      FROM v_cluster_dt_tz
      ORDER BY id
      """
    Then query result ordered
      | id | la_wall_str         | submin_wall_str     | range_cnt | container_date |
      | 1  | 2024-03-10 01:30:00 | 2024-03-10 15:00:45 | 1         | {2024-03-10}   |
      | 2  | 2024-03-10 03:30:00 | 2024-03-10 16:00:45 | 2         | {2024-03-10}   |
      | 3  | NULL                | NULL                | 1         | NULL           |
      | 4  | 2024-11-03 01:30:00 | 2024-11-03 14:00:45 | 1         | {2024-11-03}   |
      | 5  | 2024-11-03 01:30:00 | 2024-11-03 15:00:45 | 2         | {2024-11-03}   |

  Scenario: Distributed worker honors non-ANSI session mode on temporal cast and CalendarInterval division
    Given config spark.sql.session.timeZone = SystemV/PST8PDT
    Given config spark.sql.ansi.enabled = false
    When query
      """
      SELECT
        /*+ REPARTITION(2, id) */
        id,
        CAST(raw_ts AS TIMESTAMP) AS parsed_ts,
        CAST(make_interval(0, 0, 0, 2, 0, 0, 0) / div_by AS STRING) AS cal_div
      FROM VALUES
        (1, 'not-a-timestamp', 0),
        (2, '2024-07-15 12:00:00', 2)
      AS t(id, raw_ts, div_by)
      ORDER BY id
      """
    Then query result ordered
      | id | parsed_ts           | cal_div |
      | 1  | NULL                | NULL    |
      | 2  | 2024-07-15 12:00:00 | 1 days  |
