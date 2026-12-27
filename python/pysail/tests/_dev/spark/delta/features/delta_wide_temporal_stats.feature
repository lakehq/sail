# SPDX-License-Identifier: Apache-2.0

Feature: Delta Lake wide-year temporal statistics and session-timezone row-level DELETE
  Validates Delta Lake wide temporal statistics and DELETE contracts:
    1. Wide proleptic Gregorian years (0000, -0001, +200000, +400000) in Delta JSON minValues/maxValues
       and data-skipping filters without Chrono +-262,142-year panics or corruption.
    2. Session-timezone predicate evaluation in DELETE and SELECT WHERE filters.

  @sail-only
  Scenario: Delta table writes, deletes, and filters wide-year DATE, TIMESTAMP, and TIMESTAMP_NTZ values in non-UTC session timezone
    Given variable location for temporary directory delta_wide_temporal_stats
    Given final statement
      """
      DROP TABLE IF EXISTS delta_wide_temporal_stats
      """
    Given config spark.sql.session.timeZone = America/Los_Angeles
    Given statement template
      """
      CREATE TABLE delta_wide_temporal_stats (
        id INT,
        d DATE,
        ts TIMESTAMP,
        ntz TIMESTAMP_NTZ
      )
      USING DELTA
      LOCATION {{ location.sql }}
      """
    Given statement
      """
      INSERT INTO delta_wide_temporal_stats VALUES
        (1, DATE '0000-01-01', TIMESTAMP '0000-01-01 00:00:00', TIMESTAMP_NTZ '0000-01-01 00:00:00'),
        (2, DATE '-0001-06-15', TIMESTAMP '-0001-06-15 12:00:00', TIMESTAMP_NTZ '-0001-06-15 12:00:00'),
        (3, DATE '+200000-07-04', TIMESTAMP '+200000-07-04 15:30:00', TIMESTAMP_NTZ '+200000-07-04 15:30:00'),
        (4, DATE '+400000-12-31', TIMESTAMP '2024-03-10 03:30:00', TIMESTAMP_NTZ '2024-03-10 02:30:00')
      """
    Given statement
      """
      DELETE FROM delta_wide_temporal_stats WHERE ts = '2024-03-10 02:30:00'
      """
    When query
      """
      SELECT id, CAST(d AS STRING) AS d_s, CAST(ts AS STRING) AS ts_s, CAST(ntz AS STRING) AS ntz_s
      FROM delta_wide_temporal_stats
      WHERE d >= DATE '-0001-06-15'
      ORDER BY id
      """
    Then query result ordered
      | id | d_s            | ts_s                      | ntz_s                     |
      | 1  | 0000-01-01     | 0000-01-01 00:00:00       | 0000-01-01 00:00:00       |
      | 2  | -0001-06-15    | -0001-06-15 12:00:00      | -0001-06-15 12:00:00      |
      | 3  | +200000-07-04  | +200000-07-04 15:30:00    | +200000-07-04 15:30:00    |

  @sail-only
  Scenario: Partitioned wide-year Delta table handles SELECT, DELETE, and INSERT INTO REPLACE WHERE
    Given variable location for temporary directory delta_wide_partitioned
    Given final statement
      """
      DROP TABLE IF EXISTS delta_wide_partitioned
      """
    Given config spark.sql.session.timeZone = America/Los_Angeles
    Given statement template
      """
      CREATE TABLE delta_wide_partitioned (
        id INT,
        p_d DATE,
        p_ts TIMESTAMP
      )
      USING DELTA
      PARTITIONED BY (p_d, p_ts)
      LOCATION {{ location.sql }}
      """
    Given statement
      """
      INSERT INTO delta_wide_partitioned VALUES
        (1, DATE '0000-01-01', TIMESTAMP '0000-01-01 00:00:00'),
        (2, DATE '-0001-06-15', TIMESTAMP '-0001-06-15 12:00:00'),
        (3, DATE '+200000-07-04', TIMESTAMP '+200000-07-04 15:30:00'),
        (4, DATE '+400000-12-31', TIMESTAMP '+200000-07-04 15:30:00')
      """
    Given statement
      """
      DELETE FROM delta_wide_partitioned WHERE p_ts = TIMESTAMP '0000-01-01 00:00:00'
      """
    Given statement
      """
      INSERT INTO delta_wide_partitioned REPLACE WHERE p_d = DATE '-0001-06-15'
      VALUES (20, DATE '-0001-06-15', TIMESTAMP '-0001-06-15 12:00:00')
      """
    When query
      """
      SELECT id, CAST(p_d AS STRING) AS p_d_s, CAST(p_ts AS STRING) AS p_ts_s
      FROM delta_wide_partitioned
      WHERE p_ts = TIMESTAMP '+200000-07-04 15:30:00' OR p_d = DATE '-0001-06-15'
      ORDER BY id
      """
    Then query result ordered
      | id | p_d_s          | p_ts_s                 |
      | 3  | +200000-07-04  | +200000-07-04 15:30:00 |
      | 4  | +400000-12-31  | +200000-07-04 15:30:00 |
      | 20 | -0001-06-15    | -0001-06-15 12:00:00   |

  Scenario: Delta DELETE, UPDATE, MERGE, REPLACE ON, and REPLACE USING handle temporal, current_timestamp, and NULL predicates cleanly
    Given variable location for temporary directory delta_dml_temporal_predicates
    Given final statement
      """
      DROP TABLE IF EXISTS delta_dml_temporal_predicates
      """
    Given config spark.sql.session.timeZone = America/Los_Angeles
    Given statement template
      """
      CREATE TABLE delta_dml_temporal_predicates (
        id INT,
        ts TIMESTAMP,
        ntz TIMESTAMP_NTZ
      )
      USING DELTA
      LOCATION {{ location.sql }}
      """
    Given statement
      """
      INSERT INTO delta_dml_temporal_predicates VALUES
        (1, TIMESTAMP '2024-01-15 10:00:00', TIMESTAMP_NTZ '2024-01-15 10:00:00'),
        (2, TIMESTAMP '2024-07-15 10:00:00', TIMESTAMP_NTZ '2024-07-15 10:00:00'),
        (3, TIMESTAMP '2025-01-15 10:00:00', TIMESTAMP_NTZ '2025-01-15 10:00:00')
      """
    Given statement
      """
      DELETE FROM delta_dml_temporal_predicates WHERE CAST(NULL AS BOOLEAN)
      """
    Given statement
      """
      UPDATE delta_dml_temporal_predicates
      SET ntz = TIMESTAMP_NTZ '2024-01-15 11:00:00'
      WHERE ts = '2024-01-15 10:00:00' AND ts < current_timestamp()
      """
    Given statement
      """
      MERGE INTO delta_dml_temporal_predicates AS t
      USING (SELECT 2 AS id, TIMESTAMP '2024-07-15 12:00:00' AS ts, TIMESTAMP_NTZ '2024-07-15 12:00:00' AS ntz) AS s
      ON t.id = s.id AND t.ts = '2024-07-15 10:00:00'
      WHEN MATCHED THEN UPDATE SET ts = s.ts, ntz = s.ntz
      """
    Given statement
      """
      INSERT INTO delta_dml_temporal_predicates AS t REPLACE ON t.id = s.id
      (SELECT 3 AS id, TIMESTAMP '2025-01-15 12:00:00' AS ts, TIMESTAMP_NTZ '2025-01-15 12:00:00' AS ntz) AS s
      """
    Given statement
      """
      INSERT INTO delta_dml_temporal_predicates REPLACE USING (id)
      SELECT 1 AS id, TIMESTAMP '2024-01-15 11:30:00' AS ts, TIMESTAMP_NTZ '2024-01-15 11:30:00' AS ntz
      """
    When query
      """
      SELECT id, CAST(ts AS STRING) AS ts_s, CAST(ntz AS STRING) AS ntz_s
      FROM delta_dml_temporal_predicates
      ORDER BY id
      """
    Then query result ordered
      | id | ts_s                | ntz_s               |
      | 1  | 2024-01-15 11:30:00 | 2024-01-15 11:30:00 |
      | 2  | 2024-07-15 12:00:00 | 2024-07-15 12:00:00 |
      | 3  | 2025-01-15 12:00:00 | 2025-01-15 12:00:00 |
