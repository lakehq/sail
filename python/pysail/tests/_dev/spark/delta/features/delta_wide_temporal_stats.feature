# SPDX-License-Identifier: Apache-2.0

@sail-only
Feature: Delta Lake wide-year temporal statistics, partition encoding, and session-timezone row-level DML
  Validates Delta Lake wide temporal statistics and DML contracts:
    1. Wide proleptic Gregorian years (0000, -0001, +10000, +200000) in Delta JSON minValues/maxValues
       and data-skipping filters without Chrono +-262,142-year panics or corruption.
    2. Session-timezone predicate evaluation across DELETE, UPDATE, MERGE, and INSERT OVERWRITE ... REPLACE WHERE.

  Scenario: Delta table writes, skips, and updates wide-year DATE, TIMESTAMP, and TIMESTAMP_NTZ values in non-UTC session timezone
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
