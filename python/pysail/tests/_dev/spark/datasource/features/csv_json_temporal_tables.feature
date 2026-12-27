# SPDX-License-Identifier: Apache-2.0

Feature: CSV and JSON table temporal sources and sinks
  Validates Spark 4.x default ISO millisecond timestamp formatting (.000), parity with
  to_csv / to_json, table and read/write options (timeZone, timestampFormat,
  timestampNTZFormat, dateFormat, timeFormat), TIME(0..9), wide proleptic years,
  DST spring-forward gaps, integer JSON epoch-seconds, and nested structs.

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
        OPTIONS (
          timestampFormat "yyyy-MM-dd'T'HH:mm:ss[.SSSSSS][XXXXX]",
          timestampNTZFormat "yyyy-MM-dd'T'HH:mm:ss[.SSSSSS]"
        )
        LOCATION {{ csv_dir.sql }}
        """
      Given statement template
        """
        CREATE TABLE json_tz_tbl (id INT, d DATE, ts TIMESTAMP, ntz TIMESTAMP_NTZ, nested STRUCT<ts: TIMESTAMP>)
        USING json
        OPTIONS (
          timestampFormat "yyyy-MM-dd'T'HH:mm:ss[.SSSSSS][XXXXX]",
          timestampNTZFormat "yyyy-MM-dd'T'HH:mm:ss[.SSSSSS]"
        )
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

  Rule: Default CSV and JSON sinks emit .000 millisecond ISO timestamps matching to_csv and to_json

    @spark-4.1
    Scenario: CSV and JSON table sinks match to_csv and to_json byte-for-byte across zero, millisecond, and sub-millisecond fractions
      Given variable csv_def_dir for temporary directory csv_def_parity
      Given variable json_def_dir for temporary directory json_def_parity
      Given final statement
        """
        DROP TABLE IF EXISTS csv_def_sink
        """
      Given final statement
        """
        DROP TABLE IF EXISTS csv_def_raw
        """
      Given final statement
        """
        DROP TABLE IF EXISTS json_def_sink
        """
      Given final statement
        """
        DROP TABLE IF EXISTS json_def_raw
        """
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.session.timeZone = UTC
      Given statement template
        """
        CREATE TABLE csv_def_sink (id INT, ts TIMESTAMP, ntz TIMESTAMP_NTZ, d DATE, tm TIME(6))
        USING csv
        LOCATION {{ csv_def_dir.sql }}
        """
      Given statement template
        """
        CREATE TABLE json_def_sink (id INT, ts TIMESTAMP, ntz TIMESTAMP_NTZ, d DATE, tm TIME(6))
        USING json
        LOCATION {{ json_def_dir.sql }}
        """
      Given statement
        """
        INSERT INTO csv_def_sink VALUES
          (1, TIMESTAMP '2020-12-12 17:12:12', TIMESTAMP_NTZ '2020-12-12 17:12:12', DATE '2020-12-12', TIME '14:30:00'),
          (2, TIMESTAMP '2020-12-12 17:12:12.120000', TIMESTAMP_NTZ '2020-12-12 17:12:12.120000', DATE '1582-10-04', TIME '14:30:00.120000'),
          (3, TIMESTAMP '2020-12-12 17:12:12.123400', TIMESTAMP_NTZ '2020-12-12 17:12:12.123400', DATE '0000-01-01', TIME '14:30:00.123400')
        """
      Given statement
        """
        INSERT INTO json_def_sink VALUES
          (1, TIMESTAMP '2020-12-12 17:12:12', TIMESTAMP_NTZ '2020-12-12 17:12:12', DATE '2020-12-12', TIME '14:30:00'),
          (2, TIMESTAMP '2020-12-12 17:12:12.120000', TIMESTAMP_NTZ '2020-12-12 17:12:12.120000', DATE '1582-10-04', TIME '14:30:00.120000'),
          (3, TIMESTAMP '2020-12-12 17:12:12.123400', TIMESTAMP_NTZ '2020-12-12 17:12:12.123400', DATE '0000-01-01', TIME '14:30:00.123400')
        """
      Given statement template
        """
        CREATE TABLE csv_def_raw (value STRING) USING text LOCATION {{ csv_def_dir.sql }}
        """
      Given statement template
        """
        CREATE TABLE json_def_raw (value STRING) USING text LOCATION {{ json_def_dir.sql }}
        """
      When query
        """
        WITH expected AS (
          SELECT
            id,
            to_csv(named_struct('id', id, 'ts', ts, 'ntz', ntz, 'd', d, 'tm', tm)) AS exp_csv,
            to_json(named_struct('id', id, 'ts', ts, 'ntz', ntz, 'd', d, 'tm', tm)) AS exp_json
          FROM VALUES
            (1, TIMESTAMP '2020-12-12 17:12:12', TIMESTAMP_NTZ '2020-12-12 17:12:12', DATE '2020-12-12', TIME '14:30:00'),
            (2, TIMESTAMP '2020-12-12 17:12:12.120000', TIMESTAMP_NTZ '2020-12-12 17:12:12.120000', DATE '1582-10-04', TIME '14:30:00.120000'),
            (3, TIMESTAMP '2020-12-12 17:12:12.123400', TIMESTAMP_NTZ '2020-12-12 17:12:12.123400', DATE '0000-01-01', TIME '14:30:00.123400')
          AS t(id, ts, ntz, d, tm)
        )
        SELECT
          e.id,
          c.value AS csv_line,
          c.value = e.exp_csv AS csv_matches_to_csv,
          j.value = e.exp_json AS json_matches_to_json
        FROM expected e
        JOIN csv_def_raw c ON c.value LIKE concat(CAST(e.id AS STRING), ',%')
        JOIN json_def_raw j ON j.value LIKE concat('{"id":', CAST(e.id AS STRING), ',%')
        ORDER BY e.id
        """
      Then query result ordered
        | id | csv_line                                                        | csv_matches_to_csv | json_matches_to_json |
        | 1  | 1,2020-12-12T17:12:12.000Z,2020-12-12T17:12:12.000,2020-12-12,14:30:00      | true               | true                 |
        | 2  | 2,2020-12-12T17:12:12.120Z,2020-12-12T17:12:12.120,1582-10-04,14:30:00.12   | true               | true                 |
        | 3  | 3,2020-12-12T17:12:12.123Z,2020-12-12T17:12:12.123,0000-01-01,14:30:00.1234 | true               | true                 |

  Rule: Custom table OPTIONS and TIME(0..9) round-trip across CSV and JSON

    @spark-4.1
    Scenario: CSV and JSON tables honor custom timeZone, timestampFormat, timestampNTZFormat, dateFormat, and timeFormat on write and read
      Given variable csv_opt_dir for temporary directory csv_custom_opts
      Given variable json_opt_dir for temporary directory json_custom_opts
      Given final statement
        """
        DROP TABLE IF EXISTS csv_opt_tbl
        """
      Given final statement
        """
        DROP TABLE IF EXISTS csv_opt_raw
        """
      Given final statement
        """
        DROP TABLE IF EXISTS json_opt_tbl
        """
      Given final statement
        """
        DROP TABLE IF EXISTS json_opt_raw
        """
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.session.timeZone = America/Los_Angeles
      Given statement template
        """
        CREATE TABLE csv_opt_tbl (id INT, ts TIMESTAMP, ntz TIMESTAMP_NTZ, d DATE, tm TIME(3))
        USING csv
        OPTIONS (
          timeZone '+05:30:45',
          timestampFormat 'yyyy/MM/dd HH:mm:ss XXXXX',
          timestampNTZFormat 'yyyy/MM/dd HH:mm:ss',
          dateFormat 'dd-MM-yyyy',
          timeFormat 'HH-mm-ss.SSS'
        )
        LOCATION {{ csv_opt_dir.sql }}
        """
      Given statement template
        """
        CREATE TABLE json_opt_tbl (id INT, ts TIMESTAMP, ntz TIMESTAMP_NTZ, d DATE, tm TIME(3))
        USING json
        OPTIONS (
          timeZone '+05:30:45',
          timestampFormat 'yyyy/MM/dd HH:mm:ss XXXXX',
          timestampNTZFormat 'yyyy/MM/dd HH:mm:ss',
          dateFormat 'dd-MM-yyyy',
          timeFormat 'HH-mm-ss.SSS'
        )
        LOCATION {{ json_opt_dir.sql }}
        """
      Given statement
        """
        INSERT INTO csv_opt_tbl VALUES
          (1, timestamp_seconds(0), TIMESTAMP_NTZ '2024-01-15 10:20:30', DATE '2024-01-15', CAST(TIME '14:30:00.5' AS TIME(3)))
        """
      Given statement
        """
        INSERT INTO json_opt_tbl VALUES
          (1, timestamp_seconds(0), TIMESTAMP_NTZ '2024-01-15 10:20:30', DATE '2024-01-15', CAST(TIME '14:30:00.5' AS TIME(3)))
        """
      Given statement template
        """
        CREATE TABLE csv_opt_raw (value STRING) USING text LOCATION {{ csv_opt_dir.sql }}
        """
      Given statement template
        """
        CREATE TABLE json_opt_raw (value STRING) USING text LOCATION {{ json_opt_dir.sql }}
        """
      Given config spark.sql.session.timeZone = Asia/Tokyo
      When query
        """
        SELECT
          (SELECT value FROM csv_opt_raw) AS csv_raw,
          (SELECT value FROM json_opt_raw) AS json_raw,
          unix_seconds(c.ts) AS csv_ep,
          CAST(c.ntz AS STRING) AS csv_ntz,
          CAST(c.d AS STRING) AS csv_d,
          CAST(c.tm AS STRING) AS csv_tm,
          unix_seconds(j.ts) AS json_ep,
          CAST(j.ntz AS STRING) AS json_ntz,
          CAST(j.d AS STRING) AS json_d,
          CAST(j.tm AS STRING) AS json_tm
        FROM csv_opt_tbl c
        JOIN json_opt_tbl j ON c.id = j.id
        """
      Then query result
        | csv_raw                                                            | json_raw                                                                                                    | csv_ep | csv_ntz             | csv_d      | csv_tm     | json_ep | json_ntz            | json_d     | json_tm    |
        | 1,1970/01/01 05:30:45 +05:30:45,2024/01/15 10:20:30,15-01-2024,14-30-00.500 | {"id":1,"ts":"1970/01/01 05:30:45 +05:30:45","ntz":"2024/01/15 10:20:30","d":"15-01-2024","tm":"14-30-00.500"} | 0      | 2024-01-15 10:20:30 | 2024-01-15 | 14:30:00.5 | 0       | 2024-01-15 10:20:30 | 2024-01-15 | 14:30:00.5 |

    @spark-4.1
    Scenario: TIME(0), TIME(3), TIME(6), and TIME(9) columns round-trip through CSV and JSON tables preserving precision
      Given variable csv_time_dir for temporary directory csv_time_prec
      Given variable json_time_dir for temporary directory json_time_prec
      Given final statement
        """
        DROP TABLE IF EXISTS csv_time_tbl
        """
      Given final statement
        """
        DROP TABLE IF EXISTS json_time_tbl
        """
      Given config spark.sql.timeType.enabled = true
      Given statement template
        """
        CREATE TABLE csv_time_tbl (id INT, t0 TIME(0), t3 TIME(3), t6 TIME(6), t9 TIME(9))
        USING csv
        LOCATION {{ csv_time_dir.sql }}
        """
      Given statement template
        """
        CREATE TABLE json_time_tbl (id INT, t0 TIME(0), t3 TIME(3), t6 TIME(6), t9 TIME(9), nested STRUCT<t4: TIME(4)>)
        USING json
        LOCATION {{ json_time_dir.sql }}
        """
      Given statement
        """
        INSERT INTO csv_time_tbl VALUES
          (1, CAST(TIME '14:30:45.123456789' AS TIME(0)), CAST(TIME '14:30:45.123456789' AS TIME(3)), CAST(TIME '14:30:45.123456789' AS TIME(6)), TIME '14:30:45.123456789'),
          (2, CAST(TIME '00:00:00' AS TIME(0)), CAST(TIME '23:59:59.900' AS TIME(3)), TIME '12:00:00.000100', TIME '12:00:00.000000100')
        """
      Given statement
        """
        INSERT INTO json_time_tbl VALUES
          (1, CAST(TIME '14:30:45.123456789' AS TIME(0)), CAST(TIME '14:30:45.123456789' AS TIME(3)), CAST(TIME '14:30:45.123456789' AS TIME(6)), TIME '14:30:45.123456789', named_struct('t4', CAST(TIME '14:30:45.123456789' AS TIME(4)))),
          (2, CAST(TIME '00:00:00' AS TIME(0)), CAST(TIME '23:59:59.900' AS TIME(3)), TIME '12:00:00.000100', TIME '12:00:00.000000100', named_struct('t4', CAST(TIME '09:05:01.5000' AS TIME(4))))
        """
      When query
        """
        SELECT
          c.id,
          typeof(c.t0) AS ty0,
          typeof(c.t3) AS ty3,
          typeof(c.t6) AS ty6,
          typeof(c.t9) AS ty9,
          typeof(j.nested.t4) AS tyn4,
          CAST(c.t0 AS STRING) AS c0,
          CAST(c.t3 AS STRING) AS c3,
          CAST(c.t6 AS STRING) AS c6,
          CAST(c.t9 AS STRING) AS c9,
          CAST(j.t9 AS STRING) AS j9,
          CAST(j.nested.t4 AS STRING) AS jn4
        FROM csv_time_tbl c
        JOIN json_time_tbl j ON c.id = j.id
        ORDER BY c.id
        """
      Then query result ordered
        | id | ty0     | ty3     | ty6     | ty9     | tyn4    | c0       | c3           | c6              | c9                 | j9                 | jn4           |
        | 1  | time(0) | time(3) | time(6) | time(9) | time(4) | 14:30:45 | 14:30:45.123 | 14:30:45.123456 | 14:30:45.123456789 | 14:30:45.123456789 | 14:30:45.1234 |
        | 2  | time(0) | time(3) | time(6) | time(9) | time(4) | 00:00:00 | 23:59:59.9   | 12:00:00.0001   | 12:00:00.0000001   | 12:00:00.0000001   | 09:05:01.5    |
