# SPDX-License-Identifier: Apache-2.0

Feature: Structured JSON, CSV, XML, and Variant temporal options and read vs write default format rules
  Validates read vs write default pattern rules (flexible ISO date parsing in
  from_json / from_csv / schema_of_json vs strict yyyy-MM-dd in from_xml / schema_of_xml /
  schema_of_csv), custom timeZone / timestampFormat / timestampNTZFormat / dateFormat /
  timeFormat options (including sub-minute offsets and TIME(0..9)), integer JSON epoch-seconds
  on TIMESTAMP_LTZ, wide proleptic years, spark.sql.timestampType = TIMESTAMP_NTZ, and
  CSV/JSON file data source custom format projections.

  Rule: Read vs write default patterns across JSON, CSV, and XML functions

    @spark-4.1
    Scenario: to_json, to_csv, and to_xml write Spark 4.x ISO defaults and honor custom format and sub-minute timeZone options
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.session.timeZone = America/Los_Angeles
      When query
        """
        SELECT
          to_json(named_struct('ts', timestamp_micros(0), 'ntz', TIMESTAMP_NTZ '2024-01-15 10:20:30.120', 'd', DATE '2024-01-15', 'tm', TIME '14:30:00.5')) AS js_def,
          to_json(named_struct('ts', timestamp_micros(0), 'tm', TIME '14:30:00.5'), map('timeZone', '+05:30:45', 'timestampFormat', 'yyyy/MM/dd HH:mm:ss XXXXX', 'timeFormat', 'HH-mm-ss.SSS')) AS js_custom,
          to_csv(named_struct('ts', timestamp_micros(0), 'd', DATE '2024-01-15', 'tm', TIME '14:30:00.5'), map('timeZone', '+05:30:45', 'timestampFormat', 'yyyy-MM-dd HH:mm:ss')) AS csv_custom
        """
      Then query result
        | js_def                                                                                                   | js_custom                                                         | csv_custom                              |
        | {"ts":"1969-12-31T16:00:00.000-08:00","ntz":"2024-01-15T10:20:30.120","d":"2024-01-15","tm":"14:30:00.5"} | {"ts":"1970/01/01 05:30:45 +05:30:45","tm":"14-30-00.500"}        | 1970-01-01 05:30:45,2024-01-15,14:30:00.5 |

    @spark-4.1
    Scenario: from_json and from_csv accept flexible single-digit ISO dates by default while schema_of_csv and schema_of_xml enforce yyyy-MM-dd
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT
          CAST(from_json('{"d":"2024-1-2","ts":1705276800,"tm":"14:30:05.123456"}', 'd DATE, ts TIMESTAMP, tm TIME(6)') AS STRING) AS js_flex,
          CAST(from_csv('2024-1-2,14:30:05', 'd DATE, tm TIME(0)') AS STRING) AS csv_flex,
          schema_of_csv('2024-01-15,2024-01-15T10:20:30') AS csv_inferred_schema,
          schema_of_xml('<r><d1>2024-01-15</d1><d2>2024-1-2</d2></r>') AS xml_inferred_schema
        """
      Then query result
        | js_flex                                        | csv_flex               | csv_inferred_schema                 | xml_inferred_schema                         |
        | {2024-01-02, 2024-01-15 00:00:00, 14:30:05.123456} | {2024-01-02, 14:30:05} | STRUCT<_c0: DATE, _c1: TIMESTAMP>   | STRUCT<d1: DATE, d2: TIMESTAMP>             |

    Scenario: Wide proleptic years round-trip through to_json / from_json and to_csv / from_csv
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT
          from_json(to_json(named_struct('d0', DATE '0000-01-01', 'dbce', DATE '-0001-06-15', 'd10k', DATE '+10000-07-04')), 'd0 DATE, dbce DATE, d10k DATE') =
            named_struct('d0', DATE '0000-01-01', 'dbce', DATE '-0001-06-15', 'd10k', DATE '+10000-07-04') AS json_wide_eq,
          from_csv(to_csv(named_struct('d0', DATE '0000-01-01', 'd10k', DATE '+10000-07-04')), 'd0 DATE, d10k DATE') =
            named_struct('d0', DATE '0000-01-01', 'd10k', DATE '+10000-07-04') AS csv_wide_eq
        """
      Then query result
        | json_wide_eq | csv_wide_eq |
        | true         | true        |

  Rule: spark.sql.timestampType = TIMESTAMP_NTZ propagation across from_json, from_csv, from_xml, and variant_get

    Scenario: Default 'timestamp' type resolves to TIMESTAMP_NTZ when spark.sql.timestampType = TIMESTAMP_NTZ
      Given config spark.sql.session.timeZone = America/Los_Angeles
      Given config spark.sql.timestampType = TIMESTAMP_NTZ
      When query
        """
        SELECT
          typeof(from_json('{"t":"2024-01-15 10:20:30"}', 't TIMESTAMP').t) AS js_t_type,
          typeof(from_csv('2024-01-15 10:20:30', 't TIMESTAMP').t) AS csv_t_type,
          typeof(from_xml('<r><t>2024-01-15 10:20:30</t></r>', 't TIMESTAMP').t) AS xml_t_type,
          typeof(variant_get(parse_json('"2024-01-15 10:20:30"'), '$', 'timestamp')) AS vg_t_type,
          typeof(variant_get(parse_json('"2024-01-15T18:20:30Z"'), '$', 'timestamp_ltz')) AS vg_ltz_type,
          to_json(to_variant_object(named_struct('ts', TIMESTAMP_LTZ '2024-01-15 10:20:30'))) AS var_js
        """
      Then query result
        | js_t_type     | csv_t_type    | xml_t_type    | vg_t_type     | vg_ltz_type | var_js                             |
        | timestamp_ntz | timestamp_ntz | timestamp_ntz | timestamp_ntz | timestamp   | {"ts":"2024-01-15 10:20:30-08:00"} |

  Rule: CSV and JSON file data source custom format and timeZone options

    Scenario: CSV and JSON tables honor custom timestampFormat, dateFormat, and timeZone options on read and write
      Given variable csv_fmt_dir for temporary directory m6_csv_custom_fmt
      Given variable json_fmt_dir for temporary directory m6_json_custom_fmt
      Given final statement
        """
        DROP TABLE IF EXISTS m6_csv_fmt_tbl
        """
      Given final statement
        """
        DROP TABLE IF EXISTS m6_json_fmt_tbl
        """
      Given config spark.sql.session.timeZone = UTC
      Given statement template
        """
        CREATE TABLE m6_csv_fmt_tbl (id INT, d DATE, ts TIMESTAMP)
        USING csv
        OPTIONS (
          timeZone '+05:30:45',
          dateFormat 'dd/MM/yyyy',
          timestampFormat 'yyyy/MM/dd HH:mm:ss'
        )
        LOCATION {{ csv_fmt_dir.sql }}
        """
      Given statement template
        """
        CREATE TABLE m6_json_fmt_tbl (id INT, d DATE, ts TIMESTAMP)
        USING json
        OPTIONS (
          timeZone '+05:30:45',
          dateFormat 'dd/MM/yyyy',
          timestampFormat 'yyyy/MM/dd HH:mm:ss'
        )
        LOCATION {{ json_fmt_dir.sql }}
        """
      Given statement
        """
        INSERT INTO m6_csv_fmt_tbl VALUES
          (2, DATE '2024-07-15', timestamp_seconds(1721044800)),
          (1, DATE '1970-01-01', timestamp_seconds(0))
        """
      Given statement
        """
        INSERT INTO m6_json_fmt_tbl VALUES
          (2, DATE '2024-07-15', timestamp_seconds(1721044800)),
          (1, DATE '1970-01-01', timestamp_seconds(0))
        """
      When query
        """
        SELECT c.id, c.d AS csv_d, unix_seconds(c.ts) AS csv_s, j.d AS json_d, unix_seconds(j.ts) AS json_s
        FROM m6_csv_fmt_tbl c
        JOIN m6_json_fmt_tbl j ON c.id = j.id
        ORDER BY c.id
        """
      Then query result ordered
        | id | csv_d      | csv_s      | json_d     | json_s     |
        | 1  | 1970-01-01 | 0          | 1970-01-01 | 0          |
        | 2  | 2024-07-15 | 1721044800 | 2024-07-15 | 1721044800 |
