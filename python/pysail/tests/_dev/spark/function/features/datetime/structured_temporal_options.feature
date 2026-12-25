# SPDX-License-Identifier: Apache-2.0

Feature: Structured JSON, CSV, XML, and Variant temporal options and read vs write default format rules
  Validates read vs write default pattern rules (flexible ISO date parsing in
  from_json / from_csv / schema_of_json vs strict yyyy-MM-dd in from_xml / schema_of_xml /
  schema_of_csv), custom timeZone / timestampFormat / timestampNTZFormat / dateFormat /
  timeFormat options (including sub-minute offsets and TIME(0..9)), integer JSON epoch-seconds
  on TIMESTAMP_LTZ, wide proleptic years, Julian/Gregorian cutover dates, negative DST and :45
  timezones, and spark.sql.timestampType = TIMESTAMP_NTZ.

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
        | js_def                                                                                                       | js_custom                                                    | csv_custom                                 |
        | {"ts":"1969-12-31T16:00:00.000-08:00","ntz":"2024-01-15T10:20:30.120","d":"2024-01-15","tm":"14:30:00.5"} | {"ts":"1970/01/01 05:30:45 +05:30:45","tm":"14-30-00.500"} | 1970-01-01 05:30:45,2024-01-15,14:30:00.5 |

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
        | js_flex                                             | csv_flex               | csv_inferred_schema               | xml_inferred_schema             |
        | {2024-01-02, 2024-01-15 00:00:00, 14:30:05.123456} | {2024-01-02, 14:30:05} | STRUCT<_c0: DATE, _c1: TIMESTAMP> | STRUCT<d1: DATE, d2: TIMESTAMP> |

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

    Scenario: Europe/Dublin negative DST and Asia/Kathmandu 45-minute offset round-trip across JSON, CSV, and XML
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        WITH instants AS (
          SELECT
            timestamp_micros(1705320000000000) AS ts_winter,
            timestamp_micros(1718452800000000) AS ts_summer
        )
        SELECT
          to_json(named_struct('w', ts_winter, 's', ts_summer), map('timeZone', 'Europe/Dublin')) AS dublin_js,
          to_csv(named_struct('w', ts_winter, 's', ts_summer), map('timeZone', 'Europe/Dublin', 'timestampFormat', 'yyyy-MM-dd HH:mm:ss z')) AS dublin_z_csv,
          to_json(named_struct('w', ts_winter), map('timeZone', 'Asia/Kathmandu')) AS kathmandu_js,
          from_json(to_json(named_struct('w', ts_winter, 's', ts_summer), map('timeZone', 'Europe/Dublin')), 'w TIMESTAMP, s TIMESTAMP', map('timeZone', 'Europe/Dublin')) =
            named_struct('w', ts_winter, 's', ts_summer) AS dublin_js_rt,
          from_csv(to_csv(named_struct('w', ts_winter, 's', ts_summer), map('timeZone', 'Asia/Kathmandu')), 'w TIMESTAMP, s TIMESTAMP', map('timeZone', 'Asia/Kathmandu')) =
            named_struct('w', ts_winter, 's', ts_summer) AS kathmandu_csv_rt,
          from_xml(to_xml(named_struct('w', ts_winter, 's', ts_summer), map('rowTag', 'r', 'timeZone', 'Asia/Kathmandu')), 'w TIMESTAMP, s TIMESTAMP', map('rowTag', 'r', 'timeZone', 'Asia/Kathmandu')) =
            named_struct('w', ts_winter, 's', ts_summer) AS kathmandu_xml_rt
        FROM instants
        """
      Then query result
        | dublin_js                                                            | dublin_z_csv                                   | kathmandu_js                              | dublin_js_rt | kathmandu_csv_rt | kathmandu_xml_rt |
        | {"w":"2024-01-15T12:00:00.000Z","s":"2024-06-15T13:00:00.000+01:00"} | 2024-01-15 12:00:00 GMT,2024-06-15 13:00:00 IST | {"w":"2024-01-15T17:45:00.000+05:45"} | true         | true             | true             |

    Scenario: Proleptic 1582-10-04 and 1582-10-15 cutover dates round-trip across JSON, CSV, and XML
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        WITH cutover AS (
          SELECT named_struct('d1', DATE '1582-10-04', 'd2', DATE '1582-10-15') AS s
        )
        SELECT
          to_json(s) AS js,
          to_csv(s) AS csv,
          from_json(to_json(s), 'd1 DATE, d2 DATE') = s AS js_rt,
          from_csv(to_csv(s), 'd1 DATE, d2 DATE') = s AS csv_rt,
          from_xml(to_xml(s, map('rowTag', 'r')), 'd1 DATE, d2 DATE', map('rowTag', 'r')) = s AS xml_rt
        FROM cutover
        """
      Then query result
        | js                                    | csv                   | js_rt | csv_rt | xml_rt |
        | {"d1":"1582-10-04","d2":"1582-10-15"} | 1582-10-04,1582-10-15 | true  | true   | true   |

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

  Rule: NULL input skips timeZone option validation across JSON, CSV, and XML functions

    Scenario: from_json, to_json, from_csv, to_csv, from_xml, and to_xml return NULL on NULL input with invalid timeZone
      When query
        """
        SELECT
          from_json(CAST(NULL AS STRING), 'ts TIMESTAMP', map('timeZone', 'Not/AZone')) AS fj,
          to_json(CAST(NULL AS STRUCT<ts: TIMESTAMP>), map('timeZone', 'Not/AZone')) AS tj,
          from_csv(CAST(NULL AS STRING), 'ts TIMESTAMP', map('timeZone', 'Not/AZone')) AS fc,
          to_csv(CAST(NULL AS STRUCT<ts: TIMESTAMP>), map('timeZone', 'Not/AZone')) AS tc,
          from_xml(CAST(NULL AS STRING), 'ts TIMESTAMP', map('timeZone', 'Not/AZone')) AS fx,
          to_xml(CAST(NULL AS STRUCT<ts: TIMESTAMP>), map('timeZone', 'Not/AZone')) AS tx
        """
      Then query result
        | fj   | tj   | fc   | tc   | fx   | tx   |
        | NULL | NULL | NULL | NULL | NULL | NULL |

  Rule: Wide Arrow Decimal256 round-trip across structured CSV, JSON, and XML functions

    @sail-only
    Scenario: DECIMAL(50, 2) round-trips accurately across to_csv, to_json, to_xml, from_csv, from_json, and from_xml
      When query
        """
        WITH wide AS (
          SELECT named_struct('d', CAST('1234567890123456789012345678901234567890.45' AS DECIMAL(50, 2))) AS s
        )
        SELECT
          to_csv(s) AS csv_out,
          to_json(s) AS json_out,
          trim(BOTH ' \n\r' FROM to_xml(s, map('rowTag', 'r', 'indent', ''))) AS xml_out,
          CAST(from_json('{"d": 123.45}', 'd DECIMAL(50, 2)').d AS STRING) AS fj_num,
          CAST(from_json(to_json(s), 'd DECIMAL(50, 2)').d AS STRING) AS fj_wide,
          CAST(from_json('{"d": 1234567890123456789012345678.95}', 'd DECIMAL(38, 2)').d AS STRING) AS fj_dec128,
          CAST(from_xml('<r><d>123.45</d></r>', 'd DECIMAL(50, 2)').d AS STRING) AS fx_num,
          CAST(from_xml(to_xml(s, map('rowTag', 'r')), 'd DECIMAL(50, 2)').d AS STRING) AS fx_wide,
          CAST(from_csv(to_csv(s), 'd DECIMAL(50, 2)').d AS STRING) AS fc_wide
        FROM wide
        """
      Then query result
        | csv_out                                     | json_out                                          | xml_out                                                | fj_num | fj_wide                                     | fj_dec128                       | fx_num | fx_wide                                     | fc_wide                                     |
        | 1234567890123456789012345678901234567890.45 | {"d":1234567890123456789012345678901234567890.45} | <r><d>1234567890123456789012345678901234567890.45</d></r> | 123.45 | 1234567890123456789012345678901234567890.45 | 1234567890123456789012345678.95 | 123.45 | 1234567890123456789012345678901234567890.45 | 1234567890123456789012345678901234567890.45 |
