# SPDX-License-Identifier: Apache-2.0

Feature: DateTimeFormatter pattern engine, to_char/to_varchar, parse functions, and schema nullability
  Validates DateTimeFormatter token rules ('y' proleptic vs 'y ... G' era,
  SignStyle::ExceedsPad, 'yy' SignStyle::Never, 'DD' width bounds, 'K' 0..11 bounds,
  'O' vs 'OOOO', bare 'a'/'h'/'K' defaults, 'z'/'zzzz'/'VV' formatting and parsing,
  date_format(TIME), to_char/to_varchar, 1-arg vs 2-arg schema nullability, and
  Sail-specific evaluation safeguards).

  Rule: Proleptic year 'y' vs Era 'y ... G', SignStyle::ExceedsPad, and strict parse token bounds

    Scenario: 'y' without 'G' formats proleptic years (0000 and BCE) while 'y ... G' formats YearOfEra
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT
          date_format(DATE '0000-01-01', 'yyyy-MM-dd') AS y0_proleptic,
          date_format(DATE '-0001-06-15', 'yyyy-MM-dd') AS bce_proleptic,
          date_format(DATE '0000-01-01', 'yyyy-MM-dd G') AS y0_era,
          date_format(DATE '-0001-06-15', 'yyyy-MM-dd G') AS bce_era,
          date_format(DATE '+10000-03-15', 'yyyy-MM-dd') AS y10000_pad,
          to_date('+10000-03-15', 'yyyy-MM-dd') = DATE '+10000-03-15' AS y10000_parsed
        """
      Then query result
        | y0_proleptic | bce_proleptic | y0_era        | bce_era       | y10000_pad  | y10000_parsed |
        | 0000-01-01   | -0001-06-15   | 0001-01-01 BC | 0002-06-15 BC | +10000-03-15 | true          |

    Scenario: Localized offset 'O' vs 'OOOO', AM/PM defaults, and zone-name parsing
      Given config spark.sql.session.timeZone = +05:30:45
      When query
        """
        SELECT
          date_format(timestamp_micros(0), 'O | OOOO | XXXXX') AS submin_offsets,
          unix_seconds(to_timestamp('2024-07-15 12:00:00 GMT+05:30:45', 'yyyy-MM-dd HH:mm:ss OOOO')) AS parsed_oooo,
          unix_seconds(to_timestamp('2024-07-15 12:00:00 PDT', 'yyyy-MM-dd HH:mm:ss z')) AS parsed_pdt,
          unix_seconds(to_timestamp('2024-07-15 12:00:00 America/New_York', 'yyyy-MM-dd HH:mm:ss VV')) AS parsed_vv,
          date_format(to_timestamp('PM', 'a'), 'HH:mm') AS bare_pm,
          date_format(to_timestamp('12', 'h'), 'HH:mm') AS bare_h12
        """
      Then query result
        | submin_offsets                         | parsed_oooo | parsed_pdt | parsed_vv  | bare_pm | bare_h12 |
        | GMT+5:30:45 \| GMT+05:30:45 \| +05:30:45 | 1721024955  | 1721070000 | 1721059200 | 12:00   | 00:00    |

    Scenario: CLDR 'z' resolves IST and BST defaults and formats 1969 Europe/London standard time
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT
          CAST(to_timestamp('2024-01-15 12:00:00 IST', 'yyyy-MM-dd HH:mm:ss z') AS STRING) AS ist_res,
          CAST(to_timestamp('2024-07-15 12:00:00 BST', 'yyyy-MM-dd HH:mm:ss z') AS STRING) AS bst_res
        """
      Then query result
        | ist_res             | bst_res             |
        | 2024-01-15 12:00:00 | 2024-07-15 01:00:00 |
      Given config spark.sql.session.timeZone = Europe/London
      When query
        """
        SELECT date_format(TIMESTAMP '1969-12-31 23:59:59.999999', 'yyyy-MM-dd HH:mm:ss z') AS uk_1969
        """
      Then query result
        | uk_1969                 |
        | 1969-12-31 23:59:59 GMT |

    Scenario Outline: Strict pattern bounds reject invalid <case>
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT <expr>
        """
      Then query error (?i)CANNOT_PARSE_TIMESTAMP

      Examples:
        | case                       | expr                                                         |
        | 1-digit DD under 'yyyy-DD' | to_date('2024-5', 'yyyy-DD')                                 |
        | hour 12 under 'KK'         | to_timestamp('2024-01-15 12:00 PM', 'yyyy-MM-dd KK:mm a')    |
        | signed '+24' under 'yy'    | to_date('+24-01-15', 'yy-MM-dd')                             |

  Rule: date_format(TIME), to_char, and to_varchar on DATE, TIMESTAMP, and TIME

    @spark-4.1
    Scenario: date_format, to_char, and to_varchar format TIME, DATE, and TIMESTAMP in session timezone
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.session.timeZone = Asia/Tokyo
      When query
        """
        SELECT
          date_format(TIME '14:05:09.123456', 'HH:mm:ss.SSSSSS hh:mm a KK') AS df_t6,
          date_format(CAST('00:05:09.123456789' AS TIME(9)), 'HH:mm:ss.SSSSSSSSS a') AS df_t9,
          to_char(DATE '2024-02-29', 'yyyy/MM/dd') AS tc_d,
          to_char(timestamp_micros(0), 'yyyy-MM-dd HH:mm:ss XXX') AS tc_ts,
          to_varchar(TIME '23:59:59.5', 'HH:mm:ss.SSS') AS tvc_t
        """
      Then query result
        | df_t6                           | df_t9                  | tc_d       | tc_ts                      | tvc_t        |
        | 14:05:09.123456 02:05 PM 02     | 00:05:09.123456789 AM  | 2024/02/29 | 1970-01-01 09:00:00 +09:00 | 23:59:59.500 |

    @spark-4.1
    Scenario: date_format on TIME rejects date tokens with INVALID_PARAMETER_VALUE.PATTERN
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT date_format(TIME '14:05:09', 'yyyy-MM-dd HH:mm:ss')
        """
      Then query error (?i)INVALID_PARAMETER_VALUE

  Rule: Exact 1-arg vs 2-arg and EvalMode.LEGACY vs TRY_CAST schema nullability contracts

    Scenario: Numeric and String to_timestamp / try_to_timestamp nullability matches Spark 4.3.0
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT
          to_timestamp(id) AS to_ts_i64,
          try_to_timestamp(id) AS try_to_ts_i64,
          to_timestamp(CAST(id AS INT)) AS to_ts_i32,
          try_to_timestamp(CAST(id AS INT)) AS try_to_ts_i32,
          to_timestamp(CAST(id AS DOUBLE)) AS to_ts_f64,
          to_timestamp('2024-01-15') AS to_ts_1arg_str,
          to_timestamp('2024-01-15', 'yyyy-MM-dd') AS to_ts_2arg_str,
          try_to_timestamp('2024-01-15', 'yyyy-MM-dd') AS try_to_ts_2arg_str
        FROM range(2)
        """
      Then query schema
        """
        root
         |-- to_ts_i64: timestamp (nullable = false)
         |-- try_to_ts_i64: timestamp (nullable = false)
         |-- to_ts_i32: timestamp (nullable = false)
         |-- try_to_ts_i32: timestamp (nullable = false)
         |-- to_ts_f64: timestamp (nullable = true)
         |-- to_ts_1arg_str: timestamp (nullable = true)
         |-- to_ts_2arg_str: timestamp (nullable = false)
         |-- try_to_ts_2arg_str: timestamp (nullable = true)
        """

    Scenario: unix_timestamp and to_unix_timestamp do not evaluate ignored format expression on typed DATE or NULL
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT
          unix_timestamp(DATE '1970-01-01', CAST(raise_error(concat('u1-', CAST(id AS STRING))) AS STRING)) AS u1,
          to_unix_timestamp(DATE '1970-01-02', CAST(raise_error(concat('u2-', CAST(id AS STRING))) AS STRING)) AS u2,
          unix_timestamp(CAST(NULL AS DATE), CAST(raise_error(concat('u3-', CAST(id AS STRING))) AS STRING)) AS u3
        FROM range(1)
        """
      Then query result
        | u1 | u2    | u3   |
        | 0  | 86400 | NULL |

  Rule: Sail-specific format handling and typed-input preservation

    @sail-only
    Scenario: Unused format expression is pruned in to_date and to_timestamp when first argument is typed DATE or TIMESTAMP
      When query
        """
        SELECT
          to_date(DATE '2024-01-15', CAST(raise_error(CAST(id AS STRING)) AS STRING)) AS d,
          CAST(to_timestamp(timestamp_micros(0), CAST(raise_error(CAST(id AS STRING)) AS STRING)) AS STRING) AS ts
        FROM range(1)
        """
      Then query result
        | d          | ts                  |
        | 2024-01-15 | 1970-01-01 00:00:00 |

    @sail-only
    Scenario: Format pattern compilation is skipped on runtime NULL data
      When query
        """
        SELECT
          to_timestamp(s, 'invalid_pattern_#') AS r1,
          to_date(s, 'invalid_pattern_#') AS r2,
          date_format(ts, 'invalid_pattern_#') AS r3,
          unix_timestamp(s, 'invalid_pattern_#') AS r4,
          from_unixtime(bi, 'invalid_pattern_#') AS r5
        FROM (
          SELECT
            CASE WHEN id = 0 THEN CAST(NULL AS STRING) ELSE '2024-01-15' END AS s,
            CASE WHEN id = 0 THEN CAST(NULL AS TIMESTAMP) ELSE timestamp_micros(0) END AS ts,
            CASE WHEN id = 0 THEN CAST(NULL AS BIGINT) ELSE 0L END AS bi
          FROM range(1)
        )
        """
      Then query result
        | r1   | r2   | r3   | r4   | r5   |
        | NULL | NULL | NULL | NULL | NULL |

    @sail-only
    Scenario: Format pattern compilation is skipped on 0-row batches
      When query
        """
        SELECT
          to_timestamp(CAST(id AS STRING), 'invalid_pattern_#') AS r1,
          to_date(CAST(id AS STRING), 'invalid_pattern_#') AS r2,
          date_format(timestamp_micros(id), 'invalid_pattern_#') AS r3,
          unix_timestamp(CAST(id AS STRING), 'invalid_pattern_#') AS r4,
          from_unixtime(id, 'invalid_pattern_#') AS r5
        FROM range(0)
        """
      Then query result
        | r1 | r2 | r3 | r4 | r5 |

    Scenario: from_unixtime returns NULL without validating format when string seconds fail legacy cast
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT from_unixtime('abc', 'INVALID') AS r
        """
      Then query result
        | r    |
        | NULL |

    @sail-only
    Scenario: Two-argument typed to_timestamp_ntz, to_timestamp_ltz, and to_date preserve uncorrupted wall-clock values
      Given config spark.sql.session.timeZone = Europe/Amsterdam
      When query
        """
        SELECT
          CAST(to_timestamp_ntz(timestamp_micros(1603589400000000L), 'yyyy') AS STRING) AS ntz_from_ltz,
          CAST(to_timestamp_ntz(DATE '2020-01-01', 'yyyy') AS STRING) AS ntz_from_date,
          CAST(to_timestamp_ltz(TIMESTAMP_NTZ '2020-01-01 00:30:00', 'yyyy') AS STRING) AS ltz_from_ntz,
          CAST(to_date(TIMESTAMP_NTZ '2020-01-01 00:30:00', 'yyyy') AS STRING) AS date_from_ntz
        """
      Then query result
        | ntz_from_ltz        | ntz_from_date       | ltz_from_ntz        | date_from_ntz |
        | 2020-10-25 02:30:00 | 2020-01-01 00:00:00 | 2020-01-01 00:30:00 | 2020-01-01    |

    @sail-only
    Scenario: Two-argument numeric inputs convert via string representation in to_timestamp and to_date
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT
          CAST(to_timestamp(20240115, 'yyyyMMdd') AS STRING) AS r_ltz,
          CAST(to_timestamp_ntz(20240115, 'yyyyMMdd') AS STRING) AS r_ntz,
          CAST(to_date(20240115, 'yyyyMMdd') AS STRING) AS r_date
        """
      Then query result
        | r_ltz               | r_ntz               | r_date     |
        | 2024-01-15 00:00:00 | 2024-01-15 00:00:00 | 2024-01-15 |
