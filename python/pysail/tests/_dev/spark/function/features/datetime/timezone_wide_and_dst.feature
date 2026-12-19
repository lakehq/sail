# SPDX-License-Identifier: Apache-2.0

Feature: Wide proleptic years, DST transitions, post-2099 DST, SystemV zones, and scalar subquery nullability

  Rule: Wide timestamps and dates format across the full proleptic Gregorian range without ERROR

    Scenario Outline: Extreme LONG_MAX and LONG_MIN timestamps format in non-UTC session zone <zone>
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

    Scenario Outline: Proleptic Gregorian year 0000 and BCE timestamps round-trip cleanly: <input>
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT CAST(to_timestamp('<input>') AS STRING) AS formatted
        """
      Then query result
        | formatted   |
        | <formatted> |

      Examples:
        | input                  | formatted              |
        | 0000-02-29 12:34:56.5  | 0000-02-29 12:34:56.5  |
        | -0001-01-05 00:00:00   | -0001-01-05 00:00:00   |
        | -0044-03-15 09:30:00   | -0044-03-15 09:30:00   |
        | +10000-01-05 00:00:00  | +10000-01-05 00:00:00  |
        | 294247-01-01 00:00:00  | +294247-01-01 00:00:00 |

  Rule: DST spring-forward gaps, skipped calendar days, and fall-back overlaps match Spark ZonedDateTime rules

    Scenario Outline: Localizing across spring-forward gaps and fall-back overlaps in <zone>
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
        | zone                | local                      | micros           | formatted                  |
        | America/Los_Angeles | 2024-03-10 02:30:15.123456 | 1710066615123456 | 2024-03-10 03:30:15.123456 |
        | Australia/Lord_Howe | 2024-10-06 02:15:00        | 1728143100000000 | 2024-10-06 02:45:00        |
        | Pacific/Apia        | 2011-12-30 12:34:56        | 1325284496000000 | 2011-12-31 12:34:56        |
        | America/Los_Angeles | 2024-11-03 01:30:15.123456 | 1730622615123456 | 2024-11-03 01:30:15.123456 |

  Rule: Post-2099 timestamps continue observing recurring DST rules

    Scenario Outline: Post-2099 timestamp localization and formatting in <zone> at <local>
      Given config spark.sql.session.timeZone = <zone>
      When query
        """
        SELECT
          unix_micros(to_timestamp('<local>')) AS parsed_us,
          CAST(to_timestamp('<local>') AS STRING) AS formatted
        """
      Then query result
        | parsed_us | formatted |
        | <micros>  | <local>   |

      Examples:
        | zone                | local               | micros           |
        | America/Los_Angeles | 2150-07-01 12:00:00 | 5695988400000000 |
        | America/Los_Angeles | 2150-01-15 12:00:00 | 5681563200000000 |
        | Australia/Sydney    | 2150-01-15 12:00:00 | 5681494800000000 |
        | Australia/Sydney    | 2150-07-01 12:00:00 | 5695927200000000 |
        | Asia/Tokyo          | 2150-07-01 12:00:00 | 5695930800000000 |

  Rule: OpenJDK SystemV fixed and historical/recurring DST zones are supported and ROC is rejected

    Scenario Outline: SystemV zone <zone> localizes and formats <local>
      Given config spark.sql.session.timeZone = <zone>
      When query
        """
        SELECT
          current_timezone() AS active_zone,
          unix_micros(TIMESTAMP '<local>') AS lit_us,
          unix_micros(to_timestamp('<local>')) AS parsed_us,
          CAST(to_timestamp('<local>') AS STRING) AS formatted
        """
      Then query result
        | active_zone | lit_us   | parsed_us | formatted   |
        | <zone>      | <micros> | <micros>  | <formatted> |

      Examples:
        | zone            | local               | micros            | formatted           |
        | SystemV/EST5    | 2024-07-01 12:00:00 | 1719853200000000  | 2024-07-01 12:00:00 |
        | SystemV/EST5EDT | 1899-07-01 12:00:00 | -2224825200000000 | 1899-07-01 12:00:00 |
        | SystemV/EST5EDT | 1974-01-06 02:30:00 | 126689400000000   | 1974-01-06 03:30:00 |
        | SystemV/EST5EDT | 1974-11-24 01:30:00 | 154503000000000   | 1974-11-24 01:30:00 |
        | SystemV/EST5EDT | 1975-02-23 02:30:00 | 162372600000000   | 1975-02-23 03:30:00 |
        | SystemV/EST5EDT | 2024-03-20 12:00:00 | 1710954000000000  | 2024-03-20 12:00:00 |
        | SystemV/EST5EDT | 2024-04-28 02:30:00 | 1714289400000000  | 2024-04-28 03:30:00 |
        | SystemV/EST5EDT | 2024-10-27 01:30:00 | 1730007000000000  | 2024-10-27 01:30:00 |
        | SystemV/EST5EDT | 2150-07-01 12:00:00 | 5695977600000000  | 2150-07-01 12:00:00 |

    @spark-4
    Scenario: SET TIME ZONE rejects ROC matching OpenJDK ZoneId
      Given config spark.sql.session.timeZone = UTC
      Given statement with error INVALID_CONF_VALUE.TIME_ZONE
        """
        SET TIME ZONE 'ROC'
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone |
        | UTC  |

  Rule: Leading whitespace before time-only T prefix is rejected

    Scenario: Time-only T prefix requires T at byte 0 without leading whitespace
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT
          try_to_timestamp('T12:34:56') IS NOT NULL AS bare_t_valid,
          try_to_timestamp(' T12:34:56 ') IS NULL AS padded_t_invalid,
          try_to_timestamp(' 12:34:56 ') IS NOT NULL AS padded_clock_valid
        """
      Then query result
        | bare_t_valid | padded_t_invalid | padded_clock_valid |
        | true         | true             | true               |

  Rule: Empty scalar subquery inside non-null arithmetic projection produces nullable schema and NULL values

    Scenario: Non-null column plus zero-row scalar subquery has nullable schema
      When query
        """
        SELECT
          o.id AS id,
          o.id + (SELECT i.id FROM range(0) AS i) AS shifted
        FROM range(1, 3) AS o
        ORDER BY id
        """
      Then query result ordered
        | id | shifted |
        | 1  | NULL    |
        | 2  | NULL    |
      Then query schema
        """
        root
         |-- id: long (nullable = false)
         |-- shifted: long (nullable = true)
        """
