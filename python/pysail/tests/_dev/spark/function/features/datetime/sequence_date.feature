# SPDX-License-Identifier: Apache-2.0

Feature: sequence() over DATE returns expected arrays

    Scenario Outline: sequence over DATE: <case>
      When query
        """
        SELECT sequence(<args>) AS seq
        """
      Then query result ordered
        | seq   |
        | <seq> |

      Examples:
        | case                                                       | args                                                  | seq                                                          |
        | sequence(date, date) uses default step of 1 day            | date '2024-01-01', date '2024-01-05'                  | [2024-01-01, 2024-01-02, 2024-01-03, 2024-01-04, 2024-01-05] |
        | sequence(date, date, interval days) uses the provided step | date '2024-01-01', date '2024-01-10', interval 2 days | [2024-01-01, 2024-01-03, 2024-01-05, 2024-01-07, 2024-01-09] |

    Scenario: temporal sequence chooses descending default steps
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT
          CAST(sequence(
            DATE '2018-01-03',
            DATE '2018-01-01'
          ) AS STRING) AS dates,
          CAST(sequence(
            TIMESTAMP '2018-01-03 00:00:00',
            TIMESTAMP '2018-01-01 00:00:00'
          ) AS STRING) AS timestamps,
          typeof(sequence(
            TIMESTAMP_NTZ '2018-01-03 00:00:00',
            TIMESTAMP_NTZ '2018-01-01 00:00:00'
          )) AS ntz_type
        """
      Then query result
        | dates                                | timestamps                                                           | ntz_type             |
        | [2018-01-03, 2018-01-02, 2018-01-01] | [2018-01-03 00:00:00, 2018-01-02 00:00:00, 2018-01-01 00:00:00] | array<timestamp_ntz> |

    Scenario: sequence anchors calendar interval multiplication at start
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT
          CAST(sequence(
            DATE '2018-01-31',
            DATE '2018-04-30',
            INTERVAL 1 MONTH
          ) AS STRING) AS month_end,
          CAST(sequence(
            DATE '2018-01-31',
            DATE '2018-04-30',
            make_interval(0, 1, 0, -1)
          ) AS STRING) AS mixed_sign,
          CAST(sequence(
            TIMESTAMP '2018-01-01 00:00:00',
            TIMESTAMP '2018-03-01 00:04:06',
            make_interval(0, 1, 0, 0, 0, 2, 3)
          ) AS STRING) AS composite
        """
      Then query result
        | month_end                                        | mixed_sign                                       | composite                                                             |
        | [2018-01-31, 2018-02-28, 2018-03-31, 2018-04-30] | [2018-01-31, 2018-02-27, 2018-03-29, 2018-04-27] | [2018-01-01 00:00:00, 2018-02-01 00:02:03, 2018-03-01 00:04:06] |

    Scenario: timestamp sequence supports microseconds and equal zero steps
      When query
        """
        SELECT
          CAST(sequence(
            TIMESTAMP_NTZ '2018-01-01 00:00:00.000000',
            TIMESTAMP_NTZ '2018-01-01 00:00:00.000002',
            INTERVAL 1 MICROSECOND
          ) AS STRING) AS micros,
          CAST(sequence(
            TIMESTAMP_NTZ '2018-01-01 00:00:00',
            TIMESTAMP_NTZ '2018-01-01 00:00:00',
            INTERVAL 0 MICROSECONDS
          ) AS STRING) AS zero_equal
        """
      Then query result
        | micros                                                                                      | zero_equal            |
        | [2018-01-01 00:00:00, 2018-01-01 00:00:00.000001, 2018-01-01 00:00:00.000002] | [2018-01-01 00:00:00] |

    Scenario: timestamp sequence propagates null column inputs
      When query
        """
        SELECT id, CAST(sequence(lo, hi, stride) AS STRING) AS result
        FROM VALUES
          (1, TIMESTAMP_NTZ '2018-01-01 00:00:00', TIMESTAMP_NTZ '2018-01-02 00:00:00', INTERVAL 12 HOURS),
          (2, CAST(NULL AS TIMESTAMP_NTZ), TIMESTAMP_NTZ '2018-01-02 00:00:00', INTERVAL 12 HOURS),
          (3, TIMESTAMP_NTZ '2018-01-01 00:00:00', CAST(NULL AS TIMESTAMP_NTZ), INTERVAL 12 HOURS),
          (4, TIMESTAMP_NTZ '2018-01-01 00:00:00', TIMESTAMP_NTZ '2018-01-02 00:00:00', CAST(NULL AS INTERVAL DAY TO SECOND))
          AS t(id, lo, hi, stride)
        ORDER BY id
        """
      Then query result ordered
        | id | result                                                               |
        | 1  | [2018-01-01 00:00:00, 2018-01-01 12:00:00, 2018-01-02 00:00:00] |
        | 2  | NULL                                                                 |
        | 3  | NULL                                                                 |
        | 4  | NULL                                                                 |

    Scenario: sequence widening uses Spark temporal cast semantics
      Given config spark.sql.session.timeZone = America/Los_Angeles
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT
          CAST(sequence(
            TIMESTAMP_NTZ '2021-11-07 01:00:00',
            TIMESTAMP '2021-11-07 02:00:00',
            INTERVAL 30 MINUTES
          ) AS STRING) AS mixed_timestamp_types,
          CAST(sequence(
            TIMESTAMP '2021-11-07 00:30:00',
            '2021-11-07 01:30:00',
            INTERVAL 30 MINUTES
          ) AS STRING) AS string_stop
        """
      Then query result
        | mixed_timestamp_types                                                                                                                 | string_stop                                                          |
        | [2021-11-07 01:00:00, 2021-11-07 01:30:00, 2021-11-07 01:00:00, 2021-11-07 01:30:00, 2021-11-07 02:00:00] | [2021-11-07 00:30:00, 2021-11-07 01:00:00, 2021-11-07 01:30:00] |

    Scenario: mixed timestamp sequence coercion supports a fixed-offset session zone
      Given config spark.sql.session.timeZone = +0130
      When query
        """
        SELECT transform(
          sequence(
            TIMESTAMP_NTZ '1970-01-01 00:00:00',
            TIMESTAMP '1970-01-01 02:00:00',
            INTERVAL 1 HOUR
          ),
          value -> unix_micros(value)
        ) AS result
        """
      Then query result
        | result                                      |
        | [-5400000000, -1800000000, 1800000000]      |

    Scenario: mixed timestamp sequence coercion accepts the minimum long literal
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT transform(
          sequence(
            CAST(timestamp_micros(-9223372036854775808L) AS TIMESTAMP_NTZ),
            timestamp_micros(-9223371864054775808L),
            INTERVAL 1 DAY
          ),
          value -> unix_micros(value)
        ) AS result
        """
      Then query result
        | result                                                             |
        | [-9223372036854775808, -9223371950454775808, -9223371864054775808] |

    Scenario: mixed timestamp sequence coercion preserves the full microsecond range
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT transform(
          sequence(
            CAST(timestamp_micros(CAST(-9223372036854775808 AS BIGINT)) AS TIMESTAMP_NTZ),
            timestamp_micros(-9223371864054775808L),
            INTERVAL 1 DAY
          ),
          value -> unix_micros(value)
        ) AS result
        """
      Then query result
        | result                                                             |
        | [-9223372036854775808, -9223371950454775808, -9223371864054775808] |

    Scenario: timestamp_ntz sequence supports Spark's full microsecond domain
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        WITH values AS (
          SELECT sequence(
            CAST(timestamp_micros(CAST(-9223372036854775808 AS BIGINT)) AS TIMESTAMP_NTZ),
            CAST(timestamp_micros(CAST(-9223371864054775808 AS BIGINT)) AS TIMESTAMP_NTZ),
            INTERVAL 1 DAY
          ) AS result
        )
        SELECT
          size(result) = 3
          AND element_at(result, 1) = CAST(
            timestamp_micros(CAST(-9223372036854775808 AS BIGINT)) AS TIMESTAMP_NTZ
          )
          AND element_at(result, 2) = CAST(
            timestamp_micros(CAST(-9223371950454775808 AS BIGINT)) AS TIMESTAMP_NTZ
          )
          AND element_at(result, 3) = CAST(
            timestamp_micros(CAST(-9223371864054775808 AS BIGINT)) AS TIMESTAMP_NTZ
          ) AS exact_values
        FROM values
        """
      Then query result
        | exact_values |
        | true         |

    Scenario: timestamp_ntz sequence values convert to timestamp across Spark's full microsecond domain
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT transform(
          sequence(
            CAST(timestamp_micros(CAST(-9223372036854775808 AS BIGINT)) AS TIMESTAMP_NTZ),
            CAST(timestamp_micros(CAST(-9223371864054775808 AS BIGINT)) AS TIMESTAMP_NTZ),
            INTERVAL 1 DAY
          ),
          value -> unix_micros(CAST(value AS TIMESTAMP))
        ) AS result
        """
      Then query result
        | result                                                             |
        | [-9223372036854775808, -9223371950454775808, -9223371864054775808] |

    Scenario Outline: timestamp sequence supports Spark's full microsecond domain in a fixed zero-offset zone
      Given config spark.sql.session.timeZone = <timezone>
      When query
        """
        SELECT transform(
          sequence(
            timestamp_micros(9000000000000000000),
            timestamp_micros(9000000172800000000),
            INTERVAL 1 DAY
          ),
          value -> unix_micros(value)
        ) AS result
        """
      Then query result
        | result                                                          |
        | [9000000000000000000, 9000000086400000000, 9000000172800000000] |

      Examples:
        | timezone  |
        | UTC       |
        | +00       |
        | +00:00    |
        | UTC+00:00 |
        | Z         |
        | UT        |
        | GMT       |
        | Etc/UTC   |
        | Etc/GMT   |
        | Greenwich |
        | Universal |
        | UCT       |

    Scenario Outline: date sequence supports Spark dates outside Chrono's range in a fixed zero-offset zone
      Given config spark.sql.session.timeZone = <timezone>
      When query
        """
        SELECT transform(
          sequence(
            date_from_unix_date(100000000),
            date_from_unix_date(100000061),
            INTERVAL 1 MONTH
          ),
          value -> unix_date(value)
        ) AS result
        """
      Then query result
        | result                            |
        | [100000000, 100000030, 100000061] |

      Examples:
        | timezone |
        | UTC      |
        | -00:00   |
        | Zulu     |

    Scenario Outline: date sequence distinguishes non-zero and DST zones (<timezone>)
      Given config spark.sql.session.timeZone = <timezone>
      When query
        """
        SELECT CAST(sequence(
          TIMESTAMP '2024-03-31 00:30:00',
          TIMESTAMP '2024-03-31 02:30:00',
          INTERVAL 1 HOUR
        ) AS STRING) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | timezone      | result                                                        |
        | +01:00        | [2024-03-31 00:30:00, 2024-03-31 01:30:00, 2024-03-31 02:30:00] |
        | Europe/London | [2024-03-31 00:30:00, 2024-03-31 02:30:00]                    |

    Scenario: ANSI temporal sequence coercion trims Spark control whitespace
      Given config spark.sql.session.timeZone = UTC
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT
          CAST(sequence(
            DATE '2024-01-01',
            concat(chr(9), '2024-01-03', chr(10)),
            INTERVAL 1 DAY
          ) AS STRING) AS dates,
          CAST(sequence(
            TIMESTAMP_NTZ '2024-01-01 00:00:00',
            concat(chr(9), '2024-01-01 00:00:02', chr(10)),
            INTERVAL 1 SECOND
          ) AS STRING) AS timestamps
        """
      Then query result
        | dates                                | timestamps                                                        |
        | [2024-01-01, 2024-01-02, 2024-01-03] | [2024-01-01 00:00:00, 2024-01-01 00:00:01, 2024-01-01 00:00:02] |

    Scenario: ANSI temporal sequence coercion accepts a leading positive year sign
      Given config spark.sql.session.timeZone = UTC
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT
          CAST(sequence(
            DATE '1970-01-01',
            '+1970-01-03',
            INTERVAL 1 DAY
          ) AS STRING) AS dates,
          CAST(sequence(
            TIMESTAMP_NTZ '1970-01-01 00:00:00',
            '+1970-01-03 00:00:00',
            INTERVAL 1 DAY
          ) AS STRING) AS timestamps
        """
      Then query result
        | dates                                | timestamps                                                     |
        | [1970-01-01, 1970-01-02, 1970-01-03] | [1970-01-01 00:00:00, 1970-01-02 00:00:00, 1970-01-03 00:00:00] |

    @sail-bug
    Scenario: ANSI temporal sequence coercion recognizes literal special datetime values
      Given config spark.sql.session.timeZone = UTC
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT
          CAST(sequence(DATE '1970-01-01', 'epoch', INTERVAL 1 DAY) AS STRING) AS dates,
          CAST(sequence(
            TIMESTAMP_NTZ '1970-01-01 00:00:00',
            'epoch',
            INTERVAL 1 DAY
          ) AS STRING) AS timestamps
        """
      Then query result
        | dates        | timestamps            |
        | [1970-01-01] | [1970-01-01 00:00:00] |

    @sail-bug
    Scenario: ANSI temporal sequence coercion recognizes foldable special datetime expressions
      Given config spark.sql.session.timeZone = UTC
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT
          CAST(sequence(
            DATE '1970-01-01',
            concat('ep', 'och'),
            INTERVAL 1 DAY
          ) AS STRING) AS dates,
          CAST(sequence(
            TIMESTAMP_NTZ '1970-01-01 00:00:00',
            concat('ep', 'och'),
            INTERVAL 1 DAY
          ) AS STRING) AS timestamps
        """
      Then query result
        | dates        | timestamps            |
        | [1970-01-01] | [1970-01-01 00:00:00] |

    Scenario: ANSI temporal sequence coercion rejects non-foldable special datetime values
      Given config spark.sql.session.timeZone = UTC
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT sequence(DATE '1970-01-01', stop, INTERVAL 1 DAY)
        FROM VALUES ('epoch') AS t(stop)
        """
      Then query error CAST_INVALID_INPUT

    Scenario Outline: malformed DATE casts escape values like Spark
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT CAST(<value> AS DATE)
        """
      Then query error \[CAST_INVALID_INPUT\] The value '<escaped_value>' of the type "STRING" cannot be cast to "DATE"

      Examples:
        | value                     | escaped_value |
        | concat('a', chr(39), 'b') | a\\\\'b         |
        | concat('a', chr(92), 'b') | a\\\\\\\\b        |

    Scenario: timestamp sequence crosses daylight-saving transitions
      Given config spark.sql.session.timeZone = Europe/Prague
      When query
        """
        SELECT
          CAST(sequence(
            TIMESTAMP '2018-03-25 01:30:00',
            TIMESTAMP '2018-03-25 03:30:00',
            INTERVAL 30 MINUTES
          ) AS STRING) AS spring,
          CAST(sequence(
            TIMESTAMP '2018-10-28 01:30:00',
            TIMESTAMP '2018-10-28 03:30:00',
            INTERVAL 30 MINUTES
          ) AS STRING) AS autumn
        """
      Then query result
        | spring                                                          | autumn                                                                                                                                                              |
        | [2018-03-25 01:30:00, 2018-03-25 03:00:00, 2018-03-25 03:30:00] | [2018-10-28 01:30:00, 2018-10-28 02:00:00, 2018-10-28 02:30:00, 2018-10-28 02:00:00, 2018-10-28 02:30:00, 2018-10-28 03:00:00, 2018-10-28 03:30:00] |

    Scenario Outline: date sequence applies mixed day-hour intervals in the session timezone
      Given config spark.sql.session.timeZone = <zone>
      When query
        """
        SELECT CAST(sequence(
          DATE '2022-03-09',
          DATE '2022-03-15',
          make_interval(0, 0, 0, 4, 23)
        ) AS STRING) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | zone                | result                   |
        | America/Los_Angeles | [2022-03-09, 2022-03-14] |
        | UTC                 | [2022-03-09, 2022-03-13] |
        | EST                 | [2022-03-09, 2022-03-13] |
        | MST                 | [2022-03-09, 2022-03-13] |
        | +0130               | [2022-03-09, 2022-03-13] |
        | Z                   | [2022-03-09, 2022-03-13] |
        | PST                 | [2022-03-09, 2022-03-14] |
        | UT                  | [2022-03-09, 2022-03-13] |

    Scenario Outline: date sequence applies mixed day-hour intervals with Spark timezone ID <zone>
      Given config spark.sql.session.timeZone = <zone>
      When query
        """
        SELECT CAST(sequence(
          DATE '2022-03-09',
          DATE '2022-03-15',
          make_interval(0, 0, 0, 4, 23)
        ) AS STRING) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | zone     | result                   |
        | +1:00    | [2022-03-09, 2022-03-13] |
        | UTC+8    | [2022-03-09, 2022-03-13] |
        | GMT+8:30 | [2022-03-09, 2022-03-13] |
        | +8       | [2022-03-09, 2022-03-13] |

    Scenario Outline: date sequence applies mixed day-hour intervals with offset with seconds <zone>
      Given config spark.sql.session.timeZone = <zone>
      When query
        """
        SELECT CAST(sequence(
          DATE '2022-03-09',
          DATE '2022-03-15',
          make_interval(0, 0, 0, 4, 23)
        ) AS STRING) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | zone      | result                   |
        | +01:02:03 | [2022-03-09, 2022-03-13] |

    Scenario: timestamp sequence steps month-end local calendar in offset with seconds (+01:02:03)
      Given config spark.sql.session.timeZone = +01:02:03
      When query
        """
        SELECT CAST(sequence(
          timestamp_seconds(1706657277),
          timestamp_seconds(1711841277),
          INTERVAL 1 MONTH
        ) AS STRING) AS result
        """
      Then query result
        | result                                                            |
        | [2024-01-31 00:30:00, 2024-02-29 00:30:00, 2024-03-31 00:30:00] |

    Scenario Outline: date sequence steps across SystemV DST transition in <zone>
      Given config spark.sql.session.timeZone = <zone>
      When query
        """
        SELECT CAST(sequence(
          DATE '2024-04-24',
          DATE '2024-04-30',
          make_interval(0, 0, 0, 4, 23)
        ) AS STRING) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | zone             | result                   |
        | SystemV/EST5EDT  | [2024-04-24, 2024-04-29] |
        | America/New_York | [2024-04-24, 2024-04-28] |
        | UTC              | [2024-04-24, 2024-04-28] |

    Scenario: temporal sequence uses Spark's microsecond-exclusive boundary
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT
          CAST(sequence(
            DATE '2024-01-02',
            DATE '2024-01-01',
            INTERVAL '-1 00:00:00.000001' DAY TO SECOND
          ) AS STRING) AS dates,
          CAST(sequence(
            TIMESTAMP_NTZ '2024-01-02 00:00:00',
            TIMESTAMP_NTZ '2024-01-01 00:00:00',
            INTERVAL '-1 00:00:00.000001' DAY TO SECOND
          ) AS STRING) AS timestamps
        """
      Then query result
        | dates                    | timestamps                                                        |
        | [2024-01-02, 2023-12-31] | [2024-01-02 00:00:00, 2023-12-31 23:59:59.999999] |

    Scenario: sequence wraps calendar interval estimates like Spark
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT CAST(sequence(
          TIMESTAMP '1970-01-01 00:00:00',
          TIMESTAMP '1970-01-01 00:00:00',
          make_interval(0, 69000000, 0, -2100000000)
        ) AS STRING) AS result
        """
      Then query result
        | result                |
        | [1970-01-01 00:00:00] |

    Scenario: sequence wraps scaled calendar interval components like Spark
      When query
        """
        SELECT size(sequence(
          TIMESTAMP_NTZ '1970-01-01 00:00:00',
          TIMESTAMP_NTZ '1970-01-01 00:18:20',
          make_interval(0, 0, 0, 100000, 0, 0, -8639999999)
        )) AS result
        """
      Then query error long overflow

    Scenario: date sequence boundary errors show the original interval
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT sequence(
          DATE '1970-01-01',
          DATE '1970-02-01',
          INTERVAL '-0-1' YEAR TO MONTH
        ) AS result
        """
      Then query error Illegal sequence boundaries: 0 to 2678400000000 by -1

    Scenario Outline: date sequence sub-day errors identify the interval type
      When query
        """
        SELECT sequence(
          DATE '2021-07-01',
          DATE '2021-07-10',
          <step>
        ) AS result
        """
      Then query error sequence step must be an <interval_type> of day granularity if start and end values are dates

      Examples:
        | step                                | interval_type          |
        | make_interval(0, 0, 0, 0, 1)       | interval               |
        | INTERVAL '0-0' YEAR TO MONTH        | interval year to month |
        | INTERVAL '0 03:00:00' DAY TO SECOND | interval day to second |

    Scenario: mixed LTZ and NTZ sequences support timestamps outside the nanosecond range
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT
          CAST(sequence(
            TIMESTAMP_NTZ '1000-01-01 00:00:00',
            TIMESTAMP '1000-01-03 00:00:00',
            INTERVAL 1 DAY
          ) AS STRING) AS ancient,
          CAST(sequence(
            TIMESTAMP_NTZ '2500-01-01 00:00:00',
            TIMESTAMP '2500-01-03 00:00:00',
            INTERVAL 1 DAY
          ) AS STRING) AS future
        """
      Then query result
        | ancient                                                         | future                                                          |
        | [1000-01-01 00:00:00, 1000-01-02 00:00:00, 1000-01-03 00:00:00] | [2500-01-01 00:00:00, 2500-01-02 00:00:00, 2500-01-03 00:00:00] |
