# SPDX-License-Identifier: Apache-2.0

Feature: make_timestamp_ntz and try_make_timestamp_ntz functions

  Rule: Basic timestamp creation with 6 arguments

    Scenario Outline: Six arguments: <case>
      When query
        """
        SELECT make_timestamp_ntz(<args>) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                                           | args                            | result                     |
        | create timestamp from date and time components | 2014, 12, 28, 6, 30, 45.887     | 2014-12-28 06:30:45.887    |
        | create timestamp at midnight                   | 2023, 12, 31, 0, 0, 0.0         | 2023-12-31 00:00:00        |
        | create timestamp near end of valid range       | 9999, 12, 31, 23, 58, 59.999999 | 9999-12-31 23:58:59.999999 |
        | sec=60 adds one minute                         | 2024, 6, 15, 14, 30, 60.0       | 2024-06-15 14:31:00        |

  Rule: Timestamp creation with date and time arguments

    Scenario Outline: Date and time: <case>
      When query
        """
        SELECT make_timestamp_ntz(DATE <date>, TIME <time>) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                                             | date         | time              | result                     |
        | combine date and time                            | '2024-03-15' | '14:30:00'        | 2024-03-15 14:30:00        |
        | combine date and time with microsecond precision | '2024-01-01' | '12:34:56.123456' | 2024-01-01 12:34:56.123456 |

  Rule: try_make_timestamp_ntz with valid inputs

    Scenario: valid 6-argument call
      When query
        """
        SELECT try_make_timestamp_ntz(2024, 2, 14, 15, 45, 30.5) AS result
        """
      Then query result
        | result                |
        | 2024-02-14 15:45:30.5 |

    Scenario: valid date and time combination
      When query
        """
        SELECT try_make_timestamp_ntz(DATE '2024-07-04', TIME '18:00:00') AS result
        """
      Then query result
        | result              |
        | 2024-07-04 18:00:00 |

  Rule: try_make_timestamp_ntz with invalid inputs returns NULL

    Scenario Outline: Invalid component: <case>
      When query
        """
        SELECT try_make_timestamp_ntz(<args>) AS result
        """
      Then query result
        | result |
        | NULL   |

      Examples:
        | case           | args                   |
        | invalid month  | 2024, 13, 1, 0, 0, 0.0 |
        | invalid day    | 2024, 2, 30, 0, 0, 0.0 |
        | invalid hour   | 2024, 1, 1, 24, 0, 0.0 |
        | invalid minute | 2024, 1, 1, 0, 60, 0.0 |
        | invalid second | 2024, 1, 1, 0, 0, 61.0 |

  Rule: NULL handling

    Scenario: make_timestamp_ntz with null date
      When query
        """
        SELECT make_timestamp_ntz(CAST(NULL AS DATE), TIME '10:00:00') AS result
        """
      Then query result
        | result |
        | NULL   |

    Scenario: try_make_timestamp_ntz with null year
      When query
        """
        SELECT try_make_timestamp_ntz(CAST(NULL AS INT), 1, 1, 0, 0, 0.0) AS result
        """
      Then query result
        | result |
        | NULL   |

  Rule: Multiple rows with mixed valid and invalid inputs

    Scenario: try_make_timestamp_ntz on array of inputs
      When query
        """
        SELECT
          year,
          try_make_timestamp_ntz(year, month, day, hour, min, sec) AS result
        FROM VALUES
          (2024, 1, 1, 0, 0, 0.0),
          (2024, 13, 1, 0, 0, 0.0),
          (2024, 6, 15, 12, 30, 45.5)
        AS t(year, month, day, hour, min, sec)
        ORDER BY year, month, day
        """
      Then query result ordered
        | year | result                |
        | 2024 | 2024-01-01 00:00:00   |
        | 2024 | 2024-06-15 12:30:45.5 |
        | 2024 | NULL                  |

  Rule: Per-element NULL propagation with 6 arguments over columns

    Scenario: try_make_timestamp_ntz null second only, rest valid, returns NULL not a valid timestamp
      When query
        """
        SELECT try_make_timestamp_ntz(year, month, day, hour, min, sec) AS result
        FROM VALUES
          (2020, 1, 1, 0, 0, CAST(0.0 AS DOUBLE)),
          (2020, 1, 1, 0, 0, CAST(NULL AS DOUBLE))
        AS t(year, month, day, hour, min, sec)
        ORDER BY sec NULLS LAST
        """
      Then query result ordered
        | result              |
        | 2020-01-01 00:00:00 |
        | NULL                |

    Scenario: make_timestamp_ntz null second only over columns returns NULL without error
      When query
        """
        SELECT make_timestamp_ntz(year, month, day, hour, min, sec) AS result
        FROM VALUES
          (2020, 1, 1, 0, 0, CAST(0.0 AS DOUBLE)),
          (2020, 1, 1, 0, 0, CAST(NULL AS DOUBLE))
        AS t(year, month, day, hour, min, sec)
        ORDER BY sec NULLS LAST
        """
      Then query result ordered
        | result              |
        | 2020-01-01 00:00:00 |
        | NULL                |

    Scenario: make_timestamp_ntz null year over columns returns NULL without error
      When query
        """
        SELECT make_timestamp_ntz(year, 1, 1, 0, 0, 0.0) AS result
        FROM VALUES (2020), (CAST(NULL AS INT))
        AS t(year)
        ORDER BY year NULLS LAST
        """
      Then query result ordered
        | result              |
        | 2020-01-01 00:00:00 |
        | NULL                |

    Scenario: try_make_timestamp_ntz any null component over columns returns NULL
      When query
        """
        SELECT try_make_timestamp_ntz(year, month, day, hour, min, sec) AS result
        FROM VALUES
          (CAST(NULL AS INT), 1, 1, 0, 0, 0.0),
          (2020, CAST(NULL AS INT), 1, 0, 0, 0.0),
          (2020, 1, CAST(NULL AS INT), 0, 0, 0.0),
          (2020, 1, 1, CAST(NULL AS INT), 0, 0.0),
          (2020, 1, 1, 0, CAST(NULL AS INT), 0.0),
          (2020, 1, 1, 0, 0, CAST(NULL AS DOUBLE)),
          (2020, 1, 1, 0, 0, 0.0)
        AS t(year, month, day, hour, min, sec)
        ORDER BY year NULLS FIRST, month NULLS FIRST, day NULLS FIRST, hour NULLS FIRST, min NULLS FIRST, sec NULLS FIRST
        """
      Then query result ordered
        | result              |
        | NULL                |
        | NULL                |
        | NULL                |
        | NULL                |
        | NULL                |
        | NULL                |
        | 2020-01-01 00:00:00 |

  @function(nullability)
  Rule: Output schema

    Scenario: non-null components yield a timestamp
      When query
        """
        SELECT make_timestamp(2024, 1, 15, 10, 0, 0) AS result
        """
      Then query schema
        """
        root
         |-- result: timestamp (nullable = false)
        """

    Scenario: non-null component columns yield a timestamp
      When query
        """
        SELECT make_timestamp(2024, 1, 15, 10, 0, CAST(id AS INT)) AS result FROM range(3)
        """
      Then query schema
        """
        root
         |-- result: timestamp (nullable = false)
        """

    Scenario: a nullable component column stays nullable
      When query
        """
        SELECT make_timestamp(2024, 1, 15, 10, 0, c) AS result FROM VALUES (CAST(0 AS INT)), (CAST(NULL AS INT)) AS t(c)
        """
      Then query schema
        """
        root
         |-- result: timestamp (nullable = true)
        """

  Rule: ImplicitCastInputTypes coercion, fractional rollover, invalid TZ, and timestampType = TIMESTAMP_NTZ

    @spark-4.1
    Scenario: Constructors coerce String, Float, and Decimal inputs and roll over 59.9999999 seconds in make_timestamp
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.session.timeZone = America/Los_Angeles
      When query
        """
        SELECT
          make_date('2024', 2.0, 29BD) AS md_leap,
          CAST(make_timestamp(2024, 1, 15, 10, 59, 59.9999999BD) AS STRING) AS mts_rollover,
          unix_seconds(make_timestamp(2024, 7, 15, 12, 0, 0, '+05:30:45')) AS mts_submin_tz,
          unix_seconds(make_timestamp_ltz(2024, 7, 15, 12, 0, 0, 'SystemV/PST8PDT')) AS mltz_sysv,
          CAST(make_timestamp_ntz(DATE '2024-07-15', TIME '14:30:00.123456') AS STRING) AS mntz_dt,
          make_time('14', 30, 45.1234564BD) AS mtime_half_up,
          CAST(make_interval(1, 2, 3, 4, 5, 6, 7.5) AS STRING) AS miv,
          make_dt_interval(1, 2, 3, 4.5) AS mdt,
          make_ym_interval(2, 3) AS mym
        """
      Then query result
        | md_leap    | mts_rollover        | mts_submin_tz | mltz_sysv  | mntz_dt                    | mtime_half_up   | miv                                                    | mdt                                   | mym                          |
        | 2024-02-29 | 2024-01-15 11:00:00 | 1721024955    | 1721070000 | 2024-07-15 14:30:00.123456 | 14:30:45.123456 | 1 years 2 months 25 days 5 hours 6 minutes 7.5 seconds | INTERVAL '1 02:03:04.5' DAY TO SECOND | INTERVAL '2-3' YEAR TO MONTH |

    Scenario: Invalid timezone always raises INVALID_TIMEZONE even in try_make_timestamp and try_make_timestamp_ltz
      When query
        """
        SELECT try_make_timestamp(2024, 1, 15, 10, 0, 0, 'Not/AZone')
        """
      Then query error (?i)INVALID_TIMEZONE

    Scenario: ANSI argument coercion in try_make_timestamp raises CAST_INVALID_INPUT on non-numeric string under ANSI = true
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT try_make_timestamp('not-an-int', 1, 15, 10, 0, 0)
        """
      Then query error (?i)(CAST_INVALID_INPUT|Cannot cast string)

    Scenario: Out-of-range calendar fields return NULL in try_make_timestamp* under ANSI = true
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT
          try_make_timestamp(2023, 2, 29, 10, 0, 0) AS non_leap_feb29,
          try_make_timestamp_ntz(2024, 13, 1, 0, 0, 0) AS month_13
        """
      Then query result
        | non_leap_feb29 | month_13 |
        | NULL           | NULL     |

    @spark-4.1
    Scenario: Under timestampType = TIMESTAMP_NTZ, 2/3-arg make_timestamp returns LTZ while 6/7-arg returns NTZ
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.timestampType = TIMESTAMP_NTZ
      When query
        """
        SELECT
          make_timestamp(DATE '2024-01-15', TIME '10:00:00') AS m2_ltz,
          make_timestamp(DATE '2024-01-15', TIME '10:00:00', 'UTC') AS m3_ltz,
          make_timestamp(2024, 1, 15, 10, 0, 0) AS m6_ntz,
          make_timestamp_ntz(DATE '2024-01-15', TIME '10:00:00') AS m2_ntz,
          make_time(10, 0, 0) AS mt
        """
      Then query schema
        """
        root
         |-- m2_ltz: timestamp (nullable = false)
         |-- m3_ltz: timestamp (nullable = false)
         |-- m6_ntz: timestamp_ntz (nullable = false)
         |-- m2_ntz: timestamp_ntz (nullable = true)
         |-- mt: time(6) (nullable = true)
        """

    Scenario: make_date, make_timestamp, make_timestamp_ltz, make_timestamp_ntz, and try_make_timestamp* support BCE, year 0000, and 5/6-digit years
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT
          CAST(make_date(0, 1, 1) AS STRING) AS md_y0,
          CAST(make_date(-44, 3, 15) AS STRING) AS md_bce,
          CAST(make_date(10000, 7, 4) AS STRING) AS md_10k,
          CAST(make_date(200000, 12, 31) AS STRING) AS md_200k,
          CAST(make_timestamp(0, 2, 29, 12, 30, 45.5) AS STRING) AS mts_y0,
          CAST(make_timestamp(-44, 3, 15, 9, 0, 0) AS STRING) AS mts_bce,
          CAST(make_timestamp(20000, 1, 1, 0, 0, 0) AS STRING) AS mts_20k,
          CAST(make_timestamp_ltz(-44, 3, 15, 9, 0, 0) AS STRING) AS mltz_bce,
          CAST(make_timestamp_ntz(20000, 1, 1, 0, 0, 0) AS STRING) AS mntz_20k,
          CAST(try_make_timestamp(-100, 6, 15, 12, 0, 0) AS STRING) AS tmts_bce,
          CAST(try_make_timestamp_ntz(-100, 6, 15, 12, 0, 0) AS STRING) AS tmntz_bce
        """
      Then query result
        | md_y0      | md_bce      | md_10k       | md_200k        | mts_y0                | mts_bce              | mts_20k               | mltz_bce             | mntz_20k              | tmts_bce             | tmntz_bce            |
        | 0000-01-01 | -0044-03-15 | +10000-07-04 | +200000-12-31  | 0000-02-29 12:30:45.5 | -0044-03-15 09:00:00 | +20000-01-01 00:00:00 | -0044-03-15 09:00:00 | +20000-01-01 00:00:00 | -0100-06-15 12:00:00 | -0100-06-15 12:00:00 |

    Scenario: make_timestamp validates SecondOfMinute before Year through MinuteOfHour
      When query
        """
        SELECT make_timestamp(2024, 13, 40, 25, 99, 61)
        """
      Then query error SecondOfMinute
