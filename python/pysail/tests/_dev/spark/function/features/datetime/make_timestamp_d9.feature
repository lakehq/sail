# SPDX-License-Identifier: Apache-2.0

Feature: Temporal constructors (make_date, make_timestamp*, try_make_timestamp*, make_time, make_interval*) and D9 contracts
  Validates Milestone M5 constructor semantics, ImplicitCastInputTypes ANSI-governed
  integer/decimal argument coercion, Decimal(16, 6) vs Decimal(18, 6) fractional seconds
  and 59.9999999 minute rollover, invalid timezone rejection in try_make_timestamp*,
  spark.sql.timestampType = TIMESTAMP_NTZ behavior, and exact schema nullability.

  Rule: make_date, make_timestamp*, try_make_timestamp*, make_time, and make_interval* with ImplicitCastInputTypes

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
        | md_leap    | mts_rollover        | mts_submin_tz | mltz_sysv  | mntz_dt                    | mtime_half_up   | miv                                            | mdt                                    | mym                           |
        | 2024-02-29 | 2024-01-15 11:00:00 | 1721024955    | 1721070000 | 2024-07-15 14:30:00.123456 | 14:30:45.123456 | 1 years 2 months 25 days 5 hours 6 minutes 7.5 seconds | INTERVAL '1 02:03:04.5' DAY TO SECOND | INTERVAL '2-3' YEAR TO MONTH |

    @spark-4.1
    Scenario: 59.9999999 seconds rounds to 60.000000 and raises DATETIME_FIELD_OUT_OF_BOUNDS in make_time
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT make_time(10, 59, 59.9999999BD)
        """
      Then query error (?i)(DATETIME_FIELD_OUT_OF_BOUNDS|SecondOfMinute|60)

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
      Then query error (?i)CAST_INVALID_INPUT

    Scenario: Out-of-range calendar fields return NULL in try_make_timestamp* under ANSI = true
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT
          try_make_timestamp(2023, 2, 29, 10, 0, 0) AS non_leap_feb29,
          try_make_timestamp_ntz(2024, 13, 1, 0, 0, 0) AS month_13,
          try_make_interval(2147483647, 1, 0, 0, 0, 0, 0) AS iv_ovf
        """
      Then query result
        | non_leap_feb29 | month_13 | iv_ovf |
        | NULL           | NULL     | NULL   |

  Rule: timestampType = TIMESTAMP_NTZ behavior and exact D9 #5 schema nullability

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

    @sail-only
    Scenario: D3 skips invalid timezone validation on rows where a component argument is NULL
      When query
        """
        SELECT
          make_timestamp_ltz(CASE WHEN id = 0 THEN CAST(NULL AS INT) ELSE 2024 END, 1, 15, 10, 0, 0, 'Not/AZone') AS r
        FROM range(1)
        """
      Then query result
        | r    |
        | NULL |
