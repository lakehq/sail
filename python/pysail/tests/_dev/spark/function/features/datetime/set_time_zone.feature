# SPDX-License-Identifier: Apache-2.0

Feature: SET TIME ZONE and SET spark.sql.session.timeZone change the session time zone

  # Every expected value was measured on Spark 4.2 over Spark Connect (Java 17), starting from a session pinned to UTC.
  # The zone is restored after each scenario by the `config` step.
  # RESET without a key is covered by the runtime config tests, which use isolated sessions.
  #
  # Only the session time zone is covered. Every other configuration key is outside these statements for now.
  #
  # Known limits, none of them tested here:
  # - A zone that Spark accepts is stored as written. Timestamp functions use the zone it resolves to
  #   (`session_time_zone_id.feature`), except offsets with seconds. The scenarios check `current_timezone()`.
  # - `spark.conf.set` does not validate the zone yet: only these statements reject a zone Spark cannot resolve.
  # - `SET TIME ZONE LOCAL`, and the zone that `RESET` restores, are the zone of the host. Their scenarios check
  #   that the zone set before is gone, not which zone replaces it.
  # - An unquoted offset with a colon (`SET spark.sql.session.timeZone = +08:00`) does not parse yet: `@sail-bug` scenario
  #   in the rule for `SET` on the zone key. With quotes, `SET TIME ZONE '+08:00'` works.
  # - `SET timezone = ...`: Spark stores an unrelated key and leaves the session zone alone.

  Rule: SET TIME ZONE sets the session zone

    Scenario Outline: SET TIME ZONE <value>
      Given config spark.sql.session.timeZone = UTC
      Given statement
        """
        SET TIME ZONE <value>
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone   |
        | <zone> |

      Examples:
        | value                                | zone         |
        | 'Asia/Kolkata'                       | Asia/Kolkata |
        | 'PST'                                | PST          |
        | '+05:30'                             | +05:30       |
        | INTERVAL 1 HOURS                     | +01:00       |
        | INTERVAL '-08:00' HOUR TO MINUTE     | -08:00       |
        | INTERVAL 0 HOURS                     | Z            |
        | INTERVAL 1 HOURS 30 MINUTES          | +01:30       |
        | INTERVAL 1 HOURS 30 SECONDS          | +01:00:30    |

    Scenario: SET TIME ZONE returns the key and the value
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SET TIME ZONE 'Asia/Kolkata'
        """
      Then query result
        | key                        | value        |
        | spark.sql.session.timeZone | Asia/Kolkata |

    Scenario: SET TIME ZONE moves the instant of a timestamp literal
      Given config spark.sql.session.timeZone = UTC
      Given statement
        """
        SET TIME ZONE 'Asia/Kolkata'
        """
      When query
        """
        SELECT unix_seconds(TIMESTAMP'2024-01-15 12:34:56') AS result
        """
      Then query result
        | result     |
        | 1705302296 |

    # The message names the part of the interval that Spark checks first: months, then days, then hours, then seconds.
    @spark-4
    Scenario Outline: SET TIME ZONE rejects the interval <value> and keeps the session zone
      Given config spark.sql.session.timeZone = UTC
      Given statement with error INVALID_INTERVAL_FORMAT.TIMEZONE_INTERVAL_OUT_OF_RANGE\] Error parsing '<input>' to interval
        """
        SET TIME ZONE <value>
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone |
        | UTC  |

      Examples:
        | value                                              | input      |
        | INTERVAL 1 MONTHS                                  | 1          |
        | INTERVAL 3 MONTHS                                  | 3          |
        | INTERVAL 1 YEAR                                    | 12         |
        | INTERVAL '1-2' YEAR TO MONTH                       | 14         |
        | INTERVAL '1-0' YEAR TO MONTH                       | 12         |
        | INTERVAL 1 MONTHS 1 DAYS                           | 1          |
        | INTERVAL 0 MONTHS 1 DAYS                           | 1          |
        | INTERVAL 1 DAYS                                    | 1          |
        | INTERVAL 2 DAYS                                    | 2          |
        | INTERVAL 1 DAYS -24 HOURS                          | 1          |
        | INTERVAL 1 DAYS -13 HOURS                          | 1          |
        | INTERVAL 1 DAY -24 HOURS                           | 1          |
        | INTERVAL 1 DAY 19 HOURS                            | 1          |
        | INTERVAL 1 WEEKS -168 HOURS                        | 7          |
        | INTERVAL 5 DAYS -1 DAYS                            | 4          |
        | INTERVAL -106751991 DAYS -14454775808 MICROSECONDS | -106751991 |
        | INTERVAL '25:00' HOUR TO MINUTE                    | 1          |
        | INTERVAL '1 00:00' DAY TO MINUTE                   | 1          |
        | INTERVAL '2 03:00' DAY TO MINUTE                   | 2          |
        | INTERVAL 19 HOURS                                  | 19         |
        | INTERVAL -19 HOURS                                 | 19         |
        | INTERVAL '19:00' HOUR TO MINUTE                    | 19         |
        | INTERVAL '-19:00' HOUR TO MINUTE                   | 19         |
        | INTERVAL 18 HOURS 1 SECONDS                        | 18         |
        | INTERVAL '18:00:01' HOUR TO SECOND                 | 18         |
        | INTERVAL 1 SECONDS 500 MILLISECONDS                | 1          |
        | INTERVAL -1500 MILLISECONDS                        | -1         |
        | INTERVAL 0 SECONDS 1 MICROSECONDS                  | 0          |
        | INTERVAL 1 HOURS 0.5 SECONDS                       | 3600       |
        | INTERVAL 1 YEAR -12 MONTHS 30 HOURS                | 30         |
        | INTERVAL 1 YEAR -12 MONTHS 24 HOURS                | 24         |
        | INTERVAL 1 YEAR -12 MONTHS 2 DAYS                  | 2          |
        | INTERVAL 1 YEAR -12 MONTHS 1 DAYS -24 HOURS        | 1          |
        | INTERVAL 1 MONTHS -1 MONTHS 0.5 SECONDS            | 0          |

    Scenario Outline: SET TIME ZONE accepts the interval <value> with its sign and boundaries
      Given config spark.sql.session.timeZone = UTC
      Given statement
        """
        SET TIME ZONE <value>
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone   |
        | <zone> |

      Examples:
        | value                        | zone      |
        | INTERVAL 18 HOURS            | +18:00    |
        | INTERVAL -18 HOURS           | -18:00    |
        | INTERVAL -8 HOURS            | -08:00    |
        | INTERVAL -30 MINUTES         | -00:30    |
        | INTERVAL -1 HOURS 30 SECONDS | -00:59:30 |
        | INTERVAL '1' HOUR            | +01:00    |
        | INTERVAL 1 YEAR -12 MONTHS   | Z         |
        | INTERVAL '0-0' YEAR TO MONTH | Z         |
        | INTERVAL 1 DAYS -1 DAYS      | Z         |
        | INTERVAL 1 WEEKS -7 DAYS     | Z         |
        | INTERVAL 0 DAYS 1 HOURS      | +01:00    |
        | INTERVAL -30 SECONDS         | -00:00:30 |
        | INTERVAL - 1 HOURS           | -01:00    |
        | INTERVAL '-00:00:30' HOUR TO SECOND | -00:00:30 |
        | INTERVAL 1 YEAR -12 MONTHS 5 HOURS  | +05:00    |

    @spark-4
    Scenario: SET TIME ZONE rejects an interval written as a string without a unit
      Given config spark.sql.session.timeZone = UTC
      Given statement with error Invalid time zone displacement value
        """
        SET TIME ZONE INTERVAL '1 hour'
        """

    @spark-4
    Scenario: SET TIME ZONE rejects a missing zone
      Given config spark.sql.session.timeZone = UTC
      Given statement with error Invalid time zone displacement value
        """
        SET TIME ZONE
        """

    Scenario Outline: SET TIME ZONE <value> returns the normalized offset in the row
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SET TIME ZONE <value>
        """
      Then query result
        | key                        | value    |
        | spark.sql.session.timeZone | <offset> |

      Examples:
        | value                        | offset    |
        | INTERVAL 1 HOURS             | +01:00    |
        | INTERVAL 0 HOURS             | Z         |
        | INTERVAL -8 HOURS            | -08:00    |
        | INTERVAL 1 HOURS 30 SECONDS  | +01:00:30 |

    Scenario Outline: SET TIME ZONE written as <shape>
      Given config spark.sql.session.timeZone = UTC
      Given statement
        """
        <statement>
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone         |
        | Asia/Kolkata |

      Examples:
        | shape                | statement                                   |
        | a double-quoted zone | SET TIME ZONE "Asia/Kolkata"                |
        | lowercase keywords   | set time zone 'Asia/Kolkata'                |
        | a trailing semicolon | SET TIME ZONE 'Asia/Kolkata';               |
        | a trailing comment   | SET TIME ZONE 'Asia/Kolkata' -- comment     |
        | key and value joined | SET spark.sql.session.timeZone=Asia/Kolkata |
        | a quoted key         | SET `spark.sql.session.timeZone`=Asia/Kolkata |
        | a raw string         | SET TIME ZONE r'Asia/Kolkata'               |
        | a semicolon after the unquoted value | SET spark.sql.session.timeZone = Asia/Kolkata; |
        | a zone with an escaped slash | SET TIME ZONE 'Asia\\/Kolkata' |

    Scenario: SET TIME ZONE returns a non-nullable key and value
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SET TIME ZONE 'Asia/Kolkata'
        """
      Then query schema
        """
        root
         |-- key: string (nullable = false)
         |-- value: string (nullable = false)
        """

    Scenario Outline: SET TIME ZONE accepts the zone <zone> as Spark does
      Given config spark.sql.session.timeZone = UTC
      Given statement
        """
        SET TIME ZONE '<zone>'
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone   |
        | <zone> |

      Examples:
        | zone                |
        | UTC                 |
        | GMT                 |
        | UT                  |
        | Z                   |
        | +8                  |
        | +08                 |
        | +0530               |
        | -08                 |
        | +5:30               |
        | +05:3               |
        | +18:00              |
        | GMT+8               |
        | UTC-08:00           |
        | UT+1                |
        | EST                 |
        | IST                 |
        | America/Los_Angeles |
        | Etc/GMT+5           |
        | +1:30:45            |
        | +01:30:45           |
        | GMT0                |
        | US/Pacific          |
        | Asia/Calcutta       |
        | Etc/UTC             |
        | +0                  |
        | -00                 |
        | +1800               |
        | +180000             |
        | +09:5               |
        | +9:5                |
        | -18:00              |
        | GMT-0               |
        | UT+18               |
        | GMT+9:30            |
        | UTC+0530            |
        | UTC+05:30:15        |
        | GMT+8:00:00         |

    # Spark rejects the zone when the configuration is set, so the session keeps the zone it had.
    @spark-4
    Scenario Outline: SET TIME ZONE rejects the zone <zone> and keeps the session zone
      Given config spark.sql.session.timeZone = Asia/Kolkata
      Given statement with error INVALID_CONF_VALUE.TIME_ZONE
        """
        SET TIME ZONE '<zone>'
        """
      When query
        """
        SELECT current_timezone() AS zone, unix_seconds(TIMESTAMP'2024-01-15 12:34:56') AS result
        """
      Then query result
        | zone         | result     |
        | Asia/Kolkata | 1705302296 |

      Examples:
        | zone         |
        | Foo/Bar      |
        | Nope         |
        | z            |
        | utc          |
        | asia/kolkata |
        | +19:00       |
        | GMT+25       |
        | UTC+         |
        | Z+1          |
        | LOCAL        |
        | UT+19        |
        | UT-          |
        | +18:00:01    |
        | -18:00:01    |
        | +18:01       |
        | +24          |
        | +9:5:7       |
        | + 5          |
        | +123         |
        | +12345       |
        | +1:2:3       |
        | +01:00:5     |
        | +08:60       |
        | +08:00:60    |
        | +Z           |
        | GMT 0        |

    @spark-4
    Scenario: SET TIME ZONE rejects an empty zone and keeps the session zone
      Given config spark.sql.session.timeZone = Asia/Kolkata
      Given statement with error INVALID_CONF_VALUE.TIME_ZONE
        """
        SET TIME ZONE ''
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone         |
        | Asia/Kolkata |

    # The cells of a table are trimmed, so a zone with spaces needs its own statement.
    @spark-4
    Scenario: SET TIME ZONE rejects a zone with surrounding spaces and keeps the session zone
      Given config spark.sql.session.timeZone = Asia/Kolkata
      Given statement with error INVALID_CONF_VALUE.TIME_ZONE
        """
        SET TIME ZONE ' UTC '
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone         |
        | Asia/Kolkata |

    # The adjacent string literals of Spark's `stringLit` are one string.
    Scenario: SET TIME ZONE accepts a zone written as adjacent string literals
      Given config spark.sql.session.timeZone = UTC
      Given statement
        """
        SET TIME ZONE 'Asia/' 'Kolkata'
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone         |
        | Asia/Kolkata |

    # `intervalValue` takes an optional sign before the number.
    Scenario: SET TIME ZONE accepts an interval with a plus sign
      Given config spark.sql.session.timeZone = UTC
      Given statement
        """
        SET TIME ZONE INTERVAL +1 HOURS
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone   |
        | +01:00 |

    # `SET TIME ZONE .*?` is the catch-all alternative of the grammar.
    @spark-4
    Scenario Outline: SET TIME ZONE rejects <statement> as an invalid displacement
      Given config spark.sql.session.timeZone = UTC
      Given statement with error Invalid time zone displacement value
        """
        <statement>
        """

      Examples:
        | statement                          |
        | SET TIME ZONE UTC                  |
        | SET TIME ZONE 5                    |
        | SET TIME ZONE LOCAL x              |
        | SET TIME ZONE = 'UTC'              |
        | SET TIME ZONE NULL                 |
        | SET TIME ZONE Asia/Kolkata         |
        | SET TIME ZONE 'a' x                |
        | SET TIME ZONE INTERVAL             |
        | SET TIME ZONE (INTERVAL 1 HOURS)   |

    # Spark names the error of an interval that it cannot read before it checks the range.
    @sail-bug
    @spark-4
    Scenario Outline: SET TIME ZONE rejects the interval <value> with the error of Spark
      Given config spark.sql.session.timeZone = UTC
      Given statement with error <class>
        """
        SET TIME ZONE INTERVAL <value>
        """

      Examples:
        | value                          | class                                                  |
        | 1.5 HOURS                      | INVALID_INTERVAL_FORMAT.INVALID_FRACTION               |
        | 1000 NANOSECONDS               | INVALID_INTERVAL_FORMAT.INVALID_UNIT                   |
        | 9999999999999 HOURS            | INVALID_INTERVAL_FORMAT.ARITHMETIC_EXCEPTION           |
        | 3000000000 DAYS                | INVALID_INTERVAL_FORMAT.ARITHMETIC_EXCEPTION           |
        | 9223372036854775807 SECONDS    | INVALID_INTERVAL_FORMAT.ARITHMETIC_EXCEPTION           |
        | '1 day' HOUR                   | Can only use numbers in the interval value part                |
        | 1 HOUR TO MINUTE               | The value of from-to unit must be a string                     |
        | '1-0' SECOND TO DAY            | INVALID_INTERVAL_FORMAT.UNSUPPORTED_FROM_TO_EXPRESSION |
        | '1' MINUTE TO HOUR             | INVALID_INTERVAL_FORMAT.UNSUPPORTED_FROM_TO_EXPRESSION |
        | '1' YEAR TO DAY                | INVALID_INTERVAL_FORMAT.UNSUPPORTED_FROM_TO_EXPRESSION |
        | '1' DAY TO MONTH               | INVALID_INTERVAL_FORMAT.UNSUPPORTED_FROM_TO_EXPRESSION |
        | '1' HOUR TO MINUTE 1 HOUR      | Can only have a single from-to unit in the interval literal    |
        | 1 HOUR 1 HOUR TO MINUTE        | Can only have a single from-to unit in the interval literal    |
        | '1:2' HOUR                     | INVALID_INTERVAL_FORMAT.INVALID_VALUE                          |
        | '' HOUR                        | INVALID_INTERVAL_FORMAT.UNRECOGNIZED_NUMBER                    |
        | 'abc' HOUR                     | Can only use numbers in the interval value part                |

    # Spark checks the range of every field of a `FROM ... TO ...` string (minute and second below 60, hour below 24 after a day).
    Scenario Outline: SET TIME ZONE rejects the field out of range in the interval <value>
      Given config spark.sql.session.timeZone = UTC
      Given statement with error outside range
        """
        SET TIME ZONE INTERVAL <value>
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone |
        | UTC  |

      Examples:
        | value                          |
        | '8:61:17' HOUR TO SECOND       |
        | '0 5:60:24' DAY TO SECOND      |
        | '40:60' MINUTE TO SECOND       |
        | '-29:60' MINUTE TO SECOND      |
        | '3 27' DAY TO HOUR             |

    Scenario Outline: SET TIME ZONE accepts the short id <zone>
      Given config spark.sql.session.timeZone = UTC
      Given statement
        """
        SET TIME ZONE '<zone>'
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone   |
        | <zone> |

      Examples:
        | zone |
        | ACT |
        | AET |
        | AGT |
        | ART |
        | AST |
        | BET |
        | BST |
        | CAT |
        | CNT |
        | CST |
        | CTT |
        | EAT |
        | ECT |
        | EST |
        | HST |
        | IET |
        | IST |
        | JST |
        | MIT |
        | MST |
        | NET |
        | NST |
        | PLT |
        | PNT |
        | PRT |
        | PST |
        | SST |
        | VST |

    Scenario: SET TIME ZONE LOCAL drops the zone that was set
      Given config spark.sql.session.timeZone = UTC
      Given statement
        """
        SET TIME ZONE 'Pacific/Kiritimati'
        """
      Given statement
        """
        SET TIME ZONE LOCAL
        """
      When query
        """
        SELECT current_timezone() <> 'Pacific/Kiritimati' AS changed
        """
      Then query result
        | changed |
        | true    |

  Rule: SET on the zone key sets the session zone

    Scenario: SET spark.sql.session.timeZone with an unquoted value
      Given config spark.sql.session.timeZone = UTC
      Given statement
        """
        SET spark.sql.session.timeZone = Asia/Kolkata
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone         |
        | Asia/Kolkata |

    Scenario: SET spark.sql.session.timeZone returns the key and the value
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SET spark.sql.session.timeZone = Asia/Kolkata
        """
      Then query result
        | key                        | value        |
        | spark.sql.session.timeZone | Asia/Kolkata |

    Scenario: SET spark.sql.session.timeZone moves the instant of a timestamp literal
      Given config spark.sql.session.timeZone = UTC
      Given statement
        """
        SET spark.sql.session.timeZone = Asia/Kolkata
        """
      When query
        """
        SELECT unix_seconds(TIMESTAMP'2024-01-15 12:34:56') AS result
        """
      Then query result
        | result     |
        | 1705302296 |

    Scenario: SET spark.sql.session.timeZone returns a non-nullable key and value
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SET spark.sql.session.timeZone = Asia/Kolkata
        """
      Then query schema
        """
        root
         |-- key: string (nullable = false)
         |-- value: string (nullable = false)
        """

    @spark-4
    Scenario: SET on the zone key needs an equals sign
      Given config spark.sql.session.timeZone = UTC
      Given statement with error INVALID_SET_SYNTAX
        """
        SET spark.sql.session.timeZone Asia/Kolkata
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone |
        | UTC  |

    @spark-4
    Scenario: SET spark.sql.session.timeZone rejects a zone Spark cannot resolve and keeps the session zone
      Given config spark.sql.session.timeZone = Asia/Kolkata
      Given statement with error INVALID_CONF_VALUE.TIME_ZONE
        """
        SET spark.sql.session.timeZone = Nope
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone         |
        | Asia/Kolkata |

    # Spark keeps the quotes as part of the value, so the zone is not found.
    @spark-4
    Scenario: SET spark.sql.session.timeZone with a quoted value is rejected and keeps the session zone
      Given config spark.sql.session.timeZone = UTC
      Given statement with error INVALID_CONF_VALUE.TIME_ZONE
        """
        SET spark.sql.session.timeZone = 'Asia/Kolkata'
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone |
        | UTC  |

    # The quotes are part of the value, and a value that is not a time zone is rejected whatever its type.
    @spark-4
    Scenario Outline: SET spark.sql.session.timeZone with the value <value> is rejected and keeps the session zone
      Given config spark.sql.session.timeZone = UTC
      Given statement with error INVALID_CONF_VALUE.TIME_ZONE
        """
        SET spark.sql.session.timeZone = <value>
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone |
        | UTC  |

      Examples:
        | value              |
        | "Asia/Kolkata"     |
        | r'Asia/Kolkata'    |
        | U&'Asia/Kolkata'   |
        | 'UTC'              |
        | ''                 |
        | 5                  |
        | true               |

    @spark-4
    Scenario: SET with a quoted key and a quoted value is rejected like the unquoted key and keeps the session zone
      Given config spark.sql.session.timeZone = UTC
      Given statement with error INVALID_CONF_VALUE.TIME_ZONE
        """
        SET `spark.sql.session.timeZone` = 'Asia/Kolkata'
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone |
        | UTC  |

    # Spark takes the key as it is written, so a key written as a string is not a configuration key.
    @spark-4
    Scenario: SET with a key written as a string and an unquoted value is rejected and keeps the session zone
      Given config spark.sql.session.timeZone = UTC
      Given statement with error INVALID_SET_SYNTAX
        """
        SET 'spark.sql.session.timeZone' = Asia/Kolkata
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone |
        | UTC  |

    Scenario: SET spark.sql.session.timeZone with a negative hour sets the zone as it is written
      Given config spark.sql.session.timeZone = UTC
      Given statement
        """
        SET spark.sql.session.timeZone = -1
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone |
        | -1   |

    # Spark takes the statement as `SET key=value` with the key written as one word.
    @spark-4
    Scenario Outline: SET on the zone key rejects <statement> as a malformed SET and keeps the session zone
      Given config spark.sql.session.timeZone = UTC
      Given statement with error INVALID_SET_SYNTAX\] Expected format is 'SET', 'SET key', or 'SET key=value'
        """
        <statement>
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone |
        | UTC  |

      Examples:
        | statement                                              |
        | SET spark.sql.session.timeZone -1                      |
        | SET spark.sql.session.timeZone +8                      |
        | SET spark.sql.session.timeZone 'Asia/Kolkata'          |
        | SET spark.sql.session.timeZone "Asia/Kolkata"          |
        | SET 'spark.sql.session.timeZone' = -1                  |
        | SET 'spark.sql.session.timeZone' = 'Asia/Kolkata'      |
        | SET 'spark.sql.session.timeZone' = true                |
        | SET spark.sql . session.timeZone = Asia/Kolkata        |
        | SET spark . sql . session . timeZone = UTC             |
        | SET spark.`sql`.session.timeZone = UTC                 |

    Scenario Outline: SET spark.sql.session.timeZone accepts the unquoted offset <value>
      Given config spark.sql.session.timeZone = UTC
      Given statement
        """
        SET spark.sql.session.timeZone = <value>
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone    |
        | <value> |

      Examples:
        | value     |
        | +08:00    |
        | -08:00    |
        | -8:00     |
        | -08:00:00 |

    Scenario Outline: SET spark.sql.session.timeZone = <value> sets the zone as it is written
      Given config spark.sql.session.timeZone = UTC
      Given statement
        """
        SET spark.sql.session.timeZone = <value>
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone    |
        | <value> |

      Examples:
        | value     |
        | -08       |
        | +8        |
        | Etc/GMT+5 |
        | GMT+8     |
        | UTC-08:00 |

    # Spark takes the backquoted value and strips the backquotes.
    Scenario Outline: SET accepts the backquoted value in <statement>
      Given config spark.sql.session.timeZone = UTC
      Given statement
        """
        <statement>
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone   |
        | <zone> |

      Examples:
        | statement                                           | zone         |
        | SET spark.sql.session.timeZone = `Asia/Kolkata`     | Asia/Kolkata |
        | SET `spark.sql.session.timeZone`=`UTC`              | UTC          |

    # Spark takes everything after `=` up to `;` as the value, so the value below is not a time zone.
    @spark-4
    Scenario Outline: SET spark.sql.session.timeZone rejects the value in <statement> as a zone
      Given config spark.sql.session.timeZone = Asia/Kolkata
      Given statement with error INVALID_CONF_VALUE.TIME_ZONE
        """
        <statement>
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone         |
        | Asia/Kolkata |

      Examples:
        | statement                                               |
        | SET spark.sql.session.timeZone = Asia/Kolkata foo       |
        | SET spark.sql.session.timeZone = UTC +1                 |
        | SET spark.sql.session.timeZone =                        |
        | SET spark.sql.session.timeZone = UTC -- comment         |
        | SET spark.sql.session.timeZone = UTC /* comment */      |
        | SET spark.sql.session.timeZone = - 1                    |
        | SET spark.sql.session.timeZone = +  5                   |

    # `SET <key>` shows the value of the key.
    @sail-bug
    Scenario: SET spark.sql.session.timeZone without a value returns the current zone
      Given config spark.sql.session.timeZone = Asia/Kolkata
      When query
        """
        SET spark.sql.session.timeZone
        """
      Then query result
        | key                        | value        |
        | spark.sql.session.timeZone | Asia/Kolkata |

  Rule: RESET on the zone key restores the default zone

    Scenario: RESET spark.sql.session.timeZone drops the zone that was set
      Given config spark.sql.session.timeZone = UTC
      Given statement
        """
        SET TIME ZONE 'Pacific/Kiritimati'
        """
      Given statement
        """
        RESET spark.sql.session.timeZone
        """
      When query
        """
        SELECT current_timezone() <> 'Pacific/Kiritimati' AS changed
        """
      Then query result
        | changed |
        | true    |

  Rule: RESET returns no columns

    Scenario: RESET spark.sql.session.timeZone returns an empty relation
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        RESET spark.sql.session.timeZone
        """
      Then query schema
        """
        root
        """

    Scenario Outline: RESET of the key <key> is accepted
      Given config spark.sql.session.timeZone = UTC
      Given statement
        """
        RESET <key>
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone |
        | UTC  |

      Examples:
        | key                           |
        | spark.sql.shuffle.partitions  |
        | foo.bar                       |
        | timezone                      |
        | spark.sql.session.timezone    |
        | `a b`                         |

    @sail-bug
    Scenario Outline: RESET of the key <key> containing punctuation is accepted
      Given config spark.sql.session.timeZone = UTC
      Given statement
        """
        RESET <key>
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone |
        | UTC  |

      Examples:
        | key |
        | a:b |
        | a.  |

    # A static configuration cannot be reset, and neither can a configuration of the core of Spark.
    @sail-bug
    @spark-4
    Scenario Outline: RESET of the key <key> is rejected with <class>
      Given statement with error <class>
        """
        RESET <key>
        """

      Examples:
        | key                     | class                         |
        | spark.sql.warehouse.dir | CANNOT_MODIFY_STATIC_CONFIG   |
        | spark.executor.memory   | CANNOT_MODIFY_CONFIG          |

    # The comment is part of the statement for Spark.
    @sail-bug
    @spark-4
    Scenario: RESET spark.sql.session.timeZone with a comment is rejected
      Given config spark.sql.session.timeZone = Asia/Kolkata
      Given statement with error INVALID_RESET_COMMAND_FORMAT
        """
        RESET spark.sql.session.timeZone -- comment
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone         |
        | Asia/Kolkata |

    @spark-4
    Scenario: RESET rejects a key written as a string and keeps the session zone
      Given config spark.sql.session.timeZone = Asia/Kolkata
      Given statement with error INVALID_RESET_COMMAND_FORMAT\] Expected format is 'RESET' or 'RESET key'
        """
        RESET 'spark.sql.session.timeZone'
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone         |
        | Asia/Kolkata |

    @spark-4
    Scenario Outline: RESET rejects the statement <statement> and keeps the session zone
      Given config spark.sql.session.timeZone = Asia/Kolkata
      Given statement with error INVALID_RESET_COMMAND_FORMAT\] Expected format is 'RESET' or 'RESET key'
        """
        <statement>
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone         |
        | Asia/Kolkata |

      Examples:
        | statement                                                |
        | RESET a b                                                |
        | RESET spark.sql.session.timeZone spark.sql.ansi.enabled  |
        | RESET spark.sql.session.timeZone =                       |

    @spark-4
    Scenario Outline: RESET rejects the key <statement> and keeps the session zone
      Given config spark.sql.session.timeZone = Asia/Kolkata
      Given statement with error INVALID_RESET_COMMAND_FORMAT\] Expected format is 'RESET' or 'RESET key'
        """
        <statement>
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone         |
        | Asia/Kolkata |

      Examples:
        | statement                                   |
        | RESET spark . sql . session . timeZone      |
        | RESET spark.`sql`.session.timeZone          |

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

    @spark-4
    Scenario Outline: SET TIME ZONE accepts SystemV zone <zone>
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE '<zone>'
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone   |
        | <zone> |

      Examples:
        | zone            |
        | SystemV/AST4ADT |
        | SystemV/EST5EDT |
        | SystemV/CST6CDT |
        | SystemV/MST7MDT |
        | SystemV/PST8PDT |
        | SystemV/YST9YDT |
        | SystemV/PST8    |

    @spark-4
    Scenario Outline: Temporal literals, casts, and functions honor non-Arrow-labelable zone <zone>
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE '<zone>'
        """
      When query
        """
        SELECT
          current_timezone() AS zone,
          unix_seconds(TIMESTAMP '2024-01-15 00:30:00') AS winter_lit,
          unix_seconds(TIMESTAMP '2024-07-15 00:30:00') AS summer_lit,
          CAST(TIMESTAMP '2024-01-15 00:30:00' AS STRING) AS winter_str,
          CAST(TIMESTAMP '2024-07-15 00:30:00' AS STRING) AS summer_str,
          CAST(CAST('2024-01-15 02:00:00Z' AS TIMESTAMP) AS DATE) AS winter_date,
          CAST(CAST('2024-07-15 02:00:00Z' AS TIMESTAMP) AS DATE) AS summer_date,
          unix_seconds(CAST(DATE '2024-01-15' AS TIMESTAMP)) AS winter_d2ts,
          unix_seconds(CAST(DATE '2024-07-15' AS TIMESTAMP)) AS summer_d2ts,
          unix_seconds(CAST(TIMESTAMP_NTZ '2024-01-15 10:00:00' AS TIMESTAMP)) AS winter_ntz2ts,
          unix_seconds(CAST(TIMESTAMP_NTZ '2024-07-15 10:00:00' AS TIMESTAMP)) AS summer_ntz2ts,
          unix_seconds(TRY_CAST(TIMESTAMP_NTZ '2024-01-15 10:00:00' AS TIMESTAMP)) AS winter_try_ntz2ts,
          CAST(TRY_CAST(CAST('2024-01-15 02:00:00Z' AS TIMESTAMP) AS DATE) AS STRING) AS winter_try_date
        """
      Then query result
        | zone   | winter_lit   | summer_lit   | winter_str          | summer_str          | winter_date   | summer_date   | winter_d2ts   | summer_d2ts   | winter_ntz2ts   | summer_ntz2ts   | winter_try_ntz2ts | winter_try_date |
        | <zone> | <winter_lit> | <summer_lit> | 2024-01-15 00:30:00 | 2024-07-15 00:30:00 | <winter_date> | <summer_date> | <winter_d2ts> | <summer_d2ts> | <winter_ntz2ts> | <summer_ntz2ts> | <winter_ntz2ts>   | <winter_date>   |

      Examples:
        | zone            | winter_lit | summer_lit | winter_date | summer_date | winter_d2ts | summer_d2ts | winter_ntz2ts | summer_ntz2ts |
        | SystemV/AST4ADT | 1705293000 | 1721014200 | 2024-01-14  | 2024-07-14  | 1705291200  | 1721012400  | 1705327200    | 1721048400    |
        | SystemV/EST5EDT | 1705296600 | 1721017800 | 2024-01-14  | 2024-07-14  | 1705294800  | 1721016000  | 1705330800    | 1721052000    |
        | SystemV/CST6CDT | 1705300200 | 1721021400 | 2024-01-14  | 2024-07-14  | 1705298400  | 1721019600  | 1705334400    | 1721055600    |
        | SystemV/MST7MDT | 1705303800 | 1721025000 | 2024-01-14  | 2024-07-14  | 1705302000  | 1721023200  | 1705338000    | 1721059200    |
        | SystemV/PST8PDT | 1705307400 | 1721028600 | 2024-01-14  | 2024-07-14  | 1705305600  | 1721026800  | 1705341600    | 1721062800    |
        | SystemV/YST9YDT | 1705311000 | 1721032200 | 2024-01-14  | 2024-07-14  | 1705309200  | 1721030400  | 1705345200    | 1721066400    |
        | +05:30:45       | 1705258755 | 1720983555 | 2024-01-15  | 2024-07-15  | 1705256955  | 1720981755  | 1705292955    | 1721017755    |

    @spark-4
    Scenario: Filter pushdown and temporal functions work in SystemV/EST5EDT and +05:30:45
      Given variable location for temporary directory set_tz_non_arrow_parquet
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        DROP TABLE IF EXISTS set_tz_non_arrow_parquet
        """
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement template
        """
        CREATE TABLE set_tz_non_arrow_parquet (id INT, ts TIMESTAMP, ntz TIMESTAMP_NTZ)
        USING parquet LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO set_tz_non_arrow_parquet VALUES
          (1, TIMESTAMP '2024-01-15 02:00:00', TIMESTAMP_NTZ '2024-01-15 10:00:00'),
          (2, TIMESTAMP '2024-07-15 02:00:00', TIMESTAMP_NTZ '2024-07-15 10:00:00'),
          (3, TIMESTAMP '2024-01-14 20:00:00', TIMESTAMP_NTZ '2024-04-28 03:30:00')
        """
      Given statement
        """
        SET TIME ZONE 'SystemV/EST5EDT'
        """
      When query
        """
        SELECT
          (SELECT count(*) FROM set_tz_non_arrow_parquet WHERE CAST(ts AS DATE) = DATE '2024-01-14') AS est_jan14,
          (SELECT count(*) FROM set_tz_non_arrow_parquet WHERE CAST(ts AS DATE) = DATE '2024-01-15') AS est_jan15,
          (SELECT count(*) FROM set_tz_non_arrow_parquet WHERE CAST(ts AS DATE) = DATE '2024-07-14') AS edt_jul14,
          (SELECT id FROM set_tz_non_arrow_parquet WHERE CAST(ntz AS TIMESTAMP) = TIMESTAMP '2024-01-15 10:00:00') AS est_ntz_id,
          (SELECT id FROM set_tz_non_arrow_parquet WHERE CAST(ntz AS TIMESTAMP) = TIMESTAMP '2024-07-15 10:00:00') AS edt_ntz_id,
          from_unixtime(1705276800) AS est_unix,
          from_unixtime(1721001600) AS edt_unix,
          unix_seconds(from_json('{"t":"2024-01-15 10:20:30"}', 't TIMESTAMP').t) AS est_from_json,
          CAST(transform(sequence(TIMESTAMP '2024-04-28 01:00:00', TIMESTAMP '2024-04-29 01:00:00', INTERVAL 1 DAY), x -> CAST(x AS STRING)) AS STRING) AS dst_seq,
          CAST(TIMESTAMP '2024-04-28 01:00:00' + INTERVAL 1 DAY AS STRING) AS dst_add_day,
          CAST(make_timestamp(2024, 1, 15, 0, 30, 0) AS STRING) AS est_make_ts,
          TIMESTAMP '2024-01-15 00:30:00' IN ('2024-01-15 00:30:00', '2099-01-01 00:00:00') AS est_in_str
        """
      Then query result
        | est_jan14 | est_jan15 | edt_jul14 | est_ntz_id | edt_ntz_id | est_unix            | edt_unix            | est_from_json | dst_seq                                    | dst_add_day         | est_make_ts         | est_in_str |
        | 2         | 0         | 1         | 1          | 2          | 2024-01-14 19:00:00 | 2024-07-14 20:00:00 | 1705332030    | [2024-04-28 01:00:00, 2024-04-29 01:00:00] | 2024-04-29 01:00:00 | 2024-01-15 00:30:00 | true       |

    @spark-4
    Scenario: Sub-minute fixed offset +05:30:45 calendar arithmetic, UTC conversions, and sequence coercion
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE '+05:30:45'
        """
      When query
        """
        SELECT
          CAST(TIMESTAMP '2024-02-01 01:00:00' + INTERVAL 1 MONTH AS STRING) AS add_month,
          CAST(from_utc_timestamp('2024-01-15 00:30:00', 'Asia/Tokyo') AS STRING) AS from_utc,
          CAST(to_utc_timestamp('2024-01-15 09:30:00', 'Asia/Tokyo') AS STRING) AS to_utc,
          CAST(transform(sequence('2024-01-15 00:30:00', TIMESTAMP '2024-01-16 00:30:00', INTERVAL 1 DAY), x -> unix_seconds(x)) AS STRING) AS seq_epochs,
          TIMESTAMP '2024-01-15 00:30:00' IN ('2024-01-15 00:30:00') AS in_str
        """
      Then query result
        | add_month           | from_utc            | to_utc              | seq_epochs               | in_str |
        | 2024-03-01 01:00:00 | 2024-01-15 09:30:00 | 2024-01-15 00:30:00 | [1705258755, 1705345155] | true   |

    @spark-4
    Scenario Outline: SET TIME ZONE rejects sub-nanosecond interval <value> with INVALID_PRECISION
      Given config spark.sql.session.timeZone = UTC
      Given statement with error INVALID_INTERVAL_FORMAT\.INVALID_PRECISION
        """
        SET TIME ZONE INTERVAL <value>
        """
      When query
        """
        SELECT current_timezone() AS zone
        """
      Then query result
        | zone |
        | UTC  |

      Examples:
        | value                         |
        | 1.1234567891 SECONDS          |
        | '1.1234567891' SECOND         |
        | 1 HOUR 2.1234567891 SECONDS   |

    @spark-4
    Scenario: Nested TRY_CAST, timestampadd, and unix_timestamp honor SystemV/EST5EDT and +05:30:45
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE 'SystemV/EST5EDT'
        """
      When query
        """
        SELECT
          unix_seconds(TRY_CAST(named_struct('t', TIMESTAMP_NTZ '2024-01-15 00:30:00', 'd', DATE '2024-07-15') AS STRUCT<t: TIMESTAMP, d: TIMESTAMP>).t) AS st_w,
          unix_seconds(TRY_CAST(named_struct('t', TIMESTAMP_NTZ '2024-01-15 00:30:00', 'd', DATE '2024-07-15') AS STRUCT<t: TIMESTAMP, d: TIMESTAMP>).d) AS st_d,
          CAST(transform(TRY_CAST(array(TIMESTAMP_NTZ '2024-04-28 02:30:00', TIMESTAMP_NTZ '2024-10-27 01:30:00') AS ARRAY<TIMESTAMP>), x -> unix_seconds(x)) AS STRING) AS arr_dst,
          unix_seconds(TRY_CAST(map('k', TIMESTAMP_NTZ '2024-01-15 00:30:00') AS MAP<STRING, TIMESTAMP>)['k']) AS map_w,
          TRY_CAST(named_struct('n', 'bad', 't', TIMESTAMP_NTZ '2024-01-15 00:30:00') AS STRUCT<n: INT, t: TIMESTAMP>).n AS bad_n,
          unix_seconds(TRY_CAST(named_struct('n', 'bad', 't', TIMESTAMP_NTZ '2024-01-15 00:30:00') AS STRUCT<n: INT, t: TIMESTAMP>).t) AS bad_t,
          unix_seconds(timestampadd(DAY, 1, TIMESTAMP '2024-04-28 01:30:00')) - unix_seconds(TIMESTAMP '2024-04-28 01:30:00') AS dst_day_delta,
          unix_seconds(timestampadd(HOUR, 24, TIMESTAMP '2024-04-28 01:30:00')) - unix_seconds(TIMESTAMP '2024-04-28 01:30:00') AS dst_24h_delta,
          CAST(timestampadd(DAY, 1, '2024-04-28 01:30:00') AS STRING) AS add_str,
          CAST(timestampadd(DAY, 1, DATE '2024-04-28') AS STRING) AS add_date,
          unix_timestamp('2024-01-15 00:30:00') AS ut_w,
          unix_timestamp('2024-07-15 00:30:00') AS ut_s,
          unix_timestamp(DATE '2024-01-15') AS ut_dw,
          unix_timestamp(DATE '2024-07-15') AS ut_ds
        """
      Then query result
        | st_w       | st_d       | arr_dst                  | map_w      | bad_n | bad_t      | dst_day_delta | dst_24h_delta | add_str             | add_date            | ut_w       | ut_s       | ut_dw      | ut_ds      |
        | 1705296600 | 1721016000 | [1714289400, 1730007000] | 1705296600 | NULL  | 1705296600 | 82800         | 86400         | 2024-04-29 01:30:00 | 2024-04-29 00:00:00 | 1705296600 | 1721017800 | 1705294800 | 1721016000 |

    @spark-4
    Scenario: Nested TRY_CAST, month-boundary timestampadd, and unix_timestamp honor +05:30:45
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE '+05:30:45'
        """
      When query
        """
        SELECT
          unix_seconds(TRY_CAST(named_struct('t', TIMESTAMP_NTZ '2024-01-15 00:30:00', 'd', DATE '2024-07-15') AS STRUCT<t: TIMESTAMP, d: TIMESTAMP>).t) AS st_t,
          unix_seconds(TRY_CAST(named_struct('t', TIMESTAMP_NTZ '2024-01-15 00:30:00', 'd', DATE '2024-07-15') AS STRUCT<t: TIMESTAMP, d: TIMESTAMP>).d) AS st_d,
          CAST(transform(TRY_CAST(array(TIMESTAMP_NTZ '2024-01-15 00:30:00', TIMESTAMP_NTZ '2024-07-15 00:30:00') AS ARRAY<TIMESTAMP>), x -> unix_seconds(x)) AS STRING) AS arr_ts,
          CAST(timestampadd(MONTH, 1, TIMESTAMP '2024-03-01 02:00:00') AS STRING) AS add_month,
          CAST(timestampadd(DAY, 1, '2024-03-01 02:00:00') AS STRING) AS add_str,
          CAST(timestampadd(DAY, 1, DATE '2024-03-01') AS STRING) AS add_date,
          unix_timestamp('2024-01-15 00:30:00') AS ut_ts,
          to_unix_timestamp('15/01/2024 00:30:00', 'dd/MM/yyyy HH:mm:ss') AS ut_fmt,
          unix_timestamp(DATE '2024-01-15') AS ut_d
        """
      Then query result
        | st_t       | st_d       | arr_ts                   | add_month           | add_str             | add_date            | ut_ts      | ut_fmt     | ut_d       |
        | 1705258755 | 1720981755 | [1705258755, 1720983555] | 2024-04-01 02:00:00 | 2024-03-02 02:00:00 | 2024-03-02 00:00:00 | 1705258755 | 1705258755 | 1705256955 |

    @spark-4
    Scenario Outline: Nested STRUCT, ARRAY, and MAP casts honor session zone <zone> across mixed siblings, strings, and dates
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE '<zone>'
        """
      When query
        """
        SELECT
          CAST(TRY_CAST(named_struct('a', '2024-01-15 00:30:00', 'b', TIMESTAMP_NTZ '2024-01-15 00:30:00', 'c', DATE '2024-07-15') AS STRUCT<a: TIMESTAMP_NTZ, b: TIMESTAMP, c: TIMESTAMP>).a AS STRING) AS mix_try_a,
          unix_seconds(TRY_CAST(named_struct('a', '2024-01-15 00:30:00', 'b', TIMESTAMP_NTZ '2024-01-15 00:30:00', 'c', DATE '2024-07-15') AS STRUCT<a: TIMESTAMP_NTZ, b: TIMESTAMP, c: TIMESTAMP>).b) AS mix_try_b,
          unix_seconds(TRY_CAST(named_struct('a', '2024-01-15 00:30:00', 'b', TIMESTAMP_NTZ '2024-01-15 00:30:00', 'c', DATE '2024-07-15') AS STRUCT<a: TIMESTAMP_NTZ, b: TIMESTAMP, c: TIMESTAMP>).c) AS mix_try_c,
          unix_seconds(CAST(named_struct('a', TIMESTAMP_NTZ '2024-01-15 00:30:00', 'b', TIMESTAMP_NTZ '2024-01-15 00:30:00') AS STRUCT<a: TIMESTAMP_NTZ, b: TIMESTAMP>).b) AS mix_cast_b,
          TRY_CAST(named_struct('a', 'bad', 'b', TIMESTAMP_NTZ '2024-01-15 00:30:00') AS STRUCT<a: TIMESTAMP_NTZ, b: TIMESTAMP>).a AS mix_bad_a,
          unix_seconds(TRY_CAST(named_struct('a', 'bad', 'b', TIMESTAMP_NTZ '2024-01-15 00:30:00') AS STRUCT<a: TIMESTAMP_NTZ, b: TIMESTAMP>).b) AS mix_bad_b,
          CAST(CAST(NULL AS STRUCT<a: STRING, b: TIMESTAMP_NTZ>) AS STRUCT<a: TIMESTAMP_NTZ, b: TIMESTAMP>) IS NULL AS null_struct,
          unix_seconds(CAST(named_struct('s1', '2024-01-15 00:30:00', 's2', '2024-01-15 00:30:00Z', 's3', '2024-01-15 00:30:00+02:00') AS STRUCT<s1: TIMESTAMP, s2: TIMESTAMP, s3: TIMESTAMP>).s1) AS st_s1,
          unix_seconds(TRY_CAST(named_struct('s1', '2024-01-15 00:30:00', 's2', '2024-01-15 00:30:00Z', 's3', '2024-01-15 00:30:00+02:00', 's4', 'bad') AS STRUCT<s1: TIMESTAMP, s2: TIMESTAMP, s3: TIMESTAMP, s4: TIMESTAMP>).s2) AS st_s2,
          unix_seconds(TRY_CAST(named_struct('s1', '2024-01-15 00:30:00', 's2', '2024-01-15 00:30:00Z', 's3', '2024-01-15 00:30:00+02:00', 's4', 'bad') AS STRUCT<s1: TIMESTAMP, s2: TIMESTAMP, s3: TIMESTAMP, s4: TIMESTAMP>).s3) AS st_s3,
          TRY_CAST(named_struct('s1', '2024-01-15 00:30:00', 's2', '2024-01-15 00:30:00Z', 's3', '2024-01-15 00:30:00+02:00', 's4', 'bad') AS STRUCT<s1: TIMESTAMP, s2: TIMESTAMP, s3: TIMESTAMP, s4: TIMESTAMP>).s4 AS st_s4,
          CAST(transform(TRY_CAST(array('2024-01-15 00:30:00', '2024-01-15 00:30:00Z', '2024-01-15 00:30:00+02:00', 'bad', CAST(NULL AS STRING)) AS ARRAY<TIMESTAMP>), x -> unix_seconds(x)) AS STRING) AS arr_str,
          CAST(transform(CAST(array('2024-01-15 00:30:00', '2024-01-15 00:30:00Z') AS ARRAY<TIMESTAMP>), x -> unix_seconds(x)) AS STRING) AS arr_cast_str,
          unix_seconds(TRY_CAST(map('a', '2024-01-15 00:30:00', 'b', '2024-01-15 00:30:00Z', 'c', 'bad') AS MAP<STRING, TIMESTAMP>)['a']) AS map_sa,
          unix_seconds(TRY_CAST(map('a', '2024-01-15 00:30:00', 'b', '2024-01-15 00:30:00Z', 'c', 'bad') AS MAP<STRING, TIMESTAMP>)['b']) AS map_sb,
          TRY_CAST(map('a', '2024-01-15 00:30:00', 'b', '2024-01-15 00:30:00Z', 'c', 'bad') AS MAP<STRING, TIMESTAMP>)['c'] AS map_sc,
          transform_keys(CAST(map('2024-01-15 00:30:00', 1, '2024-01-15 00:30:00Z', 2) AS MAP<TIMESTAMP, INT>), (k, v) -> unix_seconds(k))[CAST(<ts_epoch> AS BIGINT)] AS map_k_local,
          CAST(CAST(named_struct('t1', TIMESTAMP '2024-01-15 00:30:00', 't2', CAST('2024-01-15 00:00:00Z' AS TIMESTAMP)) AS STRUCT<t1: DATE, t2: DATE>).t1 AS STRING) AS st_d1,
          CAST(TRY_CAST(named_struct('t1', TIMESTAMP '2024-01-15 00:30:00', 't2', CAST('2024-01-15 00:00:00Z' AS TIMESTAMP)) AS STRUCT<t1: DATE, t2: DATE>).t2 AS STRING) AS st_d2,
          CAST(transform(CAST(array(TIMESTAMP '2024-01-15 00:30:00', CAST('2024-01-15 00:00:00Z' AS TIMESTAMP), CAST(NULL AS TIMESTAMP)) AS ARRAY<DATE>), x -> CAST(x AS STRING)) AS STRING) AS arr_d,
          CAST(TRY_CAST(map('a', TIMESTAMP '2024-01-15 00:30:00', 'b', CAST('2024-01-15 00:00:00Z' AS TIMESTAMP)) AS MAP<STRING, DATE>)['b'] AS STRING) AS map_d2
        """
      Then query result
        | mix_try_a           | mix_try_b  | mix_try_c  | mix_cast_b | mix_bad_a | mix_bad_b  | null_struct | st_s1      | st_s2      | st_s3      | st_s4 | arr_str                                        | arr_cast_str              | map_sa     | map_sb     | map_sc | map_k_local | st_d1      | st_d2       | arr_d                          | map_d2      |
        | 2024-01-15 00:30:00 | <ts_epoch> | <d_summer> | <ts_epoch> | NULL      | <ts_epoch> | true        | <ts_epoch> | 1705278600 | 1705271400 | NULL  | [<ts_epoch>, 1705278600, 1705271400, null, null] | [<ts_epoch>, 1705278600] | <ts_epoch> | 1705278600 | NULL   | 1           | 2024-01-15 | <utc_mid_d> | [2024-01-15, <utc_mid_d>, null] | <utc_mid_d> |

      Examples:
        | zone             | ts_epoch   | d_summer   | utc_mid_d  |
        | SystemV/EST5EDT  | 1705296600 | 1721016000 | 2024-01-14 |
        | +05:30:45        | 1705258755 | 1720981755 | 2024-01-15 |
        | -00:00:01        | 1705278601 | 1721001601 | 2024-01-14 |
        | America/New_York | 1705296600 | 1721016000 | 2024-01-14 |

    @spark-4
    Scenario Outline: Nested strict CAST rejects invalid timestamp string in <container_expr> under SystemV/EST5EDT
      Given config spark.sql.ansi.enabled = true
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE 'SystemV/EST5EDT'
        """
      When query
        """
        SELECT <container_expr> AS result
        """
      Then query error (?i)(timestamp|CAST_INVALID_INPUT)

      Examples:
        | container_expr                                                |
        | CAST(named_struct('s', 'bad') AS STRUCT<s: TIMESTAMP>)        |
        | CAST(array('2024-01-15 00:30:00', 'bad') AS ARRAY<TIMESTAMP>) |
        | CAST(map('k', 'bad') AS MAP<STRING, TIMESTAMP>)               |
        | CAST(map('bad', 1) AS MAP<TIMESTAMP, INT>)                    |

    @spark-4
    Scenario Outline: Volatile CASE WHEN rand() nested STRUCT casts evaluate input once without tearing under <zone>
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE '<zone>'
        """
      When query
        """
        SELECT
          bool_and(
            (st.tag = 1 AND unix_seconds(st.ts) = unix_seconds(TIMESTAMP '2024-01-15 00:00:00'))
            OR (st.tag = 2 AND unix_seconds(st.ts) = unix_seconds(TIMESTAMP '2024-07-15 00:00:00'))
          ) AS no_torn_fields
        FROM (
          SELECT CAST(
            CASE WHEN rand() < 0.5
              THEN named_struct('ts', '2024-01-15 00:00:00', 'tag', 1)
              ELSE named_struct('ts', '2024-07-15 00:00:00', 'tag', 2)
            END
            AS STRUCT<ts: TIMESTAMP, tag: INT>
          ) AS st
          FROM range(200)
        )
        """
      Then query result
        | no_torn_fields |
        | true           |
      When query
        """
        SELECT COUNT(*) AS torn_null_rows
        FROM (
          SELECT CAST(
            CASE WHEN rand() < 0.5
              THEN CAST(NULL AS STRUCT<a: STRING, b: STRING>)
              ELSE named_struct('a', '2024-01-15T00:30:00Z', 'b', '2024-07-15T00:30:00Z')
            END
            AS STRUCT<a: TIMESTAMP, b: TIMESTAMP>
          ) AS s
          FROM range(200)
        )
        WHERE s IS NOT NULL AND (s.a IS NULL OR s.b IS NULL)
        """
      Then query result
        | torn_null_rows |
        | 0              |

      Examples:
        | zone             |
        | America/New_York |
        | SystemV/EST5EDT  |
        | +05:30:45        |

    @spark-4
    Scenario Outline: Nested STRUCT, ARRAY, and MAP outbound TIMESTAMP to TIMESTAMP_NTZ and STRING honor <zone>
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        DROP TABLE IF EXISTS tz_nested_outbound_pq
        """
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        CREATE TABLE tz_nested_outbound_pq USING parquet AS
        SELECT
          named_struct('t', TIMESTAMP '2024-07-15 16:34:56.789123') AS s,
          array(TIMESTAMP '2024-07-15 16:34:56.789123') AS a,
          map('k', TIMESTAMP '2024-07-15 16:34:56.789123') AS m
        """
      Given statement
        """
        SET TIME ZONE '<zone>'
        """
      When query
        """
        SELECT
          CAST(CAST(named_struct('t', TIMESTAMP '2024-07-15 12:34:56.789123') AS STRUCT<t: TIMESTAMP_NTZ>).t AS STRING) AS lit_st_ntz,
          CAST(named_struct('t', TIMESTAMP '2024-07-15 12:34:56.789123') AS STRUCT<t: STRING>).t AS lit_st_str,
          CAST(CAST(s AS STRUCT<t: TIMESTAMP_NTZ>).t AS STRING) AS pq_st_ntz,
          CAST(s AS STRUCT<t: STRING>).t AS pq_st_str,
          CAST(CAST(a AS ARRAY<TIMESTAMP_NTZ>)[0] AS STRING) AS pq_arr_ntz,
          CAST(a AS ARRAY<STRING>)[0] AS pq_arr_str,
          CAST(CAST(m AS MAP<STRING, TIMESTAMP_NTZ>)['k'] AS STRING) AS pq_map_ntz,
          CAST(m AS MAP<STRING, STRING>)['k'] AS pq_map_str
        FROM tz_nested_outbound_pq
        """
      Then query result
        | lit_st_ntz                 | lit_st_str                 | pq_st_ntz     | pq_st_str     | pq_arr_ntz    | pq_arr_str    | pq_map_ntz    | pq_map_str    |
        | 2024-07-15 12:34:56.789123 | 2024-07-15 12:34:56.789123 | <pq_wall_str> | <pq_wall_str> | <pq_wall_str> | <pq_wall_str> | <pq_wall_str> | <pq_wall_str> |

      Examples:
        | zone             | pq_wall_str                |
        | America/New_York | 2024-07-15 12:34:56.789123 |
        | SystemV/EST5EDT  | 2024-07-15 12:34:56.789123 |
        | +05:30:45        | 2024-07-15 22:05:41.789123 |

    @spark-4
    Scenario Outline: Nested non-ANSI CAST from STRING to TIMESTAMP returns NULL on invalid elements under <zone>
      Given config spark.sql.ansi.enabled = false
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE '<zone>'
        """
      When query
        """
        SELECT
          CAST(transform(CAST(array('2024-01-15 00:30:00', 'bad') AS ARRAY<TIMESTAMP>), x -> unix_seconds(x)) AS STRING) AS arr_epochs,
          unix_seconds(CAST(named_struct('ok', '2024-01-15 00:30:00', 'bad', 'bad') AS STRUCT<ok: TIMESTAMP, bad: TIMESTAMP>).ok) AS st_ok,
          CAST(named_struct('ok', '2024-01-15 00:30:00', 'bad', 'bad') AS STRUCT<ok: TIMESTAMP, bad: TIMESTAMP>).bad AS st_bad,
          unix_seconds(CAST(map('ok', '2024-01-15 00:30:00', 'bad', 'bad') AS MAP<STRING, TIMESTAMP>)['ok']) AS map_ok,
          CAST(map('ok', '2024-01-15 00:30:00', 'bad', 'bad') AS MAP<STRING, TIMESTAMP>)['bad'] AS map_bad
        """
      Then query result
        | arr_epochs        | st_ok      | st_bad | map_ok     | map_bad |
        | [<epoch>, null]   | <epoch>    | NULL   | <epoch>    | NULL    |

      Examples:
        | zone             | epoch      |
        | UTC              | 1705278600 |
        | America/New_York | 1705296600 |
        | SystemV/EST5EDT  | 1705296600 |

    @sail-only
    @spark-4
    Scenario Outline: Non-ANSI UNION ALL and CASE implicit nested STRING to TIMESTAMP coercion yields NULL elements under <zone>
      Given config spark.sql.ansi.enabled = false
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE '<zone>'
        """
      When query
        """
        SELECT id, CAST(transform(a, x -> unix_seconds(x)) AS STRING) AS arr_epochs
        FROM (
          SELECT 1 AS id, array(TIMESTAMP '2024-01-15 00:30:00') AS a
          UNION ALL
          SELECT 2 AS id, array('bad') AS a
        )
        ORDER BY id
        """
      Then query result ordered
        | id | arr_epochs |
        | 1  | [<epoch>]  |
        | 2  | [null]     |
      When query
        """
        SELECT id, unix_seconds(s.t) AS st_epoch
        FROM (
          SELECT 1 AS id, named_struct('t', TIMESTAMP '2024-01-15 00:30:00') AS s
          UNION ALL
          SELECT 2 AS id, named_struct('t', 'bad') AS s
        )
        ORDER BY id
        """
      Then query result ordered
        | id | st_epoch |
        | 1  | <epoch>  |
        | 2  | NULL     |
      When query
        """
        SELECT
          id,
          CAST(transform(CASE WHEN id = 0 THEN array(TIMESTAMP '2024-01-15 00:30:00') ELSE array('bad') END, x -> unix_seconds(x)) AS STRING) AS case_arr,
          unix_seconds((CASE WHEN id = 0 THEN named_struct('t', TIMESTAMP '2024-01-15 00:30:00') ELSE named_struct('t', 'bad') END).t) AS case_st
        FROM range(2)
        ORDER BY id
        """
      Then query result ordered
        | id | case_arr  | case_st |
        | 0  | [<epoch>] | <epoch> |
        | 1  | [null]    | NULL    |

      Examples:
        | zone             | epoch      |
        | UTC              | 1705278600 |
        | America/New_York | 1705296600 |
        | SystemV/EST5EDT  | 1705296600 |
        | +05:30:45        | 1705258755 |
