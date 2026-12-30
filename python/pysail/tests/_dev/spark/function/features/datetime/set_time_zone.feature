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
    Scenario Outline: Single-argument unix_timestamp and top-level STRING to TIMESTAMP union coercion honor <zone>
      Given config spark.sql.session.timeZone = UTC
      Given config spark.sql.ansi.enabled = false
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
          unix_timestamp('2024-01-15 00:30:00') AS ut_w,
          unix_timestamp('2024-07-15 00:30:00') AS ut_s,
          unix_timestamp(DATE '2024-01-15') AS ut_dw,
          (
            SELECT c
            FROM (
              SELECT 1 AS id, TIMESTAMP '2024-01-15 00:30:00' AS c
              UNION
              SELECT 2 AS id, 'bad' AS c
            )
            WHERE id = 1
          ) AS u_ts_display_non_ansi,
          (
            SELECT c
            FROM (
              SELECT 1 AS id, TIMESTAMP '2024-01-15 00:30:00' AS c
              UNION
              SELECT 2 AS id, 'bad' AS c
            )
            WHERE id = 2
          ) AS u_bad_non_ansi
        """
      Then query result
        | ut_w   | ut_s   | ut_dw   | u_ts_display_non_ansi | u_bad_non_ansi |
        | <ut_w> | <ut_s> | <ut_dw> | 2024-01-15 00:30:00   | bad            |
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT
          unix_seconds(c) - unix_seconds(TIMESTAMP '2024-01-05 00:00:00') AS u_offset,
          CAST(c AS STRING) AS u_single_digit
        FROM (
          SELECT 1 AS id, TIMESTAMP '2024-01-15 00:30:00' AS c
          UNION ALL
          SELECT 2 AS id, '2024-1-5' AS c
        )
        WHERE id = 2
        """
      Then query result
        | u_offset | u_single_digit      |
        | 0        | 2024-01-05 00:00:00 |

      Examples:
        | zone             | ut_w       | ut_s       | ut_dw      |
        | UTC              | 1705278600 | 1721003400 | 1705276800 |
        | +00:00           | 1705278600 | 1721003400 | 1705276800 |
        | America/New_York | 1705296600 | 1721017800 | 1705294800 |
        | SystemV/EST5EDT  | 1705296600 | 1721017800 | 1705294800 |
        | +05:30:45        | 1705258755 | 1720983555 | 1705256955 |

    @spark-4.1
    Scenario Outline: Post-2099 DST literals and top-level temporal casts round-trip consistently in <zone>
      Given config spark.sql.timeType.enabled = true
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
          unix_seconds(TIMESTAMP '2100-07-15 12:00:00') AS noon_lit,
          (TIMESTAMP '2100-07-15 12:00:00' = CAST('2100-07-15 12:00:00' AS TIMESTAMP)) AS eq_str,
          (TIMESTAMP '2100-07-15 12:00:00' = CAST(TIMESTAMP_NTZ '2100-07-15 12:00:00' AS TIMESTAMP)) AS eq_ntz,
          CAST(TIMESTAMP '2100-07-15 12:00:00' AS STRING) AS lit_str,
          CAST(CAST(TIMESTAMP '2100-07-15 12:34:56' AS TIME) AS STRING) AS lit_time,
          unix_seconds(CAST(DATE '2100-07-15' AS TIMESTAMP)) AS mid_d2ts,
          CAST(CAST(DATE '2100-07-15' AS TIMESTAMP) AS STRING) AS mid_str,
          CAST(CAST('2100-07-15 02:00:00Z' AS TIMESTAMP) AS DATE) AS utc02_date,
          CAST(TRY_CAST(CAST('2100-07-15 02:00:00Z' AS TIMESTAMP) AS DATE) AS STRING) AS utc02_try_date,
          CAST(CAST(CAST('2100-07-15 02:00:00Z' AS TIMESTAMP) AS TIME) AS STRING) AS utc02_time
        """
      Then query result
        | noon_lit   | eq_str | eq_ntz | lit_str             | lit_time | mid_d2ts   | mid_str             | utc02_date   | utc02_try_date | utc02_time   |
        | <noon_lit> | true   | true   | 2100-07-15 12:00:00 | 12:34:56 | <mid_d2ts> | 2100-07-15 00:00:00 | <utc02_date> | <utc02_date>   | <utc02_time> |

      Examples:
        | zone                | noon_lit   | mid_d2ts   | utc02_date | utc02_time |
        | America/Los_Angeles | 4119361200 | 4119318000 | 2100-07-14 | 19:00:00   |
        | America/New_York    | 4119350400 | 4119307200 | 2100-07-14 | 22:00:00   |
        | Europe/London       | 4119332400 | 4119289200 | 2100-07-15 | 03:00:00   |
        | Asia/Gaza           | 4119325200 | 4119282000 | 2100-07-15 | 05:00:00   |
        | PST                 | 4119361200 | 4119318000 | 2100-07-14 | 19:00:00   |
        | SystemV/EST5EDT     | 4119350400 | 4119307200 | 2100-07-14 | 22:00:00   |
        | +05:30:45           | 4119316155 | 4119272955 | 2100-07-15 | 07:30:45   |

    @spark-4
    Scenario: Post-2099 DST transitions, date predicate unwrapping, and midnight fall-back overlap honor Spark rules
      Given variable location for temporary directory set_tz_post_2099_parquet
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        DROP TABLE IF EXISTS set_tz_post_2099_parquet
        """
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement template
        """
        CREATE TABLE set_tz_post_2099_parquet (id INT, ts TIMESTAMP)
        USING parquet LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO set_tz_post_2099_parquet VALUES
          (1, TIMESTAMP '2100-07-15 06:30:00'),
          (2, TIMESTAMP '2100-07-15 07:30:00'),
          (3, TIMESTAMP '2100-07-16 06:30:00'),
          (4, TIMESTAMP '2100-07-16 07:30:00')
        """
      Given statement
        """
        SET TIME ZONE 'America/Los_Angeles'
        """
      When query
        """
        SELECT
          unix_seconds(TIMESTAMP '2100-03-14 02:30:00') AS la_gap_lit,
          CAST(TIMESTAMP '2100-03-14 02:30:00' AS STRING) AS la_gap_str,
          unix_seconds(CAST(TIMESTAMP_NTZ '2100-03-14 02:30:00' AS TIMESTAMP)) AS la_gap_ntz,
          unix_seconds(TIMESTAMP '2100-11-07 01:30:00') AS la_ovl_lit,
          CAST(TIMESTAMP '2100-11-07 01:30:00' AS STRING) AS la_ovl_str,
          unix_seconds(CAST(TIMESTAMP_NTZ '2100-11-07 01:30:00' AS TIMESTAMP)) AS la_ovl_ntz,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_post_2099_parquet WHERE CAST(ts AS DATE) = DATE '2100-07-15' ORDER BY id)) AS direct_ids,
          (SELECT collect_list(id) FROM (SELECT id, d FROM (SELECT id, CAST(ts AS DATE) AS d FROM set_tz_post_2099_parquet) WHERE d = DATE '2100-07-15' ORDER BY id)) AS subq_ids
        """
      Then query result
        | la_gap_lit | la_gap_str          | la_gap_ntz | la_ovl_lit | la_ovl_str          | la_ovl_ntz | direct_ids | subq_ids |
        | 4108703400 | 2100-03-14 03:30:00 | 4108703400 | 4129259400 | 2100-11-07 01:30:00 | 4129259400 | [2, 3]     | [2, 3]   |
      Given statement
        """
        SET TIME ZONE 'Pacific/Auckland'
        """
      When query
        """
        SELECT
          unix_seconds(TIMESTAMP '2101-01-15 12:00:00') AS auck_ep,
          CAST(TIMESTAMP '2101-01-15 12:00:00' AS STRING) AS auck_str,
          (TIMESTAMP '2101-01-15 12:00:00' = CAST('2101-01-15 12:00:00' AS TIMESTAMP)) AS auck_eq
        """
      Then query result
        | auck_ep    | auck_str            | auck_eq |
        | 4135186800 | 2101-01-15 12:00:00 | true    |
      Given statement
        """
        SET TIME ZONE 'America/Havana'
        """
      When query
        """
        SELECT
          unix_seconds(CAST(DATE '2024-11-03' AS TIMESTAMP)) AS hav_d2ts,
          unix_seconds(TRY_CAST(DATE '2024-11-03' AS TIMESTAMP)) AS hav_try_d2ts,
          unix_seconds(CAST(TIMESTAMP_NTZ '2024-11-03 00:00:00' AS TIMESTAMP)) AS hav_ntz2ts
        """
      Then query result
        | hav_d2ts   | hav_try_d2ts | hav_ntz2ts |
        | 1730606400 | 1730606400   | 1730606400 |

    # Spark's `UnwrapCastInBinaryComparison.unwrapDateToTimestamp` optimizer rule unsoundly
    # rewrites `CAST(ts AS DATE)` across midnight-crossing fall-back transitions (`America/St_Johns`
    # `00:01 -> 23:01`) to a single UTC interval; Sail evaluates the disconnected preimage per row.
    @sail-only
    Scenario: Midnight-crossing fall-back transitions evaluate CAST(ts AS DATE) predicates accurately across all operators
      Given variable location for temporary directory set_tz_st_johns_parquet
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        DROP TABLE IF EXISTS set_tz_st_johns_parquet
        """
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement template
        """
        CREATE TABLE set_tz_st_johns_parquet (id INT, ts TIMESTAMP)
        USING parquet LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO set_tz_st_johns_parquet VALUES
          (0, TIMESTAMP '2010-11-05 15:00:00'),
          (1, TIMESTAMP '2010-11-07 02:29:30'),
          (2, TIMESTAMP '2010-11-07 02:30:30'),
          (3, TIMESTAMP '2010-11-07 02:45:00'),
          (4, TIMESTAMP '2010-11-07 03:30:30'),
          (5, TIMESTAMP '2010-11-08 15:00:00')
        """
      Given statement
        """
        SET TIME ZONE 'America/St_Johns'
        """
      When query
        """
        SELECT
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_st_johns_parquet WHERE CAST(ts AS DATE) = DATE '2010-11-06' ORDER BY id)) AS eq_06,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_st_johns_parquet WHERE CAST(ts AS DATE) != DATE '2010-11-06' ORDER BY id)) AS ne_06,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_st_johns_parquet WHERE CAST(ts AS DATE) < DATE '2010-11-06' ORDER BY id)) AS lt_06,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_st_johns_parquet WHERE CAST(ts AS DATE) <= DATE '2010-11-06' ORDER BY id)) AS le_06,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_st_johns_parquet WHERE CAST(ts AS DATE) > DATE '2010-11-06' ORDER BY id)) AS gt_06,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_st_johns_parquet WHERE CAST(ts AS DATE) >= DATE '2010-11-06' ORDER BY id)) AS ge_06,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_st_johns_parquet WHERE CAST(ts AS DATE) = DATE '2010-11-07' ORDER BY id)) AS eq_07,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_st_johns_parquet WHERE CAST(ts AS DATE) != DATE '2010-11-07' ORDER BY id)) AS ne_07,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_st_johns_parquet WHERE CAST(ts AS DATE) < DATE '2010-11-07' ORDER BY id)) AS lt_07,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_st_johns_parquet WHERE CAST(ts AS DATE) <= DATE '2010-11-07' ORDER BY id)) AS le_07,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_st_johns_parquet WHERE CAST(ts AS DATE) > DATE '2010-11-07' ORDER BY id)) AS gt_07,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_st_johns_parquet WHERE CAST(ts AS DATE) >= DATE '2010-11-07' ORDER BY id)) AS ge_07
        """
      Then query result
        | eq_06  | ne_06        | lt_06 | le_06     | gt_06     | ge_06           | eq_07  | ne_07        | lt_07     | le_07           | gt_07 | ge_07     |
        | [1, 3] | [0, 2, 4, 5] | [0]   | [0, 1, 3] | [2, 4, 5] | [1, 2, 3, 4, 5] | [2, 4] | [0, 1, 3, 5] | [0, 1, 3] | [0, 1, 2, 3, 4] | [5]   | [2, 4, 5] |

    @spark-4.1
    Scenario: Correlated subqueries decorrelate session-timezone temporal casts across non-UTC zones
      Given variable loc_tz_sq_o for temporary directory tz_corr_sq_outer
      Given variable loc_tz_sq_i for temporary directory tz_corr_sq_inner
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        DROP TABLE IF EXISTS tz_corr_sq_outer
        """
      Given final statement
        """
        DROP TABLE IF EXISTS tz_corr_sq_inner
        """
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement template
        """
        CREATE TABLE tz_corr_sq_outer (
          id INT,
          v INT,
          d DATE,
          t3 TIME(3),
          ntz TIMESTAMP_NTZ,
          ts TIMESTAMP,
          ts_str STRING
        ) USING parquet LOCATION {{ loc_tz_sq_o.sql }}
        """
      Given statement template
        """
        CREATE TABLE tz_corr_sq_inner (
          v INT,
          ts TIMESTAMP,
          ntz TIMESTAMP_NTZ
        ) USING parquet LOCATION {{ loc_tz_sq_i.sql }}
        """
      Given statement
        """
        SET TIME ZONE 'America/Los_Angeles'
        """
      Given statement
        """
        INSERT INTO tz_corr_sq_outer VALUES
          (1, 10, DATE '2024-07-15', CAST(TIME '01:30:00.123' AS TIME(3)), TIMESTAMP_NTZ '2024-07-15 01:30:00.123456', TIMESTAMP '2024-07-15 01:30:00.123456', '2024-07-15 01:30:00.123456'),
          (2, 50, DATE '2024-07-16', CAST(TIME '05:00:00.456' AS TIME(3)), TIMESTAMP_NTZ '2024-07-16 05:00:00.456789', TIMESTAMP '2024-07-16 05:00:00.456789', '2024-07-16 05:00:00.456789')
        """
      Given statement
        """
        INSERT INTO tz_corr_sq_inner VALUES
          (10, TIMESTAMP '2024-07-15 01:30:00.123456', TIMESTAMP_NTZ '2024-07-15 01:30:00.123456'),
          (20, TIMESTAMP '2024-07-15 23:30:00.000000', TIMESTAMP_NTZ '2024-07-15 23:30:00.000000'),
          (50, TIMESTAMP '2024-07-16 05:00:00.456789', TIMESTAMP_NTZ '2024-07-16 05:00:00.456789')
        """
      When query
        """
        SELECT o.id
        FROM tz_corr_sq_outer o
        WHERE EXISTS (
          SELECT 1 FROM tz_corr_sq_inner i
          WHERE CAST(i.ts AS DATE) = o.d
          HAVING COUNT(*) = 2
        )
        ORDER BY o.id
        """
      Then query result
        | id |
        | 1  |
      When query
        """
        SELECT o.id
        FROM tz_corr_sq_outer o
        WHERE o.v IN (
          SELECT MIN(i.v) FROM tz_corr_sq_inner i
          WHERE CAST(i.ts AS DATE) = o.d
          GROUP BY CAST(i.ts AS DATE)
        )
        ORDER BY o.id
        """
      Then query result
        | id |
        | 1  |
        | 2  |
      When query
        """
        SELECT
          o.id,
          (
            SELECT SUM(w.rn)
            FROM (SELECT v, ts, ROW_NUMBER() OVER (ORDER BY v) AS rn FROM tz_corr_sq_inner) w
            WHERE CAST(w.ts AS DATE) = o.d
          ) AS sq_win_date_la,
          (
            SELECT SUM(w.rn)
            FROM (SELECT v, ts, ROW_NUMBER() OVER (ORDER BY v) AS rn FROM tz_corr_sq_inner) w
            WHERE CAST(w.ts AS TIME(3)) = o.t3
          ) AS sq_win_time3_la,
          (
            SELECT SUM(u.v)
            FROM (SELECT v, ts FROM tz_corr_sq_inner UNION ALL SELECT v, ts FROM tz_corr_sq_inner) u
            WHERE CAST(u.ts AS DATE) = o.d
          ) AS sq_union_date_la,
          (
            SELECT MIN(i.v) FROM tz_corr_sq_inner i
            WHERE CAST(i.ts AS DATE) = o.d
            GROUP BY CAST(i.ts AS DATE)
          ) AS sq_gb_date_la,
          (
            SELECT SUM(i.v) FROM tz_corr_sq_inner i
            WHERE CAST(i.ts AS TIMESTAMP_NTZ) = o.ntz
          ) AS sq_ts_to_ntz_la,
          (
            SELECT SUM(i.v) FROM tz_corr_sq_inner i
            WHERE CAST(i.ntz AS TIMESTAMP) = o.ts
          ) AS sq_ntz_to_ts_la,
          (
            SELECT SUM(i.v) FROM tz_corr_sq_inner i
            WHERE CAST(i.ts AS STRING) = o.ts_str
          ) AS sq_ts_to_str_la,
          lat.lat_date_sum
        FROM tz_corr_sq_outer o,
        LATERAL (
          SELECT SUM(i.v) AS lat_date_sum
          FROM tz_corr_sq_inner i
          WHERE CAST(i.ts AS DATE) = o.d
        ) lat
        ORDER BY o.id
        """
      Then query result
        | id | sq_win_date_la | sq_win_time3_la | sq_union_date_la | sq_gb_date_la | sq_ts_to_ntz_la | sq_ntz_to_ts_la | sq_ts_to_str_la | lat_date_sum |
        | 1  | 3              | 1               | 60               | 10            | 10              | 10              | 10              | 30           |
        | 2  | 3              | 3               | 100              | 50            | 50              | 50              | 50              | 50           |
      Given statement
        """
        SET TIME ZONE 'SystemV/EST5EDT'
        """
      When query
        """
        SELECT
          o.id,
          (
            SELECT COUNT(*) FROM tz_corr_sq_inner i
            WHERE CAST(i.ts AS DATE) = o.d
          ) AS cnt_est,
          (
            SELECT SUM(i.v) FROM tz_corr_sq_inner i
            WHERE CAST(i.ts AS TIME(3)) = CAST(TIME '04:30:00.123' AS TIME(3))
              AND CAST(i.ts AS DATE) = o.d
          ) AS sum_time3_est
        FROM tz_corr_sq_outer o
        ORDER BY o.id
        """
      Then query result
        | id | cnt_est | sum_time3_est |
        | 1  | 1       | 10            |
        | 2  | 2       | NULL          |
      Given statement
        """
        SET TIME ZONE '+05:30:45'
        """
      When query
        """
        SELECT
          o.id,
          (
            SELECT SUM(i.v) FROM tz_corr_sq_inner i
            WHERE CAST(i.ts AS TIME(3)) = CAST(TIME '14:00:45.123' AS TIME(3))
              AND CAST(i.ts AS DATE) = o.d
          ) AS sum_submin
        FROM tz_corr_sq_outer o
        ORDER BY o.id
        """
      Then query result
        | id | sum_submin |
        | 1  | 10         |
        | 2  | NULL       |

    @spark-4.1
    Scenario: Correlated non-UTC temporal cast subqueries decorrelate with correlated HAVING, seeded rand, and nested subqueries
      Given variable loc_tz_adv_o for temporary directory tz_corr_adv_outer
      Given variable loc_tz_adv_i for temporary directory tz_corr_adv_inner
      Given variable loc_tz_adv_a for temporary directory tz_corr_adv_allow
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        DROP TABLE IF EXISTS tz_corr_adv_outer
        """
      Given final statement
        """
        DROP TABLE IF EXISTS tz_corr_adv_inner
        """
      Given final statement
        """
        DROP TABLE IF EXISTS tz_corr_adv_allow
        """
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement template
        """
        CREATE TABLE tz_corr_adv_outer (oid INT, d DATE, b INT)
        USING parquet LOCATION {{ loc_tz_adv_o.sql }}
        """
      Given statement template
        """
        CREATE TABLE tz_corr_adv_inner (iid INT, ts TIMESTAMP, v INT)
        USING parquet LOCATION {{ loc_tz_adv_i.sql }}
        """
      Given statement template
        """
        CREATE TABLE tz_corr_adv_allow (iid INT, k INT)
        USING parquet LOCATION {{ loc_tz_adv_a.sql }}
        """
      Given statement
        """
        SET TIME ZONE 'America/Los_Angeles'
        """
      Given statement
        """
        INSERT INTO tz_corr_adv_outer VALUES
          (1, DATE '2020-05-01', 5),
          (2, DATE '2020-05-02', 5)
        """
      Given statement
        """
        INSERT INTO tz_corr_adv_inner VALUES
          (1, TIMESTAMP '2020-05-01 23:30:00', 10)
        """
      Given statement
        """
        INSERT INTO tz_corr_adv_allow VALUES (1, 1)
        """
      When query
        """
        SELECT
          o.oid,
          (
            SELECT SUM(i.v)
            FROM tz_corr_adv_inner i
            WHERE CAST(i.ts AS DATE) = o.d
            HAVING SUM(i.v) > o.b
          ) AS sq_having,
          (
            SELECT SUM(i.v)
            FROM tz_corr_adv_inner i
            WHERE CAST(i.ts AS DATE) = o.d
            GROUP BY CAST(i.ts AS DATE)
            HAVING SUM(i.v) > o.b
          ) AS sq_gb_having,
          (
            SELECT COUNT(r)
            FROM (
              SELECT i.ts, rand(42) AS r
              FROM tz_corr_adv_inner i
              WHERE CAST(i.ts AS DATE) = o.d
            ) s
          ) AS sq_rand_cnt,
          lat.lat_having
        FROM tz_corr_adv_outer o
        LEFT JOIN LATERAL (
          SELECT SUM(i.v) AS lat_having
          FROM tz_corr_adv_inner i
          WHERE CAST(i.ts AS DATE) = o.d
          HAVING SUM(i.v) > o.b
        ) lat ON TRUE
        ORDER BY o.oid
        """
      Then query result
        | oid | sq_having | sq_gb_having | sq_rand_cnt | lat_having |
        | 1   | 10        | 10           | 1           | 10         |
        | 2   | NULL      | NULL         | 0           | NULL       |
      When query
        """
        SELECT o.oid
        FROM tz_corr_adv_outer o
        WHERE EXISTS (
          SELECT 1
          FROM (
            SELECT i.ts, rand(42) AS r
            FROM tz_corr_adv_inner i
            WHERE CAST(i.ts AS DATE) = o.d
          ) s
          HAVING SUM(r) > -100
        )
        ORDER BY o.oid
        """
      Then query result
        | oid |
        | 1   |
      When query
        """
        SELECT o.oid
        FROM tz_corr_adv_outer o
        WHERE EXISTS (
          SELECT 1
          FROM tz_corr_adv_inner i
          WHERE CAST(i.ts AS DATE) = o.d
            AND i.iid IN (SELECT k FROM tz_corr_adv_allow)
          HAVING SUM(i.v) > o.b
        )
        ORDER BY o.oid
        """
      Then query result
        | oid |
        | 1   |
      When query
        """
        SELECT o.oid
        FROM tz_corr_adv_outer o
        WHERE EXISTS (
          SELECT 1
          FROM tz_corr_adv_inner i
          WHERE CAST(i.ts AS DATE) = o.d
            AND EXISTS (SELECT 1 FROM tz_corr_adv_allow a WHERE a.k = i.iid)
          HAVING SUM(i.v) > o.b
        )
        ORDER BY o.oid
        """
      Then query result
        | oid |
        | 1   |
      When query
        """
        SELECT o.oid
        FROM tz_corr_adv_outer o
        WHERE EXISTS (
          SELECT 1
          FROM tz_corr_adv_inner i
          WHERE CAST(i.ts AS DATE) = o.d
            AND i.v > (SELECT MAX(k) FROM tz_corr_adv_allow)
          HAVING SUM(i.v) > 0
        )
        ORDER BY o.oid
        """
      Then query result
        | oid |
        | 1   |
      When query
        """
        SELECT o.oid
        FROM tz_corr_adv_outer o
        WHERE EXISTS (
          SELECT 1
          FROM tz_corr_adv_inner i
          WHERE CAST(i.ts AS DATE) = o.d
            AND i.v > (SELECT MAX(a.k) FROM tz_corr_adv_allow a WHERE a.iid = i.iid)
          HAVING SUM(i.v) > 0
        )
        ORDER BY o.oid
        """
      Then query result
        | oid |
        | 1   |
      When query
        """
        SELECT o.oid
        FROM tz_corr_adv_outer o
        WHERE o.oid < (
          SELECT SUM(i.v)
          FROM tz_corr_adv_inner i
          WHERE CAST(i.ts AS DATE) = o.d
            AND i.v > (SELECT MAX(a.k) FROM tz_corr_adv_allow a WHERE a.iid = i.iid)
        )
        ORDER BY o.oid
        """
      Then query result
        | oid |
        | 1   |
      When query
        """
        SELECT o.oid
        FROM tz_corr_adv_outer o
        WHERE o.b IN (
          SELECT SUM(i.v) - 5
          FROM tz_corr_adv_inner i
          WHERE CAST(i.ts AS DATE) = o.d
          HAVING SUM(i.v) > o.b
        )
        ORDER BY o.oid
        """
      Then query result
        | oid |
        | 1   |

    @sail-only
    @spark-4.1
    Scenario: Correlated LATERAL non-UTC temporal cast subquery decorrelates with seeded rand
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE 'America/Los_Angeles'
        """
      When query
        """
        WITH outer_t AS (
          SELECT 1 AS oid, DATE '2020-05-01' AS d
          UNION ALL
          SELECT 2 AS oid, DATE '2020-05-02' AS d
        ),
        inner_t AS (
          SELECT TIMESTAMP '2020-05-01 23:30:00' AS ts
        )
        SELECT o.oid, lat.cnt
        FROM outer_t o
        LEFT JOIN LATERAL (
          SELECT COUNT(r) AS cnt
          FROM (
            SELECT i.ts, rand(42) AS r
            FROM inner_t i
            WHERE CAST(i.ts AS DATE) = o.d
          ) s
        ) lat ON TRUE
        ORDER BY o.oid
        """
      Then query result
        | oid | cnt |
        | 1   | 1   |
        | 2   | 0   |

    @spark-4.1
    Scenario: Correlated non-UTC temporal cast subqueries decorrelate with volatile inner scalar subqueries and mark joins
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE 'America/Los_Angeles'
        """
      When query
        """
        WITH outer_t AS (
          SELECT * FROM VALUES
            (1, DATE '2024-03-09', TIMESTAMP '2024-03-09 00:00:00'),
            (2, DATE '2024-03-10', TIMESTAMP '2024-03-10 00:00:00')
          AS t(id, d, ts)
        ),
        mid_t AS (
          SELECT * FROM VALUES
            (101, 10, TIMESTAMP_SECONDS(1710052200), DATE '2024-03-09', 100),
            (102, 10, TIMESTAMP_SECONDS(1710052200), DATE '2024-03-09', 50)
          AS t(id, k, ts, d, v)
        ),
        inner_t AS (
          SELECT * FROM VALUES
            (101, 10, 40),
            (102, 20, 45)
          AS t(m_id, k, v)
        )
        SELECT
          o.id,
          (
            SELECT SUM(m.v)
            FROM mid_t m
            WHERE CAST(m.ts AS DATE) = o.d
              AND m.v >= (SELECT MIN(i.v) FROM inner_t i WHERE rand() >= 0.0)
          ) AS uncorr_rand_sum,
          (
            SELECT SUM(m.v)
            FROM mid_t m
            WHERE CAST(m.ts AS DATE) = o.d
              AND m.v >= (SELECT COALESCE(MIN(i.v), 0) FROM inner_t i WHERE i.m_id = m.id AND rand() >= 0.0)
          ) AS local_rand_sum,
          (
            SELECT SUM(CASE WHEN m.k IN (SELECT i.k FROM inner_t i) THEN m.v ELSE 0 END)
            FROM mid_t m
            WHERE CAST(m.d AS TIMESTAMP) = o.ts
          ) AS mark_in_sum,
          (
            SELECT SUM(sub.val)
            FROM (
              SELECT CASE WHEN EXISTS (SELECT 1 FROM inner_t i WHERE i.m_id = m.id AND i.k = 10) THEN m.v ELSE 0 END AS val
              FROM mid_t m
              WHERE CAST(m.d AS TIMESTAMP) = o.ts
            ) sub
          ) AS mark_exists_sum,
          lat.lat_mark_sum
        FROM outer_t o
        LEFT JOIN LATERAL (
          SELECT SUM(CASE WHEN m.k IN (SELECT i.k FROM inner_t i) THEN m.v ELSE 0 END) AS lat_mark_sum
          FROM mid_t m
          WHERE CAST(m.d AS TIMESTAMP) = o.ts
        ) lat ON TRUE
        ORDER BY o.id
        """
      Then query result
        | id | uncorr_rand_sum | local_rand_sum | mark_in_sum | mark_exists_sum | lat_mark_sum |
        | 1  | 150             | 150            | 150         | 100             | 150          |
        | 2  | NULL            | NULL           | NULL        | NULL            | NULL         |
      When query
        """
        WITH outer_t AS (
          SELECT * FROM VALUES
            (1, TIMESTAMP '2024-03-09 00:00:00'),
            (2, TIMESTAMP '2024-03-10 00:00:00')
          AS t(id, ts)
        ),
        mid_t AS (
          SELECT * FROM VALUES
            (10, DATE '2024-03-09', 100),
            (10, DATE '2024-03-09', 50)
          AS t(k, d, v)
        ),
        inner_t AS (
          SELECT * FROM VALUES (10) AS t(k)
        )
        SELECT o.id
        FROM outer_t o
        WHERE EXISTS (
          SELECT 1
          FROM mid_t m
          WHERE CAST(m.d AS TIMESTAMP) = o.ts
          HAVING SUM(CASE WHEN m.k IN (SELECT i.k FROM inner_t i) THEN m.v ELSE 0 END) > 120
        )
        ORDER BY o.id
        """
      Then query result
        | id |
        | 1  |

    @spark-4.1
    Scenario: Correlated non-UTC temporal cast subqueries decorrelate with non-aggregate inner scalar subqueries and volatile predicate joins
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE 'America/Los_Angeles'
        """
      When query
        """
        WITH outer_t AS (
          SELECT * FROM VALUES
            (1, DATE '2024-03-09', TIMESTAMP_SECONDS(1709971200)),
            (2, DATE '2024-03-10', TIMESTAMP_SECONDS(1710057600))
          AS t(id, d, ts)
        ),
        mid_t AS (
          SELECT * FROM VALUES
            (101, 10, TIMESTAMP_SECONDS(1710052200), DATE '2024-03-09', 100),
            (102, 20, TIMESTAMP_SECONDS(1710052200), DATE '2024-03-09', 50)
          AS t(id, k, ts, d, v)
        ),
        inner_t AS (
          SELECT * FROM VALUES (101, 10, 40) AS t(m_id, k, v)
        )
        SELECT
          o.id,
          (
            SELECT SUM(m.v)
            FROM mid_t m
            WHERE CAST(m.d AS TIMESTAMP) = o.ts
              AND m.v >= COALESCE((SELECT i.v FROM inner_t i WHERE i.m_id = m.id), 0)
          ) AS det_noagg_scalar,
          (
            SELECT SUM(sub.val)
            FROM (
              SELECT CASE WHEN m.k IN (SELECT i.k FROM inner_t i WHERE rand() >= 0.0) THEN m.v ELSE 0 END AS val
              FROM mid_t m
              WHERE CAST(m.d AS TIMESTAMP) = o.ts
            ) sub
          ) AS proj_in_rand,
          (
            SELECT SUM(sub.val)
            FROM (
              SELECT CASE WHEN EXISTS (SELECT 1 FROM inner_t i WHERE i.m_id = m.id AND rand() >= 0.0) THEN m.v ELSE 0 END AS val
              FROM mid_t m
              WHERE CAST(m.d AS TIMESTAMP) = o.ts
            ) sub
          ) AS proj_exists_rand,
          (
            SELECT SUM(m.v)
            FROM mid_t m
            WHERE CAST(m.ts AS DATE) = o.d
              AND EXISTS (SELECT 1 FROM inner_t i WHERE i.m_id = m.id AND rand() >= 0.0)
          ) AS ts2d_exists_rand,
          (
            SELECT SUM(m.v)
            FROM mid_t m
            WHERE CAST(m.ts AS DATE) = o.d
              AND m.k IN (SELECT i.k FROM inner_t i WHERE rand() >= 0.0)
          ) AS ts2d_in_rand,
          (
            SELECT SUM(m.v)
            FROM mid_t m
            WHERE CAST(m.d AS TIMESTAMP) = o.ts
              AND rand() >= 0.0
          ) AS direct_rand,
          lat_noagg.r AS lat_noagg_scalar
        FROM outer_t o
        LEFT JOIN LATERAL (
          SELECT SUM(m.v) AS r
          FROM mid_t m
          WHERE CAST(m.d AS TIMESTAMP) = o.ts
            AND m.v >= COALESCE((SELECT i.v FROM inner_t i WHERE i.m_id = m.id), 0)
        ) lat_noagg ON TRUE
        ORDER BY o.id
        """
      Then query result
        | id | det_noagg_scalar | proj_in_rand | proj_exists_rand | ts2d_exists_rand | ts2d_in_rand | direct_rand | lat_noagg_scalar |
        | 1  | 150              | 100          | 100              | 100              | 100          | 150         | 150              |
        | 2  | NULL             | NULL         | NULL             | NULL             | NULL         | NULL        | NULL             |
      When query
        """
        WITH outer_t AS (
          SELECT * FROM VALUES
            (1, TIMESTAMP_SECONDS(1709971200)),
            (2, TIMESTAMP_SECONDS(1710057600))
          AS t(id, ts)
        ),
        mid_t AS (
          SELECT * FROM VALUES
            (101, 10, DATE '2024-03-09', 100),
            (102, 20, DATE '2024-03-09', 50)
          AS t(id, k, d, v)
        ),
        inner_t AS (
          SELECT * FROM VALUES (101, 10, 40) AS t(m_id, k, v)
        )
        SELECT o.id
        FROM outer_t o
        WHERE EXISTS (
          SELECT 1
          FROM (
            SELECT CASE WHEN m.k IN (SELECT i.k FROM inner_t i WHERE rand() >= 0.0) THEN m.v ELSE 0 END AS val
            FROM mid_t m
            WHERE CAST(m.d AS TIMESTAMP) = o.ts
          ) sub
          HAVING SUM(sub.val) = 100
        )
          AND 150 IN (
            SELECT SUM(m.v)
            FROM mid_t m
            WHERE CAST(m.d AS TIMESTAMP) = o.ts
              AND rand() >= 0.0
          )
        ORDER BY o.id
        """
      Then query result
        | id |
        | 1  |

    @sail-only
    @spark-4.1
    Scenario: Correlated non-UTC temporal cast subqueries decorrelate with inline volatile IN aggregates and volatile LATERAL joins
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE 'America/Los_Angeles'
        """
      When query
        """
        WITH outer_t AS (
          SELECT * FROM VALUES
            (1, TIMESTAMP_SECONDS(1709971200)),
            (2, TIMESTAMP_SECONDS(1710057600))
          AS t(id, ts)
        ),
        mid_t AS (
          SELECT * FROM VALUES
            (101, 10, DATE '2024-03-09', 100),
            (102, 20, DATE '2024-03-09', 50)
          AS t(id, k, d, v)
        ),
        inner_t AS (
          SELECT * FROM VALUES (101, 10, 40) AS t(m_id, k, v)
        )
        SELECT
          o.id,
          (
            SELECT SUM(CASE WHEN m.k IN (SELECT i.k FROM inner_t i WHERE rand() >= 0.0) THEN m.v ELSE 0 END)
            FROM mid_t m
            WHERE CAST(m.d AS TIMESTAMP) = o.ts
          ) AS inline_in_rand,
          lat_ex.r AS lat_exists_rand,
          lat_in.r AS lat_in_rand,
          lat_dir.r AS lat_direct_rand
        FROM outer_t o
        LEFT JOIN LATERAL (
          SELECT SUM(m.v) AS r
          FROM mid_t m
          WHERE CAST(m.d AS TIMESTAMP) = o.ts
            AND EXISTS (SELECT 1 FROM inner_t i WHERE i.m_id = m.id AND rand() >= 0.0)
        ) lat_ex ON TRUE
        LEFT JOIN LATERAL (
          SELECT SUM(CASE WHEN m.k IN (SELECT i.k FROM inner_t i WHERE rand() >= 0.0) THEN m.v ELSE 0 END) AS r
          FROM mid_t m
          WHERE CAST(m.d AS TIMESTAMP) = o.ts
        ) lat_in ON TRUE
        LEFT JOIN LATERAL (
          SELECT SUM(m.v) AS r
          FROM mid_t m
          WHERE CAST(m.d AS TIMESTAMP) = o.ts
            AND rand() >= 0.0
        ) lat_dir ON TRUE
        ORDER BY o.id
        """
      Then query result
        | id | inline_in_rand | lat_exists_rand | lat_in_rand | lat_direct_rand |
        | 1  | 100            | 100             | 100         | 150             |
        | 2  | NULL           | NULL            | NULL        | NULL            |

    @spark-4.1
    Scenario: Unliftable correlated non-UTC temporal cast subquery with preserved join fails cleanly without stale schema error
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE 'America/Los_Angeles'
        """
      When query
        """
        WITH outer_t AS (
          SELECT * FROM VALUES (1, TIMESTAMP_SECONDS(1709971200)) AS t(id, ts)
        ),
        mid_t AS (
          SELECT * FROM VALUES
            (101, 10, DATE '2024-03-09', 100),
            (102, 10, DATE '2024-03-09', 50)
          AS t(id, k, d, v)
        ),
        inner_t AS (
          SELECT * FROM VALUES (101, 10) AS t(m_id, k)
        )
        SELECT
          o.id,
          (
            SELECT SUM(m.v)
            FROM mid_t m
            WHERE CAST(m.d AS TIMESTAMP) = o.ts
              AND m.k IN (SELECT i.k FROM inner_t i)
            GROUP BY m.id
          ) AS r
        FROM outer_t o
        """
      Then query error (?i)(non-correlated columns|MORE_THAN_ONE_ROW|more than one row)

    @spark-4.1
    Scenario: Correlated non-UTC DATE to TIMESTAMP upcast subqueries decorrelate with volatile and seeded outer operands
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE 'America/Los_Angeles'
        """
      When query
        """
        WITH outer_t AS (
          SELECT * FROM VALUES
            (1, TIMESTAMP_SECONDS(1709971200)),
            (2, TIMESTAMP_SECONDS(1710057600)),
            (3, TIMESTAMP_SECONDS(1710144000))
          AS t(id, ts)
        ),
        mid_t AS (
          SELECT * FROM VALUES
            (101, DATE '2024-03-09', 100),
            (102, DATE '2024-03-09', 50),
            (103, DATE '2024-03-10', 25)
          AS t(id, d, v)
        ),
        mid_1row AS (
          SELECT * FROM VALUES
            (101, DATE '2024-03-09', 100),
            (103, DATE '2024-03-10', 25)
          AS t(id, d, v)
        )
        SELECT
          o.id,
          (
            SELECT SUM(m.v)
            FROM mid_t m
            WHERE CAST(m.d AS TIMESTAMP) = CASE WHEN rand() >= 0.0 THEN o.ts ELSE o.ts END
          ) AS agg_rand,
          (
            SELECT SUM(m.v)
            FROM mid_t m
            WHERE CAST(m.d AS TIMESTAMP) = IF(uuid() != '', o.ts, o.ts)
          ) AS agg_uuid,
          (
            SELECT SUM(m.v)
            FROM mid_t m
            WHERE CAST(m.d AS TIMESTAMP) = CASE WHEN rand(42) >= 0.0 THEN o.ts ELSE o.ts END
          ) AS agg_rand42,
          (
            SELECT m.v
            FROM mid_1row m
            WHERE CAST(m.d AS TIMESTAMP) = CASE WHEN rand() >= 0.0 THEN o.ts ELSE o.ts END
          ) AS noagg_rand,
          (
            SELECT m.v
            FROM mid_1row m
            WHERE CAST(m.d AS TIMESTAMP) = CASE WHEN rand(42) >= 0.0 THEN o.ts ELSE o.ts END
          ) AS noagg_rand42
        FROM outer_t o
        WHERE EXISTS (
          SELECT 1
          FROM mid_t m
          WHERE CAST(m.d AS TIMESTAMP) = CASE WHEN rand() >= 0.0 THEN o.ts ELSE o.ts END
          HAVING SUM(m.v) > 0
        )
        ORDER BY o.id
        """
      Then query result
        | id | agg_rand | agg_uuid | agg_rand42 | noagg_rand | noagg_rand42 |
        | 1  | 150      | 150      | 150        | 100        | 100          |
        | 2  | 25       | 25       | 25         | 25         | 25           |
      When query
        """
        WITH outer_t AS (
          SELECT * FROM VALUES
            (1, TIMESTAMP_SECONDS(1709971200)),
            (2, TIMESTAMP_SECONDS(1710057600)),
            (3, TIMESTAMP_SECONDS(1710144000))
          AS t(id, ts)
        ),
        mid_t AS (
          SELECT * FROM VALUES
            (101, DATE '2024-03-09', 100),
            (102, DATE '2024-03-09', 50),
            (103, DATE '2024-03-10', 25)
          AS t(id, d, v)
        )
        SELECT o.id
        FROM outer_t o
        WHERE 150 IN (
          SELECT SUM(m.v)
          FROM mid_t m
          WHERE CAST(m.d AS TIMESTAMP) = CASE WHEN rand(42) >= 0.0 THEN o.ts ELSE o.ts END
        )
        ORDER BY o.id
        """
      Then query result
        | id |
        | 1  |

    @spark-4.1
    Scenario: Nested LATERAL and LEFT JOIN LATERAL subqueries decorrelate with outer non-UTC temporal cast keys
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE 'America/Los_Angeles'
        """
      When query
        """
        WITH outer_t AS (
          SELECT * FROM VALUES
            (1, DATE '2024-03-09', TIMESTAMP_SECONDS(1709971200)),
            (2, DATE '2024-03-10', TIMESTAMP_SECONDS(1710057600)),
            (3, DATE '2024-03-11', TIMESTAMP_SECONDS(1710144000))
          AS t(id, d, ts)
        ),
        mid_t AS (
          SELECT * FROM VALUES
            (101, DATE '2024-03-09', TIMESTAMP '2024-03-09 00:00:00', 100),
            (103, DATE '2024-03-10', TIMESTAMP '2024-03-10 00:00:00', 25)
          AS t(id, d, ts, v)
        ),
        inner_t AS (
          SELECT * FROM VALUES
            (101, DATE '2024-03-09', 40),
            (101, DATE '2024-03-09', 30),
            (103, DATE '2024-03-10', 15)
          AS t(m_id, d, v)
        )
        SELECT o.id, lat_plain.s_plain, lat_dbl.s_dbl, lat_der.s_der
        FROM outer_t o
        LEFT JOIN LATERAL (
          SELECT SUM(m.v + COALESCE(lat_i.iv, 0)) AS s_plain
          FROM mid_t m
          LEFT JOIN LATERAL (
            SELECT SUM(i.v) AS iv
            FROM inner_t i
            WHERE i.m_id = m.id
          ) lat_i ON TRUE
          WHERE CAST(m.d AS TIMESTAMP) = o.ts
        ) lat_plain ON TRUE
        LEFT JOIN LATERAL (
          SELECT SUM(m.v + COALESCE(lat_i.iv, 0)) AS s_dbl
          FROM mid_t m
          LEFT JOIN LATERAL (
            SELECT SUM(i.v) AS iv
            FROM inner_t i
            WHERE CAST(i.d AS TIMESTAMP) = m.ts
          ) lat_i ON TRUE
          WHERE CAST(m.ts AS DATE) = o.d
        ) lat_dbl ON TRUE
        LEFT JOIN LATERAL (
          SELECT SUM(m.v + COALESCE(lat_i.iv, 0)) AS s_der
          FROM (SELECT id, v FROM mid_t WHERE CAST(d AS TIMESTAMP) = o.ts) m
          LEFT JOIN LATERAL (
            SELECT SUM(i.v) AS iv
            FROM inner_t i
            WHERE i.m_id = m.id
          ) lat_i ON TRUE
        ) lat_der ON TRUE
        ORDER BY o.id
        """
      Then query result
        | id | s_plain | s_dbl | s_der |
        | 1  | 170     | 170   | 170   |
        | 2  | 40      | 40    | 40    |
        | 3  | NULL    | NULL  | NULL  |
      When query
        """
        WITH outer_t AS (
          SELECT * FROM VALUES
            (1, DATE '2024-03-09', TIMESTAMP_SECONDS(1709971200)),
            (2, DATE '2024-03-10', TIMESTAMP_SECONDS(1710057600)),
            (3, DATE '2024-03-11', TIMESTAMP_SECONDS(1710144000))
          AS t(id, d, ts)
        ),
        mid_t AS (
          SELECT * FROM VALUES
            (101, DATE '2024-03-09', TIMESTAMP '2024-03-09 00:00:00', 100),
            (103, DATE '2024-03-10', TIMESTAMP '2024-03-10 00:00:00', 25)
          AS t(id, d, ts, v)
        ),
        inner_t AS (
          SELECT * FROM VALUES
            (101, DATE '2024-03-09', 40),
            (101, DATE '2024-03-09', 30),
            (103, DATE '2024-03-10', 15)
          AS t(m_id, d, v)
        )
        SELECT o.id, lat_plain.s_plain, lat_dbl.s_dbl
        FROM outer_t o,
        LATERAL (
          SELECT SUM(m.v + COALESCE(lat_i.iv, 0)) AS s_plain
          FROM mid_t m,
          LATERAL (
            SELECT SUM(i.v) AS iv
            FROM inner_t i
            WHERE i.m_id = m.id
          ) lat_i
          WHERE CAST(m.d AS TIMESTAMP) = o.ts
        ) lat_plain,
        LATERAL (
          SELECT SUM(m.v + COALESCE(lat_i.iv, 0)) AS s_dbl
          FROM mid_t m,
          LATERAL (
            SELECT SUM(i.v) AS iv
            FROM inner_t i
            WHERE CAST(i.d AS TIMESTAMP) = m.ts
          ) lat_i
          WHERE CAST(m.ts AS DATE) = o.d
        ) lat_dbl
        ORDER BY o.id
        """
      Then query result
        | id | s_plain | s_dbl |
        | 1  | 170     | 170   |
        | 2  | 40      | 40    |
        | 3  | NULL    | NULL  |

    @sail-only
    @spark-4.1
    Scenario: Correlated non-UTC DATE to TIMESTAMP upcast LATERAL and dateline-skip collisions preserve single-row aggregation
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE 'America/Los_Angeles'
        """
      When query
        """
        WITH outer_t AS (
          SELECT * FROM VALUES
            (1, TIMESTAMP_SECONDS(1709971200)),
            (2, TIMESTAMP_SECONDS(1710057600)),
            (3, TIMESTAMP_SECONDS(1710144000))
          AS t(id, ts)
        ),
        mid_t AS (
          SELECT * FROM VALUES
            (101, DATE '2024-03-09', 100),
            (102, DATE '2024-03-09', 50),
            (103, DATE '2024-03-10', 25)
          AS t(id, d, v)
        )
        SELECT o.id, lat_rand.s1, lat_seed.s2
        FROM outer_t o
        LEFT JOIN LATERAL (
          SELECT SUM(m.v) AS s1
          FROM mid_t m
          WHERE CAST(m.d AS TIMESTAMP) = CASE WHEN rand() >= 0.0 THEN o.ts ELSE o.ts END
        ) lat_rand ON TRUE
        LEFT JOIN LATERAL (
          SELECT SUM(m.v) AS s2
          FROM mid_t m
          WHERE CAST(m.d AS TIMESTAMP) = CASE WHEN rand(42) >= 0.0 THEN o.ts ELSE o.ts END
        ) lat_seed ON TRUE
        ORDER BY o.id
        """
      Then query result
        | id | s1   | s2   |
        | 1  | 150  | 150  |
        | 2  | 25   | 25   |
        | 3  | NULL | NULL |
      Given statement
        """
        SET TIME ZONE 'Pacific/Apia'
        """
      When query
        """
        WITH outer_t AS (
          SELECT * FROM VALUES
            (1, CAST(DATE '2011-12-30' AS TIMESTAMP)),
            (2, CAST(DATE '2011-12-31' AS TIMESTAMP))
          AS t(id, ts)
        ),
        mid_t AS (
          SELECT * FROM VALUES
            (101, DATE '2011-12-30', 100),
            (102, DATE '2011-12-31', 50)
          AS t(id, d, v)
        )
        SELECT
          o.id,
          (SELECT SUM(m.v) FROM mid_t m WHERE CAST(m.d AS TIMESTAMP) = o.ts) AS det_sum,
          (SELECT SUM(m.v) FROM mid_t m WHERE CAST(m.d AS TIMESTAMP) = CASE WHEN rand() >= 0.0 THEN o.ts ELSE o.ts END) AS vol_sum
        FROM outer_t o
        ORDER BY o.id
        """
      Then query result
        | id | det_sum | vol_sum |
        | 1  | 150     | 150     |
        | 2  | 150     | 150     |

    Scenario: Correlated scalar subqueries with cast-chain keys and ORDER BY, REPARTITION, EXISTS, or GROUP BY DATE
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE 'America/New_York'
        """
      When query
        """
        WITH ts_in AS (
          SELECT * FROM VALUES
            (1, TIMESTAMP '2024-07-15 02:00:00Z', TIMESTAMP_NTZ '2024-07-15 10:00:00', '2024-07-14 22:00:00', CAST(10 AS SMALLINT), 'a', 100),
            (2, TIMESTAMP '2024-07-15 02:00:00Z', TIMESTAMP_NTZ '2024-07-15 10:00:00', '2024-07-14 22:00:00', CAST(10 AS SMALLINT), 'b', 200),
            (3, TIMESTAMP '2024-07-15 20:00:00Z', TIMESTAMP_NTZ '2024-07-16 10:00:00', '2024-07-15 16:00:00', CAST(20 AS SMALLINT), 'c', 300)
          AS t(id, ts, ntz, s_ts, sm_i, tag, v)
        ),
        ts_out AS (
          SELECT * FROM VALUES
            (1, DATE '2024-07-14', TIMESTAMP '2024-07-15 10:00:00', TIMESTAMP '2024-07-14 22:00:00', TIMESTAMP_NTZ '2024-07-14 22:00:00', CAST(10 AS BIGINT), '2024-07-14 22:00:00'),
            (2, DATE '2024-07-15', TIMESTAMP '2024-07-16 10:00:00', TIMESTAMP '2024-07-15 16:00:00', TIMESTAMP_NTZ '2024-07-15 16:00:00', CAST(20 AS BIGINT), '2024-07-15 16:00:00'),
            (3, DATE '2024-07-19', TIMESTAMP '2024-07-19 10:00:00', TIMESTAMP '2024-07-19 10:00:00', TIMESTAMP_NTZ '2024-07-19 10:00:00', CAST(99 AS BIGINT), 'missing'),
            (4, DATE '2024-07-14', TIMESTAMP '2024-07-15 10:00:00', TIMESTAMP '2024-07-14 22:00:00', TIMESTAMP_NTZ '2024-07-14 22:00:00', CAST(10 AS BIGINT), '2024-07-14 22:00:00')
          AS t(id, d, ts, ts_from_s, ntz, big_i, s)
        ),
        flag_t AS (
          SELECT 1 AS c
        )
        SELECT
          o.id,
          CAST((
            SELECT collect_list(s.tag)
            FROM (
              SELECT i.id, i.tag
              FROM ts_in i
              WHERE CAST(CAST(i.sm_i AS INT) AS BIGINT) = o.big_i
              ORDER BY i.id DESC
            ) s
          ) AS STRING) AS r_int_ord,
          CAST((
            SELECT collect_list(s.tag)
            FROM (
              SELECT i.id, i.tag
              FROM ts_in i
              WHERE CAST(i.ts AS STRING) = o.s
              ORDER BY i.id DESC
            ) s
          ) AS STRING) AS r_ts_str_ord,
          (
            SELECT first(s.tag)
            FROM (
              SELECT i.id, i.tag
              FROM ts_in i
              WHERE CAST(i.ntz AS TIMESTAMP) = o.ts
              ORDER BY i.id DESC
            ) s
          ) AS r_ntz_first,
          CAST((
            SELECT collect_list(s.tag)
            FROM (
              SELECT i.id, i.tag
              FROM ts_in i
              WHERE CAST(i.s_ts AS TIMESTAMP) = o.ts_from_s
              ORDER BY i.id DESC
            ) s
          ) AS STRING) AS r_str_ts_ord,
          CAST((
            SELECT collect_list(s.tag)
            FROM (
              SELECT i.id, i.tag
              FROM ts_in i
              WHERE CAST(i.ts AS STRING) = o.s
              SORT BY i.id DESC
            ) s
          ) AS STRING) AS r_sort_by,
          (
            SELECT SUM(s.v)
            FROM (
              SELECT /*+ REPARTITION(2) */ i.id, i.v
              FROM ts_in i
              WHERE CAST(i.ts AS STRING) = o.s
            ) s
          ) AS r_repart,
          (
            SELECT SUM(s2.v + s2.pid * 0)
            FROM (
              SELECT s1.v, spark_partition_id() AS pid
              FROM (
                SELECT i.v
                FROM ts_in i
                WHERE CAST(i.ts AS STRING) = o.s
              ) s1
            ) s2
          ) AS r_pid,
          (
            SELECT CASE WHEN EXISTS (SELECT 1 FROM flag_t) THEN SUM(i.v) ELSE 0 END
            FROM ts_in i
            WHERE CAST(i.ts AS TIMESTAMP_NTZ) = o.ntz
          ) AS r_exists_proj,
          (
            SELECT SUM(i.v)
            FROM ts_in i
            WHERE CAST(i.ts AS DATE) = date_add(o.d, CAST(rand(42) * 0 AS INT))
          ) AS r_seeded_rand
        FROM ts_out o
        ORDER BY o.id
        """
      Then query result
        | id | r_int_ord | r_ts_str_ord | r_ntz_first | r_str_ts_ord | r_sort_by | r_repart | r_pid | r_exists_proj | r_seeded_rand |
        | 1  | [b, a]    | [b, a]       | b           | [b, a]       | [b, a]    | 300      | 300   | 300           | 300           |
        | 2  | [c]       | [c]          | c           | [c]          | [c]       | 300      | 300   | 300           | 300           |
        | 3  | []        | []           | NULL        | []           | []        | NULL     | NULL  | NULL          | NULL          |
        | 4  | [b, a]    | [b, a]       | b           | [b, a]       | [b, a]    | 300      | 300   | 300           | 300           |
      When query
        """
        WITH d_in AS (
          SELECT * FROM VALUES
            (1, DATE '2024-07-15', 100),
            (2, DATE '2024-07-15', 200),
            (3, DATE '2024-07-16', 300)
          AS t(id, d, v)
        ),
        d_out AS (
          SELECT * FROM VALUES
            (1, TIMESTAMP '2024-07-15 00:00:00'),
            (2, TIMESTAMP '2024-07-16 00:00:00'),
            (3, TIMESTAMP '2024-07-19 00:00:00')
          AS t(id, ts_midnight)
        )
        SELECT
          o.id,
          (
            SELECT SUM(i.v)
            FROM d_in i
            WHERE CAST(i.d AS TIMESTAMP) = o.ts_midnight
            GROUP BY i.d
          ) AS sm,
          (
            SELECT CAST(i.d AS STRING) || ':' || CAST(SUM(i.v) AS STRING)
            FROM d_in i
            WHERE CAST(i.d AS TIMESTAMP) = o.ts_midnight
            GROUP BY i.d
            HAVING i.d >= DATE '2024-07-16'
          ) AS having_d,
          (
            SELECT CAST(s.dt AS STRING) || ':' || CAST(SUM(s.v) AS STRING)
            FROM (SELECT d AS dt, v FROM d_in) s
            WHERE CAST(s.dt AS TIMESTAMP) = o.ts_midnight
            GROUP BY s.dt
          ) AS derived_d
        FROM d_out o
        ORDER BY o.id
        """
      Then query result
        | id | sm   | having_d       | derived_d      |
        | 1  | 300  | NULL           | 2024-07-15:300 |
        | 2  | 300  | 2024-07-16:300 | 2024-07-16:300 |
        | 3  | NULL | NULL           | NULL           |

    Scenario: Grouped correlated scalar subqueries preserve distinct DATE groups across skipped civil midnights in Pacific/Apia
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE 'Pacific/Apia'
        """
      When query
        """
        WITH d_in_30 AS (
          SELECT * FROM VALUES (1, DATE '2011-12-30', 100) AS t(id, d, v)
        ),
        d_in_both AS (
          SELECT * FROM VALUES
            (1, DATE '2011-12-30', 100),
            (2, DATE '2011-12-31', 200)
          AS t(id, d, v)
        ),
        d_out AS (
          SELECT * FROM VALUES (1, TIMESTAMP '2011-12-31 00:00:00') AS t(id, ts)
        )
        SELECT
          (
            SELECT CAST(i.d AS STRING) || ':' || CAST(SUM(i.v) AS STRING)
            FROM d_in_30 i
            WHERE CAST(i.d AS TIMESTAMP) = o.ts
            GROUP BY i.d
          ) AS proj_30,
          (
            SELECT SUM(i.v)
            FROM d_in_30 i
            WHERE CAST(i.d AS TIMESTAMP) = o.ts
            GROUP BY i.d
            HAVING i.d = DATE '2011-12-30'
          ) AS having_30,
          (
            SELECT CAST(s.dt AS STRING) || ':' || CAST(SUM(s.v) AS STRING)
            FROM (SELECT d AS dt, v FROM d_in_both) s
            WHERE CAST(s.dt AS TIMESTAMP) = o.ts
            GROUP BY s.dt
            HAVING s.dt > DATE '2011-12-30'
          ) AS having_selective_31
        FROM d_out o
        """
      Then query result
        | proj_30        | having_30 | having_selective_31 |
        | 2011-12-30:100 | 100       | 2011-12-31:200      |
      When query
        """
        WITH d_in_both AS (
          SELECT * FROM VALUES
            (1, DATE '2011-12-30', 100),
            (2, DATE '2011-12-31', 200)
          AS t(id, d, v)
        ),
        d_out AS (
          SELECT * FROM VALUES (1, TIMESTAMP '2011-12-31 00:00:00') AS t(id, ts)
        )
        SELECT
          (
            SELECT SUM(i.v)
            FROM d_in_both i
            WHERE CAST(i.d AS TIMESTAMP) = o.ts
            GROUP BY i.d
          ) AS two_groups
        FROM d_out o
        """
      Then query error SCALAR_SUBQUERY_TOO_MANY_ROWS

    Scenario: Grouped correlated scalar subqueries with correlated HAVING evaluate HAVING per outer row before checking cardinality
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE 'America/New_York'
        """
      When query
        """
        WITH d_in AS (
          SELECT * FROM VALUES
            (1, DATE '2024-07-15', TIMESTAMP '2024-07-15 10:00:00', 100),
            (2, DATE '2024-07-15', TIMESTAMP '2024-07-15 18:00:00', 200)
          AS t(id, d, ts_v, v)
        ),
        d_out AS (
          SELECT * FROM VALUES
            (1, TIMESTAMP '2024-07-15 00:00:00', 150, DATE '2024-07-15'),
            (2, TIMESTAMP '2024-07-15 00:00:00', 350, DATE '2024-07-16'),
            (3, TIMESTAMP '2024-07-16 00:00:00', 50, DATE '2024-07-16')
          AS t(id, ts, min_v, target_d)
        )
        SELECT
          o.id,
          (
            SELECT SUM(i.v)
            FROM d_in i
            WHERE CAST(i.d AS TIMESTAMP) = o.ts
            GROUP BY i.d
            HAVING SUM(i.v) > o.min_v
          ) AS sum_gt,
          (
            SELECT SUM(s.v)
            FROM (SELECT d AS dt, v FROM d_in) s
            WHERE CAST(s.dt AS TIMESTAMP) = o.ts
            GROUP BY s.dt
            HAVING SUM(s.v) > o.min_v
          ) AS derived_gt,
          (
            SELECT SUM(i.v)
            FROM d_in i
            WHERE CAST(i.d AS TIMESTAMP) = o.ts
            GROUP BY i.d
            HAVING CAST(MIN(i.ts_v) AS DATE) = o.target_d
          ) AS min_ts_date_eq
        FROM d_out o
        ORDER BY o.id
        """
      Then query result
        | id | sum_gt | derived_gt | min_ts_date_eq |
        | 1  | 300    | 300        | 300            |
        | 2  | NULL   | NULL       | NULL           |
        | 3  | NULL   | NULL       | NULL           |
      Given statement
        """
        SET TIME ZONE 'Pacific/Apia'
        """
      When query
        """
        WITH d_in AS (
          SELECT * FROM VALUES
            (1, DATE '2011-12-30', 100),
            (2, DATE '2011-12-31', 200)
          AS t(id, d, v)
        ),
        d_out AS (
          SELECT * FROM VALUES
            (1, TIMESTAMP '2011-12-31 00:00:00', 150, DATE '2011-12-30'),
            (2, TIMESTAMP '2011-12-31 00:00:00', 250, DATE '2011-12-31')
          AS t(id, ts, min_v, min_d)
        )
        SELECT
          o.id,
          (
            SELECT SUM(i.v)
            FROM d_in i
            WHERE CAST(i.d AS TIMESTAMP) = o.ts
            GROUP BY i.d
            HAVING SUM(i.v) > o.min_v
          ) AS sum_gt,
          (
            SELECT SUM(i.v)
            FROM d_in i
            WHERE CAST(i.d AS TIMESTAMP) = o.ts
            GROUP BY i.d
            HAVING i.d > o.min_d
          ) AS d_gt
        FROM d_out o
        ORDER BY o.id
        """
      Then query result
        | id | sum_gt | d_gt |
        | 1  | 200    | 200  |
        | 2  | NULL   | NULL |
      When query
        """
        WITH d_in AS (
          SELECT * FROM VALUES
            (1, DATE '2011-12-30', 100),
            (2, DATE '2011-12-31', 200)
          AS t(id, d, v)
        ),
        d_out AS (
          SELECT * FROM VALUES
            (1, TIMESTAMP '2011-12-31 00:00:00', 50)
          AS t(id, ts, min_v)
        )
        SELECT
          (
            SELECT SUM(i.v)
            FROM d_in i
            WHERE CAST(i.d AS TIMESTAMP) = o.ts
            GROUP BY i.d
            HAVING SUM(i.v) > o.min_v
          ) AS two_survive_gt
        FROM d_out o
        """
      Then query error SCALAR_SUBQUERY_TOO_MANY_ROWS
      When query
        """
        WITH d_in AS (
          SELECT * FROM VALUES
            (1, DATE '2011-12-30', 9007199254740992L),
            (2, DATE '2011-12-31', 9007199254740993L)
          AS t(id, d, v)
        ),
        d_out AS (
          SELECT * FROM VALUES
            (1, TIMESTAMP '2011-12-31 00:00:00', CAST(9007199254740992L AS DOUBLE))
          AS t(id, ts, target_fv)
        )
        SELECT
          (
            SELECT MIN(i.v)
            FROM d_in i
            WHERE CAST(i.d AS TIMESTAMP) = o.ts
            GROUP BY i.d
            HAVING CAST(MIN(i.v) AS DOUBLE) = o.target_fv
          ) AS two_survive_lossy_eq
        FROM d_out o
        """
      Then query error SCALAR_SUBQUERY_TOO_MANY_ROWS

    @spark-4.1
    Scenario: Correlated scalar subqueries with non-UTC TIMESTAMP to DATE casts over GROUP BY timestamp columns
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE 'America/New_York'
        """
      When query
        """
        WITH single_in AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 10:00:00', 100)
          AS t(ts, v)
        ),
        multi_in AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 10:00:00', 100),
            (TIMESTAMP '2024-07-15 18:00:00', 200)
          AS t(ts, v)
        ),
        d_out AS (
          SELECT * FROM VALUES
            (1, DATE '2024-07-15', 150),
            (2, DATE '2024-07-15', 250)
          AS t(id, d, min_v)
        )
        SELECT
          o.id,
          (
            SELECT SUM(i.v)
            FROM single_in i
            WHERE CAST(i.ts AS DATE) = o.d
            GROUP BY i.ts
          ) AS cast_no_having,
          (
            SELECT SUM(i.v)
            FROM single_in i
            WHERE to_date(i.ts) = o.d
            GROUP BY i.ts
          ) AS to_date_no_having,
          (
            SELECT SUM(i.v)
            FROM multi_in i
            WHERE CAST(i.ts AS DATE) = o.d
            GROUP BY i.ts
            HAVING SUM(i.v) > o.min_v
          ) AS cast_having
        FROM d_out o
        ORDER BY o.id
        """
      Then query result
        | id | cast_no_having | to_date_no_having | cast_having |
        | 1  | 100            | 100               | 200         |
        | 2  | 100            | 100               | NULL        |
      When query
        """
        WITH multi_in AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 10:00:00', 100),
            (TIMESTAMP '2024-07-15 18:00:00', 200)
          AS t(ts, v)
        )
        SELECT
          (
            SELECT SUM(i.v)
            FROM multi_in i
            WHERE CAST(i.ts AS DATE) = o.d
            GROUP BY i.ts
          ) AS too_many
        FROM VALUES (DATE '2024-07-15') AS o(d)
        """
      Then query error SCALAR_SUBQUERY_TOO_MANY_ROWS

    @spark-4.1
    Scenario: Enclosing correlated scalar and LATERAL subqueries hosting row-guarded correlated HAVING subqueries
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE 'Pacific/Apia'
        """
      When query
        """
        WITH o_t AS (
          SELECT * FROM VALUES
            (1, DATE '2011-12-31'),
            (2, DATE '2011-12-31'),
            (3, DATE '2012-01-01')
          AS t(id, d)
        ),
        m_t AS (
          SELECT * FROM VALUES
            (10, 1, TIMESTAMP '2011-12-31 00:00:00', 150, 10),
            (20, 2, TIMESTAMP '2011-12-31 00:00:00', 250, 20),
            (30, 3, TIMESTAMP '2012-01-01 00:00:00', 50,  30)
          AS t(m_id, o_id, ts, min_v, w)
        ),
        i_t AS (
          SELECT * FROM VALUES
            (1, DATE '2011-12-30', 100),
            (2, DATE '2011-12-31', 200),
            (3, DATE '2012-01-01', 80)
          AS t(id, d, v)
        )
        SELECT
          o.id,
          (
            SELECT m.w + COALESCE((
              SELECT SUM(i.v)
              FROM i_t i
              WHERE CAST(i.d AS TIMESTAMP) = m.ts
              GROUP BY i.d
              HAVING SUM(i.v) > m.min_v
            ), -1)
            FROM m_t m
            WHERE m.o_id = o.id
          ) AS scalar_m,
          (
            SELECT SUM(m.w)
            FROM m_t m
            WHERE m.o_id = o.id
            GROUP BY m.o_id, m.ts, m.min_v
            HAVING COALESCE((
              SELECT SUM(i.v)
              FROM i_t i
              WHERE CAST(i.d AS TIMESTAMP) = m.ts
              GROUP BY i.d
              HAVING SUM(i.v) > m.min_v
            ), 0) >= 80
          ) AS grouped_having_m,
          (
            SELECT sub.w
            FROM (
              SELECT DISTINCT m.o_id, m.ts, m.min_v, m.w
              FROM m_t m
              WHERE m.o_id = o.id
            ) sub
            WHERE COALESCE((
              SELECT SUM(i.v)
              FROM i_t i
              WHERE CAST(i.d AS TIMESTAMP) = sub.ts
              GROUP BY i.d
              HAVING SUM(i.v) > sub.min_v
            ), 0) >= 80
          ) AS distinct_alias_m,
          lat.m_id AS lat_m_id,
          lat.iv AS lat_iv
        FROM o_t o
        LEFT JOIN LATERAL (
          SELECT
            m.m_id,
            (
              SELECT SUM(i.v)
              FROM i_t i
              WHERE CAST(i.d AS TIMESTAMP) = m.ts
              GROUP BY i.d
              HAVING SUM(i.v) > m.min_v
            ) AS iv
          FROM m_t m
          WHERE m.o_id = o.id AND CAST(m.ts AS DATE) = o.d
        ) lat ON TRUE
        ORDER BY o.id
        """
      Then query result
        | id | scalar_m | grouped_having_m | distinct_alias_m | lat_m_id | lat_iv |
        | 1  | 210      | 10               | 10               | 10       | 200    |
        | 2  | 19       | NULL             | NULL             | 20       | NULL   |
        | 3  | 110      | 30               | 30               | 30       | 80     |
      When query
        """
        WITH i_t AS (
          SELECT * FROM VALUES
            (1, DATE '2011-12-30', 100),
            (2, DATE '2011-12-31', 200)
          AS t(id, d, v)
        ),
        m_t AS (
          SELECT * FROM VALUES
            (1, TIMESTAMP '2011-12-31 00:00:00', 50)
          AS t(o_id, ts, min_v)
        )
        SELECT
          (
            SELECT (
              SELECT SUM(i.v)
              FROM i_t i
              WHERE CAST(i.d AS TIMESTAMP) = m.ts
              GROUP BY i.d
              HAVING SUM(i.v) > m.min_v
            )
            FROM m_t m
            WHERE m.o_id = o.id
          ) AS boom
        FROM VALUES (1) AS o(id)
        """
      Then query error SCALAR_SUBQUERY_TOO_MANY_ROWS
      When query
        """
        WITH d_in AS (
          SELECT * FROM VALUES
            (9007199254740992L, 100),
            (9007199254740993L, 200)
          AS t(b, v)
        ),
        mid_t AS (
          SELECT * FROM VALUES
            (1, CAST(9007199254740992L AS DOUBLE), 50)
          AS t(k, fb, min_v)
        )
        SELECT
          (
            SELECT COUNT(sub_s)
            FROM (
              SELECT (
                SELECT SUM(i.v)
                FROM d_in i
                WHERE CAST(i.b AS DOUBLE) = m.fb
                GROUP BY i.b
                HAVING SUM(i.v) > m.min_v
              ) AS sub_s
              FROM mid_t m
              WHERE m.k = o.id
            ) m_proj
          ) AS cnt
        FROM VALUES (1) AS o(id)
        """
      Then query error SCALAR_SUBQUERY_TOO_MANY_ROWS
      When query
        """
        WITH o_t AS (SELECT * FROM VALUES (1) AS t(id)),
        m_t AS (
          SELECT * FROM VALUES
            (1, TIMESTAMP '2011-12-31 00:00:00', 150, 10),
            (1, TIMESTAMP '2012-01-01 00:00:00', 50,  30)
          AS t(o_id, ts, min_v, w)
        ),
        i_t AS (
          SELECT * FROM VALUES
            (DATE '2011-12-31', 200),
            (DATE '2012-01-01', 80)
          AS t(d, v)
        )
        SELECT
          (
            SELECT SUM(m.w)
            FROM m_t m
            WHERE m.o_id = o.id
            GROUP BY m.o_id, m.ts, m.min_v
            HAVING COALESCE((
              SELECT SUM(i.v)
              FROM i_t i
              WHERE CAST(i.d AS TIMESTAMP) = m.ts
              GROUP BY i.d
              HAVING SUM(i.v) > m.min_v
            ), 0) >= 80
          ) AS boom_enclosing_groups
        FROM o_t o
        """
      Then query error SCALAR_SUBQUERY_TOO_MANY_ROWS
      Given statement
        """
        SET TIME ZONE 'America/New_York'
        """
      When query
        """
        WITH o_t AS (
          SELECT * FROM VALUES
            (1, DATE '2024-07-15'),
            (2, DATE '2024-11-03'),
            (3, DATE '2024-03-10')
          AS t(id, d)
        ),
        mid_grp AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 08:00:00', 10),
            (TIMESTAMP '2024-11-03 00:00:00', 30)
          AS t(ts, w)
        ),
        mid_agg AS (
          SELECT * FROM VALUES
            (1, DATE '2024-07-15', 150),
            (2, DATE '2024-11-03', 50)
          AS t(o_id, d, min_v)
        ),
        mid_dist AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-06-01 08:00:00', DATE '2024-06-01', 50,  99),
            (TIMESTAMP '2024-07-15 08:00:00', DATE '2024-07-15', 150, 10),
            (TIMESTAMP '2024-07-15 16:00:00', DATE '2024-07-15', 150, 10),
            (TIMESTAMP '2024-11-03 01:00:00', DATE '2024-11-03', 50,  30)
          AS t(m_ts, d, min_v, w)
        ),
        i_multi AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-06-01 06:00:00', 100),
            (TIMESTAMP '2024-06-01 18:00:00', 200),
            (TIMESTAMP '2024-07-15 06:00:00', 100),
            (TIMESTAMP '2024-07-15 18:00:00', 200),
            (TIMESTAMP '2024-11-03 12:00:00', 80)
          AS t(ts, v)
        ),
        i_single AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 10:00:00', 200),
            (TIMESTAMP '2024-11-03 12:00:00', 80)
          AS t(ts, v)
        )
        SELECT
          o.id,
          (
            SELECT SUM(m.w)
            FROM mid_grp m
            WHERE CAST(m.ts AS DATE) = o.d
            GROUP BY m.ts
            HAVING COALESCE((
              SELECT SUM(i.v)
              FROM i_single i
              WHERE CAST(i.ts AS DATE) = CAST(m.ts AS DATE)
              GROUP BY i.ts
              HAVING SUM(i.v) > 150
            ), 0) >= 0
          ) AS grp_ts_having_i,
          (
            SELECT (
              SELECT SUM(i.v)
              FROM i_multi i
              WHERE CAST(i.ts AS DATE) = agg.max_d
              GROUP BY i.ts
              HAVING SUM(i.v) > agg.min_v
            )
            FROM (
              SELECT MAX(m.d) AS max_d, MIN(m.min_v) AS min_v
              FROM mid_agg m
              WHERE m.o_id = o.id
            ) agg
            WHERE agg.max_d IS NOT NULL
          ) AS agg_corr_having_i,
          (
            SELECT (
              SELECT SUM(i.v)
              FROM i_single i
              WHERE CAST(i.ts AS DATE) = agg.max_d
              GROUP BY i.ts
            )
            FROM (
              SELECT MAX(m.d) AS max_d
              FROM mid_agg m
              WHERE m.o_id = o.id
            ) agg
            WHERE agg.max_d IS NOT NULL
          ) AS agg_no_having_i,
          (
            SELECT d_sub.w
            FROM (
              SELECT DISTINCT
                m.w,
                (
                  SELECT SUM(i.v)
                  FROM i_multi i
                  WHERE CAST(i.ts AS DATE) = m.d
                  GROUP BY i.ts
                  HAVING SUM(i.v) > m.min_v
                ) AS iv
              FROM mid_dist m
              WHERE CAST(m.m_ts AS DATE) = o.d
            ) d_sub
          ) AS distinct_scalar_m,
          lat.w AS distinct_lat_w,
          lat.iv AS distinct_lat_iv,
          lat_grp.sw AS grp_lat_sw
        FROM o_t o
        LEFT JOIN LATERAL (
          SELECT DISTINCT
            m.w,
            (
              SELECT SUM(i.v)
              FROM i_multi i
              WHERE CAST(i.ts AS DATE) = m.d
              GROUP BY i.ts
              HAVING SUM(i.v) > m.min_v
            ) AS iv
          FROM mid_dist m
          WHERE CAST(m.m_ts AS DATE) = o.d
        ) lat ON TRUE
        LEFT JOIN LATERAL (
          SELECT SUM(m.w) AS sw
          FROM mid_dist m
          WHERE CAST(m.m_ts AS DATE) = o.d
          GROUP BY m.d, m.min_v
          HAVING (
            SELECT SUM(i.v)
            FROM i_multi i
            WHERE CAST(i.ts AS DATE) = m.d
            GROUP BY i.ts
            HAVING SUM(i.v) > m.min_v
          ) > 50
        ) lat_grp ON TRUE
        ORDER BY o.id
        """
      Then query result
        | id | grp_ts_having_i | agg_corr_having_i | agg_no_having_i | distinct_scalar_m | distinct_lat_w | distinct_lat_iv | grp_lat_sw |
        | 1  | 10              | 200               | 200             | 10                | 10             | 200             | 20         |
        | 2  | 30              | 80                | 80              | 30                | 30             | 80              | 30         |
        | 3  | NULL            | NULL              | NULL            | NULL              | NULL           | NULL            | NULL       |
      Given statement
        """
        SET TIME ZONE 'UTC'
        """
      When query
        """
        WITH o_t AS (
          SELECT * FROM VALUES (2, DATE '2024-11-03') AS t(id, d)
        ),
        mid_dist AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 08:00:00', DATE '2024-07-15', 50, 10),
            (TIMESTAMP '2024-11-03 01:00:00', DATE '2024-11-03', 50, 30)
          AS t(m_ts, d, min_v, w)
        ),
        i_multi AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 06:00:00', 100),
            (TIMESTAMP '2024-07-15 18:00:00', 200),
            (TIMESTAMP '2024-11-03 12:00:00', 80)
          AS t(ts, v)
        )
        SELECT
          o.id,
          (
            SELECT d_sub.w
            FROM (
              SELECT DISTINCT
                m.w,
                (
                  SELECT SUM(i.v)
                  FROM i_multi i
                  WHERE CAST(i.ts AS DATE) = m.d
                  GROUP BY i.ts
                  HAVING SUM(i.v) > m.min_v
                ) AS iv
              FROM mid_dist m
              WHERE CAST(m.m_ts AS DATE) = o.d
            ) d_sub
          ) AS distinct_scalar_res,
          lat.w AS lat_w,
          lat.iv AS lat_iv
        FROM o_t o
        LEFT JOIN LATERAL (
          SELECT DISTINCT
            m.w,
            (
              SELECT SUM(i.v)
              FROM i_multi i
              WHERE CAST(i.ts AS DATE) = m.d
              GROUP BY i.ts
              HAVING SUM(i.v) > m.min_v
            ) AS iv
          FROM mid_dist m
          WHERE CAST(m.m_ts AS DATE) = o.d
        ) lat ON TRUE
        """
      Then query result
        | id | distinct_scalar_res | lat_w | lat_iv |
        | 2  | 30                  | 30    | 80     |
      Given statement
        """
        SET TIME ZONE 'America/New_York'
        """
      When query
        """
        WITH m_t AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 00:00:00', 10),
            (TIMESTAMP '2024-07-15 12:00:00', 25)
          AS t(ts, w)
        ),
        i_t AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 18:00:00', 200)
          AS t(ts, v)
        )
        SELECT
          (
            SELECT SUM(m.w)
            FROM m_t m
            WHERE CAST(m.ts AS DATE) = o.d
            GROUP BY m.ts
            HAVING COALESCE((
              SELECT SUM(i.v)
              FROM i_t i
              WHERE CAST(i.ts AS DATE) = CAST(m.ts AS DATE)
              GROUP BY i.ts
              HAVING SUM(i.v) > EXTRACT(HOUR FROM m.ts)
            ), 0) >= 0
          ) AS boom_m_two_ts_groups
        FROM VALUES (DATE '2024-07-15') AS o(d)
        """
      Then query error SCALAR_SUBQUERY_TOO_MANY_ROWS

    @spark-4
    Scenario: Static INSERT PARTITION and TRUNCATE PARTITION with typed TIMESTAMP literals in non-Arrow zones
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        DROP TABLE IF EXISTS tz_part_cmd_ts
        """
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        CREATE TABLE tz_part_cmd_ts (id INT, ts TIMESTAMP)
        USING parquet PARTITIONED BY (ts)
        """
      Given statement
        """
        SET TIME ZONE 'SystemV/EST5EDT'
        """
      Given statement
        """
        INSERT INTO tz_part_cmd_ts PARTITION (ts = TIMESTAMP '2024-07-15 12:30:00') VALUES (1)
        """
      Given statement
        """
        INSERT INTO tz_part_cmd_ts PARTITION (ts = TIMESTAMP '2024-01-15 08:15:00') VALUES (2)
        """
      When query
        """
        SELECT id, CAST(ts AS STRING) AS ts_str
        FROM tz_part_cmd_ts
        ORDER BY id
        """
      Then query result ordered
        | id | ts_str              |
        | 1  | 2024-07-15 12:30:00 |
        | 2  | 2024-01-15 08:15:00 |
      Given statement
        """
        TRUNCATE TABLE tz_part_cmd_ts PARTITION (ts = TIMESTAMP '2024-07-15 12:30:00')
        """
      When query
        """
        SELECT id, CAST(ts AS STRING) AS ts_str
        FROM tz_part_cmd_ts
        ORDER BY id
        """
      Then query result ordered
        | id | ts_str              |
        | 2  | 2024-01-15 08:15:00 |
      Given statement
        """
        SET TIME ZONE '+05:30:45'
        """
      Given statement
        """
        INSERT INTO tz_part_cmd_ts PARTITION (ts = TIMESTAMP '2024-07-15 22:00:45') VALUES (3)
        """
      When query
        """
        SELECT id, CAST(ts AS STRING) AS ts_str
        FROM tz_part_cmd_ts
        ORDER BY id
        """
      Then query result ordered
        | id | ts_str              |
        | 2  | 2024-01-15 08:15:00 |
        | 3  | 2024-07-15 22:00:45 |
      Given statement
        """
        TRUNCATE TABLE tz_part_cmd_ts PARTITION (ts = TIMESTAMP '2024-01-15 08:15:00')
        """
      When query
        """
        SELECT id, CAST(ts AS STRING) AS ts_str
        FROM tz_part_cmd_ts
        ORDER BY id
        """
      Then query result ordered
        | id | ts_str              |
        | 3  | 2024-07-15 22:00:45 |

    @spark-4
    Scenario: ANSI cast ordering with stacked filters, projections, and row-guarded nested scalar subqueries
      Given config spark.sql.session.timeZone = UTC
      Given config spark.sql.ansi.enabled = true
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE 'America/New_York'
        """
      When query
        """
        WITH o_t AS (
          SELECT * FROM VALUES
            (1, 100, DATE '2024-07-15'),
            (2, 999, DATE '2024-12-31')
          AS t(id, k, d)
        ),
        mid_raw AS (
          SELECT * FROM VALUES
            ('not-an-int', 'not-a-date', 0, CAST(-1.0 AS DOUBLE), 10, 150, 99),
            ('100',        '2024-07-15', 1, CAST( 1.5 AS DOUBLE), 10, 150, 10)
          AS t(raw_int, raw_date, flag, flt, d_id, min_v, w)
        ),
        i_multi AS (
          SELECT * FROM VALUES
            ('010', 100),
            ('10',  200)
          AS t(k_str, v)
        )
        SELECT
          o.id,
          (
            SELECT MAX(sub.w)
            FROM (
              SELECT m.raw_int, m.flag, m.d_id, m.min_v, m.w
              FROM mid_raw m
              WHERE CAST(m.raw_int AS INT) = o.k
            ) sub
            WHERE sub.flag = 1
              AND (
                SELECT SUM(i.v)
                FROM i_multi i
                WHERE CAST(i.k_str AS INT) = sub.d_id
                GROUP BY i.k_str
                HAVING SUM(i.v) > sub.min_v
              ) > 50
          ) AS stacked_int_res,
          (
            SELECT MAX(sub.w)
            FROM (
              SELECT m.raw_date, m.flt, m.d_id, m.min_v, m.w
              FROM mid_raw m
              WHERE CAST(m.raw_date AS DATE) = o.d
            ) sub
            WHERE sub.flt > 0.0
              AND (
                SELECT SUM(i.v)
                FROM i_multi i
                WHERE CAST(i.k_str AS INT) = sub.d_id
                GROUP BY i.k_str
                HAVING SUM(i.v) > sub.min_v
              ) > 50
          ) AS stacked_date_res,
          (
            SELECT MAX(sub.iv)
            FROM (
              SELECT
                m.flag,
                (
                  SELECT SUM(i.v)
                  FROM i_multi i
                  WHERE CAST(i.k_str AS INT) = m.d_id
                  GROUP BY i.k_str
                  HAVING SUM(i.v) > m.min_v
                ) AS iv
              FROM mid_raw m
              WHERE CAST(m.raw_int AS INT) = o.k
            ) sub
            WHERE sub.flag = 1
          ) AS proj_int_res,
          (
            SELECT MAX(sub.iv)
            FROM (
              SELECT
                m.flt,
                (
                  SELECT SUM(i.v)
                  FROM i_multi i
                  WHERE CAST(i.k_str AS INT) = m.d_id
                  GROUP BY i.k_str
                  HAVING SUM(i.v) > m.min_v
                ) AS iv
              FROM mid_raw m
              WHERE CAST(m.raw_date AS DATE) = o.d
            ) sub
            WHERE sub.flt > 0.0 AND sub.iv > 50
          ) AS proj_double_date_res
        FROM o_t o
        ORDER BY o.id
        """
      Then query result ordered
        | id | stacked_int_res | stacked_date_res | proj_int_res | proj_double_date_res |
        | 1  | 10              | 10               | 200          | 200                  |
        | 2  | NULL            | NULL             | NULL         | NULL                 |

    @sail-only
    @spark-4
    Scenario: Correlated scalar subqueries with single-set GROUPING SETS and non-UTC CAST(ts AS DATE)
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE 'America/New_York'
        """
      When query
        """
        WITH i AS (
          SELECT TIMESTAMP '2024-07-15 02:30:00Z' AS ts, 50 AS v
        ),
        i_two AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 60),
            (TIMESTAMP '2024-07-15 03:00:00Z', 90)
          AS t(ts, v)
        )
        SELECT
          o.id,
          (
            SELECT SUM(i.v)
            FROM i
            WHERE CAST(i.ts AS DATE) = o.d
            GROUP BY GROUPING SETS ((i.ts))
          ) AS gs_ts,
          (
            SELECT SUM(i.v) + GROUPING(i.ts)
            FROM i
            WHERE CAST(i.ts AS DATE) = o.d
            GROUP BY GROUPING SETS ((i.ts))
          ) AS gs_ts_grp,
          (
            SELECT SUM(i.v)
            FROM i
            WHERE CAST(i.ts AS DATE) = o.d
            GROUP BY GROUPING SETS ((CAST(i.ts AS DATE)))
          ) AS gs_date,
          (
            SELECT SUM(i2.v) + GROUPING(CAST(i2.ts AS DATE))
            FROM i_two i2
            WHERE CAST(i2.ts AS DATE) = o.d
            GROUP BY GROUPING SETS ((CAST(i2.ts AS DATE)))
          ) AS gs_date_two_rows
        FROM VALUES
          (1, DATE '2024-07-15'),
          (2, DATE '2024-07-14')
        AS o(id, d)
        ORDER BY o.id
        """
      Then query result ordered
        | id | gs_ts | gs_ts_grp | gs_date | gs_date_two_rows |
        | 1  | NULL  | NULL      | NULL    | NULL             |
        | 2  | 50    | 50        | 50      | 150              |
      When query
        """
        WITH i_two AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 60),
            (TIMESTAMP '2024-07-15 03:00:00Z', 90)
          AS t(ts, v)
        )
        SELECT
          (
            SELECT SUM(i2.v)
            FROM i_two i2
            WHERE CAST(i2.ts AS DATE) = o.d
            GROUP BY GROUPING SETS ((i2.ts))
          ) AS boom
        FROM VALUES (DATE '2024-07-14') AS o(d)
        """
      Then query error SCALAR_SUBQUERY_TOO_MANY_ROWS

    @spark-4
    Scenario: Stacked DISTINCT and top-level DOUBLE guards over row-guarded non-UTC scalar subqueries
      Given config spark.sql.session.timeZone = UTC
      Given config spark.sql.ansi.enabled = true
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE 'America/New_York'
        """
      When query
        """
        WITH o_t AS (
          SELECT * FROM VALUES
            (1, 100),
            (2, 999)
          AS t(id, k)
        ),
        mid_raw AS (
          SELECT * FROM VALUES
            (100, 'bad-date-1', 0, 0, CAST(-1.0 AS DOUBLE), DATE '2024-07-14', 50),
            (100, 'bad-date-2', 1, 0, CAST(-2.0 AS DOUBLE), DATE '2024-07-14', 50),
            (100, 'bad-date-3', 1, 1, CAST(-3.0 AS DOUBLE), DATE '2024-07-14', 50),
            (100, '2024-07-15', 1, 1, CAST( 1.5 AS DOUBLE), DATE '2024-07-14', 120),
            (100, '2024-07-15', 1, 1, CAST( 1.5 AS DOUBLE), DATE '2024-07-14', 120)
          AS t(k, bad_date, f1, f2, flt, d_key, min_v)
        ),
        i_tz AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 60),
            (TIMESTAMP '2024-07-15 03:00:00Z', 150)
          AS t(ts, v)
        )
        SELECT
          o.id,
          (
            SELECT MAX(CAST(s2.d AS STRING))
            FROM (
              SELECT DISTINCT s1.f1, s1.flt, s1.d, s1.iv
              FROM (
                SELECT
                  m.f1,
                  m.flt,
                  CAST(m.bad_date AS DATE) AS d,
                  (
                    SELECT SUM(i.v)
                    FROM i_tz i
                    WHERE CAST(i.ts AS DATE) = m.d_key
                    GROUP BY i.ts
                    HAVING SUM(i.v) > m.min_v
                  ) AS iv
                FROM mid_raw m
                WHERE m.k = o.k
              ) s1
              WHERE s1.f1 = 1
            ) s2
            WHERE s2.flt > CAST(0.0 AS DOUBLE)
          ) AS distinct_res,
          (
            SELECT COUNT(*) || ':' || COALESCE(MAX(CAST(s3.d AS STRING) || ':' || CAST(s3.iv AS STRING)), 'NULL')
            FROM (
              SELECT *
              FROM (
                SELECT DISTINCT s1.f1, s1.f2, s1.flt, s1.d, s1.iv
                FROM (
                  SELECT
                    m.f1,
                    m.f2,
                    m.flt,
                    CAST(m.bad_date AS DATE) AS d,
                    (
                      SELECT SUM(i.v)
                      FROM i_tz i
                      WHERE CAST(i.ts AS DATE) = m.d_key
                      GROUP BY i.ts
                      HAVING SUM(i.v) > m.min_v
                    ) AS iv
                  FROM mid_raw m
                  WHERE m.k = o.k
                ) s1
                WHERE s1.f1 = 1
              ) s2
              WHERE s2.f2 = 1
            ) s3
            WHERE s3.flt > CAST(0.0 AS DOUBLE)
          ) AS stacked_res
        FROM o_t o
        ORDER BY o.id
        """
      Then query result ordered
        | id | distinct_res | stacked_res      |
        | 1  | 2024-07-15   | 1:2024-07-15:150 |
        | 2  | NULL         | 0:NULL           |
      When query
        """
        WITH outer_raw AS (
          SELECT * FROM VALUES
            (1, CAST(-1.0 AS DOUBLE), 'not-a-date', 120),
            (2, CAST( 1.5 AS DOUBLE), '2024-07-14', 120)
          AS t(id, flt, raw_date, min_v)
        ),
        i_tz AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 60),
            (TIMESTAMP '2024-07-15 03:00:00Z', 150)
          AS t(ts, v)
        )
        SELECT sub.id, sub.iv
        FROM (
          SELECT
            o.id,
            o.flt,
            (
              SELECT SUM(i.v)
              FROM i_tz i
              WHERE CAST(i.ts AS DATE) = CAST(o.raw_date AS DATE)
              GROUP BY i.ts
              HAVING SUM(i.v) > o.min_v
            ) AS iv
          FROM outer_raw o
        ) sub
        WHERE sub.flt > CAST(0.0 AS DOUBLE)
        ORDER BY sub.id
        """
      Then query result ordered
        | id | iv  |
        | 2  | 150 |

    @spark-4
    Scenario: WHERE-hosted, GROUP BY HAVING, Window, and JOIN DOUBLE guards over row-guarded non-UTC scalar subqueries
      Given variable outer_loc for temporary directory set_tz_row_guarded_outer_pq
      Given config spark.sql.session.timeZone = UTC
      Given config spark.sql.ansi.enabled = true
      Given final statement
        """
        DROP TABLE IF EXISTS set_tz_row_guarded_outer_pq
        """
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE 'America/New_York'
        """
      Given statement template
        """
        CREATE TABLE set_tz_row_guarded_outer_pq (
          id INT,
          flt DOUBLE,
          bad_date STRING,
          d_key DATE,
          min_v INT
        ) USING parquet LOCATION {{ outer_loc.sql }}
        """
      Given statement
        """
        INSERT INTO set_tz_row_guarded_outer_pq VALUES
          (1, CAST(-1.0 AS DOUBLE), 'not-a-date', DATE '2024-07-14', 120),
          (2, CAST( 1.5 AS DOUBLE), '2024-07-15', DATE '2024-07-14', 120)
        """
      When query
        """
        WITH i_tz AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 60),
            (TIMESTAMP '2024-07-15 03:00:00Z', 150)
          AS t(ts, v)
        )
        SELECT sub.id, CAST(sub.d AS STRING) AS ds
        FROM (
          SELECT o1.id, o1.flt, o1.d
          FROM (
            SELECT id, flt, CAST(bad_date AS DATE) AS d, d_key, min_v
            FROM set_tz_row_guarded_outer_pq
          ) o1
          WHERE (
            SELECT SUM(i.v)
            FROM i_tz i
            WHERE CAST(i.ts AS DATE) = o1.d_key
            GROUP BY i.ts
            HAVING SUM(i.v) > o1.min_v
          ) = 150
        ) sub
        WHERE sub.flt > CAST(0.0 AS DOUBLE)
        ORDER BY sub.id
        """
      Then query result ordered
        | id | ds         |
        | 2  | 2024-07-15 |
      When query
        """
        WITH i_tz AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 60),
            (TIMESTAMP '2024-07-15 03:00:00Z', 150)
          AS t(ts, v)
        )
        SELECT o1.id, CAST(o1.d AS STRING) AS ds
        FROM (
          SELECT id, flt, CAST(bad_date AS DATE) AS d, d_key, min_v
          FROM set_tz_row_guarded_outer_pq
        ) o1
        WHERE o1.flt > CAST(0.0 AS DOUBLE)
          AND (
            SELECT SUM(i.v)
            FROM i_tz i
            WHERE CAST(i.ts AS DATE) = o1.d_key
            GROUP BY i.ts
            HAVING SUM(i.v) > o1.min_v
          ) = 150
        ORDER BY o1.id
        """
      Then query result ordered
        | id | ds         |
        | 2  | 2024-07-15 |
      When query
        """
        WITH i_tz AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 60),
            (TIMESTAMP '2024-07-15 03:00:00Z', 150)
          AS t(ts, v)
        )
        SELECT sub.flt, MAX(CAST(sub.d AS STRING)) AS ds, MAX(sub.iv) AS max_iv
        FROM (
          SELECT
            o.id,
            o.flt,
            CAST(o.bad_date AS DATE) AS d,
            (
              SELECT SUM(i.v)
              FROM i_tz i
              WHERE CAST(i.ts AS DATE) = o.d_key
              GROUP BY i.ts
              HAVING SUM(i.v) > o.min_v
            ) AS iv
          FROM set_tz_row_guarded_outer_pq o
        ) sub
        GROUP BY sub.flt
        HAVING sub.flt > CAST(0.0 AS DOUBLE)
        """
      Then query result ordered
        | flt | ds         | max_iv |
        | 1.5 | 2024-07-15 | 150    |
      When query
        """
        WITH i_tz AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 60),
            (TIMESTAMP '2024-07-15 03:00:00Z', 150)
          AS t(ts, v)
        ),
        side_t AS (
          SELECT * FROM VALUES (1), (2) AS t(id)
        )
        SELECT w.id, CAST(w.d AS STRING) AS ds, w.iv, w.rn
        FROM (
          SELECT
            sub.id,
            sub.flt,
            sub.d,
            sub.iv,
            ROW_NUMBER() OVER (PARTITION BY sub.flt ORDER BY sub.id) AS rn
          FROM (
            SELECT
              o.id,
              o.flt,
              CAST(o.bad_date AS DATE) AS d,
              (
                SELECT SUM(i.v)
                FROM i_tz i
                WHERE CAST(i.ts AS DATE) = o.d_key
                GROUP BY i.ts
                HAVING SUM(i.v) > o.min_v
              ) AS iv
            FROM set_tz_row_guarded_outer_pq o
          ) sub
          JOIN side_t s ON sub.id = s.id
        ) w
        WHERE w.flt > CAST(0.0 AS DOUBLE)
        ORDER BY w.id
        """
      Then query result ordered
        | id | ds         | iv  | rn |
        | 2  | 2024-07-15 | 150 | 1  |
      When query
        """
        WITH i_two AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 150),
            (TIMESTAMP '2024-07-15 03:00:00Z', 250)
          AS t(ts, v)
        )
        SELECT sub.id, CAST(sub.d AS STRING) AS ds, sub.iv
        FROM (
          SELECT
            o.id,
            o.flt,
            CAST(o.bad_date AS DATE) AS d,
            (
              SELECT SUM(i.v)
              FROM i_two i
              WHERE CAST(i.ts AS DATE) = o.d_key
              GROUP BY i.ts
              HAVING SUM(i.v) > o.min_v
            ) AS iv
          FROM set_tz_row_guarded_outer_pq o
        ) sub
        WHERE sub.flt > CAST(0.0 AS DOUBLE) AND sub.iv > 200
        """
      Then query error SCALAR_SUBQUERY_TOO_MANY_ROWS

    @spark-4
    Scenario: Outer WHERE, GROUP BY HAVING, Window, JOIN, and DISTINCT guards above 2-level nested non-UTC scalar subqueries
      Given variable outer_loc for temporary directory set_tz_nested_outer_pq
      Given variable mid_loc for temporary directory set_tz_nested_mid_pq
      Given config spark.sql.session.timeZone = UTC
      Given config spark.sql.ansi.enabled = true
      Given final statement
        """
        DROP TABLE IF EXISTS set_tz_nested_outer_pq
        """
      Given final statement
        """
        DROP TABLE IF EXISTS set_tz_nested_mid_pq
        """
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE 'America/New_York'
        """
      Given statement template
        """
        CREATE TABLE set_tz_nested_outer_pq (
          id INT,
          flt DOUBLE,
          bad_date STRING,
          d DATE
        ) USING parquet LOCATION {{ outer_loc.sql }}
        """
      Given statement
        """
        INSERT INTO set_tz_nested_outer_pq VALUES
          (1, CAST(-1.0 AS DOUBLE), 'not-a-date', DATE '2024-07-14'),
          (2, CAST( 1.5 AS DOUBLE), '2024-07-15', DATE '2024-07-15'),
          (3, CAST( 2.5 AS DOUBLE), '2024-07-16', DATE '2024-07-16')
        """
      Given statement template
        """
        CREATE TABLE set_tz_nested_mid_pq (
          mid_id INT,
          flt DOUBLE,
          ts TIMESTAMP,
          bad_int STRING,
          d_key DATE,
          min_v INT
        ) USING parquet LOCATION {{ mid_loc.sql }}
        """
      Given statement
        """
        INSERT INTO set_tz_nested_mid_pq VALUES
          (10, CAST(-3.0 AS DOUBLE), TIMESTAMP '2024-07-16 01:30:00Z', 'not-an-int', DATE '2024-07-14', 100),
          (12, CAST( 1.0 AS DOUBLE), TIMESTAMP '2024-07-15 02:00:00Z', '99',         DATE '2024-07-14', 100),
          (20, CAST( 2.0 AS DOUBLE), TIMESTAMP '2024-07-16 02:30:00Z', '75',         DATE '2024-07-15', 100)
        """
      When query
        """
        WITH i1_ny AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 150),
            (TIMESTAMP '2024-07-15 03:00:00Z', 250),
            (TIMESTAMP '2024-07-16 01:00:00Z', 60),
            (TIMESTAMP '2024-07-16 02:30:00Z', 180)
          AS t(ts, v)
        )
        SELECT sub.id, CAST(sub.parsed_d AS STRING) AS ds, sub.res
        FROM (
          SELECT
            o.id,
            o.flt,
            o.parsed_d,
            (
              SELECT SUM(CAST(m.bad_int AS INT))
              FROM set_tz_nested_mid_pq m
              WHERE m.flt > CAST(0.0 AS DOUBLE)
                AND CAST(m.ts AS DATE) = o.parsed_d
                AND (
                  SELECT SUM(i.v)
                  FROM i1_ny i
                  WHERE CAST(i.ts AS DATE) = m.d_key
                  GROUP BY i.ts
                  HAVING SUM(i.v) > m.min_v
                ) > 50
            ) AS res
          FROM (
            SELECT id, flt, CAST(bad_date AS DATE) AS parsed_d
            FROM set_tz_nested_outer_pq
          ) o
        ) sub
        WHERE sub.flt > CAST(0.0 AS DOUBLE)
        ORDER BY sub.id
        """
      Then query result ordered
        | id | ds         | res  |
        | 2  | 2024-07-15 | 75   |
        | 3  | 2024-07-16 | NULL |
      When query
        """
        WITH i1_ny AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 150),
            (TIMESTAMP '2024-07-15 03:00:00Z', 250),
            (TIMESTAMP '2024-07-16 01:00:00Z', 60),
            (TIMESTAMP '2024-07-16 02:30:00Z', 180)
          AS t(ts, v)
        )
        SELECT sub.flt, MAX(CAST(sub.parsed_d AS STRING)) AS ds, MAX(sub.res) AS max_res
        FROM (
          SELECT
            o.id,
            o.flt,
            o.parsed_d,
            (
              SELECT SUM(CAST(m.bad_int AS INT))
              FROM set_tz_nested_mid_pq m
              WHERE m.flt > CAST(0.0 AS DOUBLE)
                AND CAST(m.ts AS DATE) = o.parsed_d
                AND (
                  SELECT SUM(i.v)
                  FROM i1_ny i
                  WHERE CAST(i.ts AS DATE) = m.d_key
                  GROUP BY i.ts
                  HAVING SUM(i.v) > m.min_v
                ) > 50
            ) AS res
          FROM (
            SELECT id, flt, CAST(bad_date AS DATE) AS parsed_d
            FROM set_tz_nested_outer_pq
          ) o
        ) sub
        GROUP BY sub.flt
        HAVING sub.flt > CAST(0.0 AS DOUBLE)
        ORDER BY sub.flt
        """
      Then query result ordered
        | flt | ds         | max_res |
        | 1.5 | 2024-07-15 | 75      |
        | 2.5 | 2024-07-16 | NULL    |
      When query
        """
        WITH i1_ny AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 150),
            (TIMESTAMP '2024-07-15 03:00:00Z', 250),
            (TIMESTAMP '2024-07-16 01:00:00Z', 60),
            (TIMESTAMP '2024-07-16 02:30:00Z', 180)
          AS t(ts, v)
        ),
        side_t AS (
          SELECT * FROM VALUES (1), (2), (3) AS t(id)
        )
        SELECT w.id, CAST(w.parsed_d AS STRING) AS ds, w.res, w.rn
        FROM (
          SELECT
            v.id,
            v.flt,
            v.parsed_d,
            v.res,
            ROW_NUMBER() OVER (PARTITION BY v.flt ORDER BY v.id) AS rn
          FROM (
            SELECT DISTINCT
              o.id,
              o.flt,
              o.parsed_d,
              (
                SELECT SUM(CAST(m.bad_int AS INT))
                FROM set_tz_nested_mid_pq m
                WHERE m.flt > CAST(0.0 AS DOUBLE)
                  AND CAST(m.ts AS DATE) = o.parsed_d
                  AND (
                    SELECT SUM(i.v)
                    FROM i1_ny i
                    WHERE CAST(i.ts AS DATE) = m.d_key
                    GROUP BY i.ts
                    HAVING SUM(i.v) > m.min_v
                  ) > 50
              ) AS res
            FROM (
              SELECT id, flt, CAST(bad_date AS DATE) AS parsed_d
              FROM set_tz_nested_outer_pq
            ) o
          ) v
          INNER JOIN side_t s ON v.id = s.id
        ) w
        WHERE w.flt > CAST(0.0 AS DOUBLE)
        ORDER BY w.id
        """
      Then query result ordered
        | id | ds         | res  | rn |
        | 2  | 2024-07-15 | 75   | 1  |
        | 3  | 2024-07-16 | NULL | 1  |
      When query
        """
        WITH i1_ny AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 150),
            (TIMESTAMP '2024-07-15 03:00:00Z', 250),
            (TIMESTAMP '2024-07-16 01:00:00Z', 60),
            (TIMESTAMP '2024-07-16 02:30:00Z', 180)
          AS t(ts, v)
        )
        SELECT o.id, CAST(o.parsed_d AS STRING) AS ds, lat.res
        FROM (
          SELECT id, flt, CAST(bad_date AS DATE) AS parsed_d
          FROM set_tz_nested_outer_pq
          WHERE flt > CAST(0.0 AS DOUBLE)
        ) o
        LEFT JOIN LATERAL (
          SELECT SUM(CAST(m.bad_int AS INT)) AS res
          FROM set_tz_nested_mid_pq m
          WHERE m.flt > CAST(0.0 AS DOUBLE)
            AND CAST(m.ts AS DATE) = o.parsed_d
            AND (
              SELECT SUM(i.v)
              FROM i1_ny i
              WHERE CAST(i.ts AS DATE) = m.d_key
              GROUP BY i.ts
              HAVING SUM(i.v) > m.min_v
            ) > 50
        ) lat ON TRUE
        ORDER BY o.id
        """
      Then query result ordered
        | id | ds         | res  |
        | 2  | 2024-07-15 | 75   |
        | 3  | 2024-07-16 | NULL |

    @sail-only
    Scenario: Outer WHERE and INNER ON guards above LATERAL joins and 3-level nested non-UTC scalar subqueries
      Given variable outer_loc for temporary directory set_tz_lat_outer_pq
      Given variable mid_loc for temporary directory set_tz_lat_mid_pq
      Given config spark.sql.session.timeZone = UTC
      Given config spark.sql.ansi.enabled = true
      Given final statement
        """
        DROP TABLE IF EXISTS set_tz_lat_outer_pq
        """
      Given final statement
        """
        DROP TABLE IF EXISTS set_tz_lat_mid_pq
        """
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE 'America/New_York'
        """
      Given statement template
        """
        CREATE TABLE set_tz_lat_outer_pq (
          id INT,
          flt DOUBLE,
          bad_date STRING
        ) USING parquet LOCATION {{ outer_loc.sql }}
        """
      Given statement
        """
        INSERT INTO set_tz_lat_outer_pq VALUES
          (1, CAST(-1.0 AS DOUBLE), 'not-a-date'),
          (2, CAST( 1.5 AS DOUBLE), '2024-07-15'),
          (3, CAST( 2.5 AS DOUBLE), '2024-07-16')
        """
      Given statement template
        """
        CREATE TABLE set_tz_lat_mid_pq (
          mid_id INT,
          flt DOUBLE,
          ts TIMESTAMP,
          bad_int STRING,
          d_key DATE,
          min_v INT
        ) USING parquet LOCATION {{ mid_loc.sql }}
        """
      Given statement
        """
        INSERT INTO set_tz_lat_mid_pq VALUES
          (10, CAST(-3.0 AS DOUBLE), TIMESTAMP '2024-07-16 01:30:00Z', 'not-an-int', DATE '2024-07-14', 100),
          (12, CAST( 1.0 AS DOUBLE), TIMESTAMP '2024-07-15 02:00:00Z', '99',         DATE '2024-07-14', 100),
          (20, CAST( 2.0 AS DOUBLE), TIMESTAMP '2024-07-16 02:30:00Z', '75',         DATE '2024-07-15', 100)
        """
      When query
        """
        WITH i1_ny AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 150),
            (TIMESTAMP '2024-07-15 03:00:00Z', 250),
            (TIMESTAMP '2024-07-16 01:00:00Z', 60),
            (TIMESTAMP '2024-07-16 02:30:00Z', 180)
          AS t(ts, v)
        )
        SELECT o.id, CAST(o.parsed_d AS STRING) AS ds, lat.res
        FROM (
          SELECT id, flt, CAST(bad_date AS DATE) AS parsed_d
          FROM set_tz_lat_outer_pq
        ) o
        LEFT JOIN LATERAL (
          SELECT SUM(CAST(m.bad_int AS INT)) AS res
          FROM set_tz_lat_mid_pq m
          WHERE m.flt > CAST(0.0 AS DOUBLE)
            AND CAST(m.ts AS DATE) = o.parsed_d
            AND (
              SELECT SUM(i.v)
              FROM i1_ny i
              WHERE CAST(i.ts AS DATE) = m.d_key
              GROUP BY i.ts
              HAVING SUM(i.v) > m.min_v
            ) > 50
        ) lat ON TRUE
        WHERE o.flt > CAST(0.0 AS DOUBLE)
        ORDER BY o.id
        """
      Then query result ordered
        | id | ds         | res  |
        | 2  | 2024-07-15 | 75   |
        | 3  | 2024-07-16 | NULL |
      When query
        """
        WITH i1_ny AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 150),
            (TIMESTAMP '2024-07-15 03:00:00Z', 250),
            (TIMESTAMP '2024-07-16 01:00:00Z', 60),
            (TIMESTAMP '2024-07-16 02:30:00Z', 180)
          AS t(ts, v)
        ),
        n_tbl AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 02:00:00Z', 'bad-n-int', DATE '2024-07-14', 100),
            (TIMESTAMP '2024-07-16 02:30:00Z', '88',        DATE '2024-07-15', 100)
          AS t(ts, n_int, i_key, min_v)
        )
        SELECT sub.id, CAST(sub.parsed_d AS STRING) AS ds, sub.res
        FROM (
          SELECT
            o.id,
            o.flt,
            o.parsed_d,
            (
              SELECT SUM(CAST(m.bad_int AS INT))
              FROM set_tz_lat_mid_pq m
              WHERE m.flt > CAST(0.0 AS DOUBLE)
                AND CAST(m.ts AS DATE) = o.parsed_d
                AND (
                  SELECT SUM(CAST(n.n_int AS INT))
                  FROM n_tbl n
                  WHERE CAST(n.ts AS DATE) = m.d_key
                    AND (
                      SELECT SUM(i.v)
                      FROM i1_ny i
                      WHERE CAST(i.ts AS DATE) = n.i_key
                      GROUP BY i.ts
                      HAVING SUM(i.v) > n.min_v
                    ) > 50
                ) > 10
            ) AS res
          FROM (
            SELECT id, flt, CAST(bad_date AS DATE) AS parsed_d
            FROM set_tz_lat_outer_pq
          ) o
        ) sub
        WHERE sub.flt > CAST(0.0 AS DOUBLE) AND sub.res > 50
        ORDER BY sub.id
        """
      Then query result ordered
        | id | ds         | res |
        | 2  | 2024-07-15 | 75  |
      When query
        """
        WITH i1_ny AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 150),
            (TIMESTAMP '2024-07-15 03:00:00Z', 250),
            (TIMESTAMP '2024-07-16 01:00:00Z', 60),
            (TIMESTAMP '2024-07-16 02:30:00Z', 180)
          AS t(ts, v)
        )
        SELECT o.id, CAST(o.parsed_d AS STRING) AS ds, lat.res
        FROM (
          SELECT id, flt, CAST(bad_date AS DATE) AS parsed_d
          FROM set_tz_lat_outer_pq
        ) o
        JOIN LATERAL (
          SELECT SUM(CAST(m.bad_int AS INT)) AS res
          FROM set_tz_lat_mid_pq m
          WHERE m.flt > CAST(0.0 AS DOUBLE)
            AND CAST(m.ts AS DATE) = o.parsed_d
            AND (
              SELECT SUM(i.v)
              FROM i1_ny i
              WHERE CAST(i.ts AS DATE) = m.d_key
              GROUP BY i.ts
              HAVING SUM(i.v) > m.min_v
            ) > 50
        ) lat ON o.flt > CAST(0.0 AS DOUBLE) AND lat.res > 50
        ORDER BY o.id
        """
      Then query result ordered
        | id | ds         | res |
        | 2  | 2024-07-15 | 75  |
      When query
        """
        WITH i1_ny AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 150),
            (TIMESTAMP '2024-07-15 03:00:00Z', 250),
            (TIMESTAMP '2024-07-16 01:00:00Z', 60),
            (TIMESTAMP '2024-07-16 02:30:00Z', 180)
          AS t(ts, v)
        )
        SELECT o.id, CAST(o.parsed_d AS STRING) AS ds, lat.res
        FROM (
          SELECT id, flt, CAST(bad_date AS DATE) AS parsed_d
          FROM set_tz_lat_outer_pq
        ) o
        JOIN LATERAL (
          SELECT SUM(CAST(m.bad_int AS INT)) AS res
          FROM set_tz_lat_mid_pq m
          WHERE m.flt > CAST(0.0 AS DOUBLE)
            AND CAST(m.ts AS DATE) = o.parsed_d
            AND (
              SELECT SUM(i.v)
              FROM i1_ny i
              WHERE CAST(i.ts AS DATE) = m.d_key
              GROUP BY i.ts
              HAVING SUM(i.v) > m.min_v
            ) > 50
        ) lat ON o.flt > CAST(0.0 AS DOUBLE)
        ORDER BY o.id
        """
      Then query result ordered
        | id | ds         | res  |
        | 2  | 2024-07-15 | 75   |
        | 3  | 2024-07-16 | NULL |
      When query
        """
        WITH i1_ny AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 150),
            (TIMESTAMP '2024-07-15 03:00:00Z', 250),
            (TIMESTAMP '2024-07-16 01:00:00Z', 60),
            (TIMESTAMP '2024-07-16 02:30:00Z', 180)
          AS t(ts, v)
        )
        SELECT o.id, CAST(o.parsed_d AS STRING) AS ds, lat.res
        FROM (
          SELECT id, flt, CAST(bad_date AS DATE) AS parsed_d
          FROM set_tz_lat_outer_pq
        ) o
        JOIN LATERAL (
          SELECT SUM(CAST(m.bad_int AS INT)) AS res
          FROM set_tz_lat_mid_pq m
          WHERE m.flt > CAST(0.0 AS DOUBLE)
            AND CAST(m.ts AS DATE) = o.parsed_d
            AND (
              SELECT SUM(i.v)
              FROM i1_ny i
              WHERE CAST(i.ts AS DATE) = m.d_key
              GROUP BY i.ts
              HAVING SUM(i.v) > m.min_v
            ) > 50
        ) lat ON o.flt > CAST(0.0 AS DOUBLE)
        WHERE o.id > 0
        ORDER BY o.id
        """
      Then query result ordered
        | id | ds         | res  |
        | 2  | 2024-07-15 | 75   |
        | 3  | 2024-07-16 | NULL |

    @spark-4
    Scenario: Volatile and seeded-random outer filters and projections with 2-level nested non-UTC scalar subqueries
      Given variable outer_loc for temporary directory set_tz_rand_outer_pq
      Given variable no_j14_loc for temporary directory set_tz_rand_no_j14_pq
      Given variable mid_loc for temporary directory set_tz_rand_mid_pq
      Given config spark.sql.session.timeZone = UTC
      Given config spark.sql.ansi.enabled = true
      Given final statement
        """
        DROP TABLE IF EXISTS set_tz_rand_outer_pq
        """
      Given final statement
        """
        DROP TABLE IF EXISTS set_tz_rand_no_j14_pq
        """
      Given final statement
        """
        DROP TABLE IF EXISTS set_tz_rand_mid_pq
        """
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE 'America/New_York'
        """
      Given statement template
        """
        CREATE TABLE set_tz_rand_outer_pq (
          id INT,
          flt DOUBLE,
          d DATE
        ) USING parquet LOCATION {{ outer_loc.sql }}
        """
      Given statement
        """
        INSERT INTO set_tz_rand_outer_pq VALUES
          (1, CAST(-1.0 AS DOUBLE),   DATE '2024-07-14'),
          (2, CAST( 1.5 AS DOUBLE),   DATE '2024-07-15'),
          (3, CAST( 2.5 AS DOUBLE),   DATE '2024-07-16'),
          (4, CAST( 3.5 AS DOUBLE),   DATE '2024-07-17'),
          (5, CAST(-999.0 AS DOUBLE), DATE '2024-07-18')
        """
      Given statement template
        """
        CREATE TABLE set_tz_rand_no_j14_pq (
          id INT,
          flt DOUBLE,
          d DATE
        ) USING parquet LOCATION {{ no_j14_loc.sql }}
        """
      Given statement
        """
        INSERT INTO set_tz_rand_no_j14_pq VALUES
          (2, CAST(1.5 AS DOUBLE), DATE '2024-07-15'),
          (3, CAST(2.5 AS DOUBLE), DATE '2024-07-16')
        """
      Given statement template
        """
        CREATE TABLE set_tz_rand_mid_pq (
          mid_id INT,
          flt DOUBLE,
          ts TIMESTAMP,
          val INT,
          d_key DATE,
          min_v INT
        ) USING parquet LOCATION {{ mid_loc.sql }}
        """
      Given statement
        """
        INSERT INTO set_tz_rand_mid_pq VALUES
          (12, CAST(1.0 AS DOUBLE), TIMESTAMP '2024-07-15 02:00:00Z', 99,  DATE '2024-07-14', 100),
          (20, CAST(2.0 AS DOUBLE), TIMESTAMP '2024-07-16 02:30:00Z', 75,  DATE '2024-07-15', 100),
          (30, CAST(3.0 AS DOUBLE), TIMESTAMP '2024-07-18 02:30:00Z', 600, DATE '2024-07-15', 100)
        """
      When query
        """
        WITH i1_ny AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 150),
            (TIMESTAMP '2024-07-15 03:00:00Z', 250),
            (TIMESTAMP '2024-07-16 01:00:00Z', 60),
            (TIMESTAMP '2024-07-16 02:30:00Z', 180)
          AS t(ts, v)
        )
        SELECT sub.id, CAST(sub.d AS STRING) AS ds, sub.res
        FROM (
          SELECT
            o.id,
            o.flt,
            o.d,
            (
              SELECT SUM(m.val)
              FROM set_tz_rand_mid_pq m
              WHERE m.flt > CAST(0.0 AS DOUBLE)
                AND CAST(m.ts AS DATE) = o.d
                AND (
                  SELECT SUM(i.v)
                  FROM i1_ny i
                  WHERE CAST(i.ts AS DATE) = m.d_key
                  GROUP BY i.ts
                  HAVING SUM(i.v) > m.min_v
                ) > 50
            ) AS res
          FROM set_tz_rand_outer_pq o
        ) sub
        WHERE rand() >= CAST(0.0 AS DOUBLE) AND sub.flt > CAST(0.0 AS DOUBLE)
        ORDER BY sub.id
        """
      Then query result ordered
        | id | ds         | res  |
        | 2  | 2024-07-15 | 75   |
        | 3  | 2024-07-16 | NULL |
        | 4  | 2024-07-17 | 600  |
      When query
        """
        WITH i1_ny AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 150),
            (TIMESTAMP '2024-07-15 03:00:00Z', 250),
            (TIMESTAMP '2024-07-16 01:00:00Z', 60),
            (TIMESTAMP '2024-07-16 02:30:00Z', 180)
          AS t(ts, v)
        )
        SELECT sub.id, CAST(sub.d AS STRING) AS ds, sub.res
        FROM (
          SELECT
            o.id,
            o.flt,
            o.d,
            (
              SELECT SUM(m.val)
              FROM set_tz_rand_mid_pq m
              WHERE m.flt > CAST(0.0 AS DOUBLE)
                AND CAST(m.ts AS DATE) = o.d
                AND (
                  SELECT SUM(i.v)
                  FROM i1_ny i
                  WHERE CAST(i.ts AS DATE) = m.d_key
                  GROUP BY i.ts
                  HAVING SUM(i.v) > m.min_v
                ) > 50
            ) AS res
          FROM set_tz_rand_outer_pq o
        ) sub
        WHERE rand(42) >= CAST(0.0 AS DOUBLE) AND sub.flt > CAST(0.0 AS DOUBLE)
        ORDER BY sub.id
        """
      Then query result ordered
        | id | ds         | res  |
        | 2  | 2024-07-15 | 75   |
        | 3  | 2024-07-16 | NULL |
        | 4  | 2024-07-17 | 600  |
      When query
        """
        WITH i1_ny AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 150),
            (TIMESTAMP '2024-07-15 03:00:00Z', 250),
            (TIMESTAMP '2024-07-16 01:00:00Z', 60),
            (TIMESTAMP '2024-07-16 02:30:00Z', 180)
          AS t(ts, v)
        )
        SELECT sub.id, sub.r >= CAST(0.0 AS DOUBLE) AS r_ok, CAST(sub.d AS STRING) AS ds, sub.res
        FROM (
          SELECT
            rand(42) AS r,
            o.id,
            o.flt,
            o.d,
            (
              SELECT SUM(m.val)
              FROM set_tz_rand_mid_pq m
              WHERE m.flt > CAST(0.0 AS DOUBLE)
                AND CAST(m.ts AS DATE) = o.d
                AND (
                  SELECT SUM(i.v)
                  FROM i1_ny i
                  WHERE CAST(i.ts AS DATE) = m.d_key
                  GROUP BY i.ts
                  HAVING SUM(i.v) > m.min_v
                ) > 50
            ) AS res
          FROM set_tz_rand_no_j14_pq o
        ) sub
        WHERE sub.flt > CAST(0.0 AS DOUBLE) AND sub.r >= CAST(0.0 AS DOUBLE)
        ORDER BY sub.id
        """
      Then query result ordered
        | id | r_ok | ds         | res  |
        | 2  | true | 2024-07-15 | 75   |
        | 3  | true | 2024-07-16 | NULL |
      When query
        """
        WITH i1_ny AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 150),
            (TIMESTAMP '2024-07-15 03:00:00Z', 250),
            (TIMESTAMP '2024-07-16 01:00:00Z', 60),
            (TIMESTAMP '2024-07-16 02:30:00Z', 180)
          AS t(ts, v)
        ),
        v AS (
          SELECT id, flt, d, rand() AS r
          FROM set_tz_rand_outer_pq
          WHERE flt > CAST(0.0 AS DOUBLE) AND rand() >= CAST(0.0 AS DOUBLE)
        )
        SELECT
          v.id,
          v.r >= CAST(0.0 AS DOUBLE) AS r_ok,
          CAST(v.d AS STRING) AS ds,
          (
            SELECT SUM(m.val)
            FROM set_tz_rand_mid_pq m
            WHERE m.flt > CAST(0.0 AS DOUBLE)
              AND CAST(m.ts AS DATE) = v.d
              AND (
                SELECT SUM(i.v)
                FROM i1_ny i
                WHERE CAST(i.ts AS DATE) = m.d_key
                GROUP BY i.ts
                HAVING SUM(i.v) > m.min_v
              ) > 50
          ) AS res
        FROM v
        ORDER BY v.id
        """
      Then query result ordered
        | id | r_ok | ds         | res  |
        | 2  | true | 2024-07-15 | 75   |
        | 3  | true | 2024-07-16 | NULL |
        | 4  | true | 2024-07-17 | 600  |
      When query
        """
        WITH i1_ny AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 150),
            (TIMESTAMP '2024-07-15 03:00:00Z', 250),
            (TIMESTAMP '2024-07-16 01:00:00Z', 60),
            (TIMESTAMP '2024-07-16 02:30:00Z', 180)
          AS t(ts, v)
        ),
        v AS (
          SELECT id, flt, d, rand() AS r
          FROM set_tz_rand_outer_pq
          WHERE flt > CAST(0.0 AS DOUBLE) AND rand() >= CAST(0.0 AS DOUBLE)
        )
        SELECT
          v.id,
          v.r >= CAST(0.0 AS DOUBLE) AS r_ok,
          (
            SELECT m.val
            FROM set_tz_rand_mid_pq m
            WHERE CAST(m.ts AS DATE) = v.d
          ) AS res1,
          (
            SELECT SUM(m.val)
            FROM set_tz_rand_mid_pq m
            WHERE m.flt > CAST(0.0 AS DOUBLE)
              AND CAST(m.ts AS DATE) = v.d
              AND (
                SELECT SUM(i.v)
                FROM i1_ny i
                WHERE CAST(i.ts AS DATE) = m.d_key
                GROUP BY i.ts
                HAVING SUM(i.v) > m.min_v
              ) > 50
          ) AS res2
        FROM v
        ORDER BY v.id
        """
      Then query result ordered
        | id | r_ok | res1 | res2 |
        | 2  | true | 75   | 75   |
        | 3  | true | NULL | NULL |
        | 4  | true | 600  | 600  |
      When query
        """
        WITH i1_ny AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 150),
            (TIMESTAMP '2024-07-15 03:00:00Z', 250),
            (TIMESTAMP '2024-07-16 01:00:00Z', 60),
            (TIMESTAMP '2024-07-16 02:30:00Z', 180)
          AS t(ts, v)
        )
        SELECT s2.id, CAST(s2.d AS STRING) AS ds, s2.res
        FROM (
          SELECT /*+ REPARTITION(2) */ DISTINCT
            o.id,
            o.flt,
            o.d,
            (
              SELECT SUM(m.val)
              FROM set_tz_rand_mid_pq m
              WHERE m.flt > CAST(0.0 AS DOUBLE)
                AND CAST(m.ts AS DATE) = o.d
                AND (
                  SELECT SUM(i.v)
                  FROM i1_ny i
                  WHERE CAST(i.ts AS DATE) = m.d_key
                  GROUP BY i.ts
                  HAVING SUM(i.v) > m.min_v
                ) > 50
            ) AS res
          FROM set_tz_rand_outer_pq o
        ) s2
        WHERE rand(42) >= CAST(0.0 AS DOUBLE) AND s2.flt > CAST(0.0 AS DOUBLE)
        ORDER BY s2.id
        """
      Then query result ordered
        | id | ds         | res  |
        | 2  | 2024-07-15 | 75   |
        | 3  | 2024-07-16 | NULL |
        | 4  | 2024-07-17 | 600  |
      When query
        """
        WITH i1_ny AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 150),
            (TIMESTAMP '2024-07-15 03:00:00Z', 250),
            (TIMESTAMP '2024-07-16 01:00:00Z', 60),
            (TIMESTAMP '2024-07-16 02:30:00Z', 180)
          AS t(ts, v)
        ),
        v_seed AS (
          SELECT id, d, rand(42) AS rs
          FROM set_tz_rand_outer_pq
          WHERE flt > CAST(0.0 AS DOUBLE) AND rand() >= CAST(0.0 AS DOUBLE)
        ),
        v_dist AS (
          SELECT DISTINCT id, d
          FROM set_tz_rand_outer_pq
          WHERE flt > CAST(0.0 AS DOUBLE) AND rand() >= CAST(0.0 AS DOUBLE)
        )
        SELECT
          s.id,
          s.rs >= CAST(0.0 AS DOUBLE) AS rs_ok,
          (
            SELECT SUM(m.val)
            FROM set_tz_rand_mid_pq m
            WHERE m.flt > CAST(0.0 AS DOUBLE)
              AND CAST(m.ts AS DATE) = s.d
              AND (
                SELECT SUM(i.v)
                FROM i1_ny i
                WHERE CAST(i.ts AS DATE) = m.d_key
                GROUP BY i.ts
                HAVING SUM(i.v) > m.min_v
              ) > 50
          ) AS res_seed,
          (
            SELECT SUM(m.val)
            FROM set_tz_rand_mid_pq m
            WHERE m.flt > CAST(0.0 AS DOUBLE)
              AND CAST(m.ts AS DATE) = u.d
              AND (
                SELECT SUM(i.v)
                FROM i1_ny i
                WHERE CAST(i.ts AS DATE) = m.d_key
                GROUP BY i.ts
                HAVING SUM(i.v) > m.min_v
              ) > 50
          ) AS res_join
        FROM v_seed s
        JOIN v_dist u ON s.id = u.id
        ORDER BY s.id
        """
      Then query result ordered
        | id | rs_ok | res_seed | res_join |
        | 2  | true  | 75       | 75       |
        | 3  | true  | NULL     | NULL     |
        | 4  | true  | 600      | 600      |
      When query
        """
        WITH i1_ny AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 150),
            (TIMESTAMP '2024-07-15 03:00:00Z', 250),
            (TIMESTAMP '2024-07-16 01:00:00Z', 60),
            (TIMESTAMP '2024-07-16 02:30:00Z', 180)
          AS t(ts, v)
        ),
        v_lim AS (
          SELECT id, d, rand() AS r
          FROM set_tz_rand_outer_pq
          WHERE flt > CAST(0.0 AS DOUBLE)
          ORDER BY id
          LIMIT 10
        )
        SELECT
          v_lim.id,
          v_lim.r >= CAST(0.0 AS DOUBLE) AS r_ok,
          (
            SELECT SUM(m.val)
            FROM set_tz_rand_mid_pq m
            WHERE m.flt > CAST(0.0 AS DOUBLE)
              AND CAST(m.ts AS DATE) = v_lim.d
              AND (
                SELECT SUM(i.v)
                FROM i1_ny i
                WHERE CAST(i.ts AS DATE) = m.d_key
                GROUP BY i.ts
                HAVING SUM(i.v) > m.min_v
              ) > 50
          ) AS res
        FROM v_lim
        ORDER BY v_lim.id
        """
      Then query result ordered
        | id | r_ok | res  |
        | 2  | true | 75   |
        | 3  | true | NULL |
        | 4  | true | 600  |
      When query
        """
        WITH i1_ny AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 150),
            (TIMESTAMP '2024-07-15 03:00:00Z', 250),
            (TIMESTAMP '2024-07-16 01:00:00Z', 60),
            (TIMESTAMP '2024-07-16 02:30:00Z', 180)
          AS t(ts, v)
        ),
        helper AS (
          SELECT * FROM VALUES (1), (2) AS h(id)
        ),
        rep_outer AS (
          SELECT 2 AS id, CAST(1.5 AS DOUBLE) AS flt, DATE '2024-07-15' AS d
          FROM range(0, 24)
          UNION ALL
          SELECT 1 AS id, CAST(-1.0 AS DOUBLE) AS flt, DATE '2024-07-14' AS d
        ),
        v1a AS (
          SELECT o.id, o.d
          FROM rep_outer o
          WHERE o.flt > CAST(0.0 AS DOUBLE)
            AND (
              SELECT COUNT(*)
              FROM helper h
              WHERE h.id = o.id AND rand() < CAST(0.5 AS DOUBLE)
            ) > 0
        ),
        eval1a AS (
          SELECT
            v.id,
            (
              SELECT SUM(m.val)
              FROM set_tz_rand_mid_pq m
              WHERE m.flt > CAST(0.0 AS DOUBLE)
                AND CAST(m.ts AS DATE) = v.d
                AND (
                  SELECT SUM(i.v)
                  FROM i1_ny i
                  WHERE CAST(i.ts AS DATE) = m.d_key
                  GROUP BY i.ts
                  HAVING SUM(i.v) > m.min_v
                ) > 50
            ) AS res
          FROM v1a v
        ),
        v1b AS (
          SELECT
            2 AS id,
            DATE_ADD(
              DATE '2024-07-15',
              2 * CAST((
                SELECT COUNT(*)
                FROM helper h
                WHERE h.id = CAST(2 AS INT) + CAST(r.id * 0 AS INT)
                  AND rand() < CAST(0.5 AS DOUBLE)
              ) AS INT)
            ) AS shifted_d
          FROM range(0, 24) r
        ),
        eval1b AS (
          SELECT
            CAST(v.shifted_d AS STRING) AS ds,
            (
              SELECT SUM(m.val)
              FROM set_tz_rand_mid_pq m
              WHERE m.mid_id >= 20
                AND CAST(m.ts AS DATE) = v.shifted_d
                AND (
                  SELECT SUM(i.v)
                  FROM i1_ny i
                  WHERE CAST(i.ts AS DATE) = m.d_key
                  GROUP BY i.ts
                  HAVING SUM(i.v) > m.min_v
                ) > 50
            ) AS res
          FROM v1b v
        )
        SELECT
          (
            SELECT COALESCE(SUM(CASE WHEN res IS DISTINCT FROM 75 THEN 1 ELSE 0 END), 0)
            FROM eval1a
          ) AS bad_1a,
          (
            SELECT COALESCE(SUM(
              CASE
                WHEN (ds = '2024-07-15' AND res = 75) OR (ds = '2024-07-17' AND res = 600)
                THEN 0
                ELSE 1
              END
            ), 0)
            FROM eval1b
          ) AS bad_1b
        """
      Then query result ordered
        | bad_1a | bad_1b |
        | 0      | 0      |

    @spark-4
    Scenario: Single-evaluation outer domain sharing across window limits, unions, ANSI casts, mark joins, and lateral joins
      Given variable outer_loc for temporary directory set_tz_share_outer_pq
      Given variable mid_loc for temporary directory set_tz_share_mid_pq
      Given variable raw_loc for temporary directory set_tz_share_raw_pq
      Given variable helper_loc for temporary directory set_tz_share_helper_pq
      Given config spark.sql.session.timeZone = UTC
      Given config spark.sql.ansi.enabled = true
      Given final statement
        """
        DROP TABLE IF EXISTS set_tz_share_outer_pq
        """
      Given final statement
        """
        DROP TABLE IF EXISTS set_tz_share_mid_pq
        """
      Given final statement
        """
        DROP TABLE IF EXISTS set_tz_share_raw_pq
        """
      Given final statement
        """
        DROP TABLE IF EXISTS set_tz_share_helper_pq
        """
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE 'America/New_York'
        """
      Given statement template
        """
        CREATE TABLE set_tz_share_outer_pq (
          id INT,
          flt DOUBLE,
          d DATE
        ) USING parquet LOCATION {{ outer_loc.sql }}
        """
      Given statement
        """
        INSERT INTO set_tz_share_outer_pq VALUES
          (1, CAST(-1.0 AS DOUBLE),   DATE '2024-07-14'),
          (2, CAST( 1.5 AS DOUBLE),   DATE '2024-07-15'),
          (3, CAST( 2.5 AS DOUBLE),   DATE '2024-07-16'),
          (4, CAST( 3.5 AS DOUBLE),   DATE '2024-07-17'),
          (5, CAST(-999.0 AS DOUBLE), DATE '2024-07-18')
        """
      Given statement template
        """
        CREATE TABLE set_tz_share_mid_pq (
          mid_id INT,
          flt DOUBLE,
          ts TIMESTAMP,
          val INT,
          d_key DATE,
          min_v INT
        ) USING parquet LOCATION {{ mid_loc.sql }}
        """
      Given statement
        """
        INSERT INTO set_tz_share_mid_pq VALUES
          (12, CAST(1.0 AS DOUBLE), TIMESTAMP '2024-07-15 02:00:00Z', 99,  DATE '2024-07-14', 100),
          (20, CAST(2.0 AS DOUBLE), TIMESTAMP '2024-07-16 02:30:00Z', 75,  DATE '2024-07-15', 100),
          (30, CAST(3.0 AS DOUBLE), TIMESTAMP '2024-07-18 02:30:00Z', 600, DATE '2024-07-15', 100)
        """
      Given statement template
        """
        CREATE TABLE set_tz_share_raw_pq (
          id INT,
          bad_date STRING
        ) USING parquet LOCATION {{ raw_loc.sql }}
        """
      Given statement
        """
        INSERT INTO set_tz_share_raw_pq VALUES
          (1, 'NOT_A_DATE'),
          (2, '2024-07-15')
        """
      Given statement template
        """
        CREATE TABLE set_tz_share_helper_pq (
          id INT
        ) USING parquet LOCATION {{ helper_loc.sql }}
        """
      Given statement
        """
        INSERT INTO set_tz_share_helper_pq VALUES (1), (2), (3), (4), (5)
        """
      When query
        """
        WITH i1_ny AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 150),
            (TIMESTAMP '2024-07-15 03:00:00Z', 250),
            (TIMESTAMP '2024-07-16 01:00:00Z', 60),
            (TIMESTAMP '2024-07-16 02:30:00Z', 180)
          AS t(ts, v)
        ),
        v AS (
          SELECT id, d, SUM(rand()) OVER (ORDER BY id ASC) AS rw
          FROM VALUES
            (99, DATE '2024-07-18'),
            (4, DATE '2024-07-17'),
            (2, DATE '2024-07-15')
          AS o(id, d)
          LIMIT 1
        )
        SELECT
          v.id,
          v.rw >= CAST(0.0 AS DOUBLE) AS rw_ok,
          CAST(v.d AS STRING) AS ds,
          (
            SELECT SUM(m.val)
            FROM set_tz_share_mid_pq m
            WHERE m.flt > CAST(0.0 AS DOUBLE)
              AND CAST(m.ts AS DATE) = v.d
              AND (
                SELECT SUM(i.v)
                FROM i1_ny i
                WHERE CAST(i.ts AS DATE) = m.d_key
                GROUP BY i.ts
                HAVING SUM(i.v) > m.min_v
              ) > 50
          ) AS res
        FROM v
        """
      Then query result ordered
        | id | rw_ok | ds         | res |
        | 2  | true  | 2024-07-15 | 75  |
      When query
        """
        WITH i1_ny AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 150),
            (TIMESTAMP '2024-07-15 03:00:00Z', 250),
            (TIMESTAMP '2024-07-16 01:00:00Z', 60),
            (TIMESTAMP '2024-07-16 02:30:00Z', 180)
          AS t(ts, v)
        ),
        v_lim AS (
          SELECT * FROM (
            SELECT 2 AS id, DATE '2024-07-15' AS d
            UNION ALL
            SELECT 4 AS id, DATE '2024-07-17' AS d
          ) u
          LIMIT 1
        ),
        eval_lim AS (
          SELECT
            v_lim.id,
            (
              SELECT SUM(m.val)
              FROM set_tz_share_mid_pq m
              WHERE m.flt > CAST(0.0 AS DOUBLE)
                AND CAST(m.ts AS DATE) = v_lim.d
                AND (
                  SELECT SUM(i.v)
                  FROM i1_ny i
                  WHERE CAST(i.ts AS DATE) = m.d_key
                  GROUP BY i.ts
                  HAVING SUM(i.v) > m.min_v
                ) > 50
            ) AS res
          FROM v_lim
        ),
        u_mid AS (
          SELECT 2 AS id, DATE '2024-07-15' AS d, CAST(1.0 AS DOUBLE) AS r
          UNION ALL
          SELECT id, d, rand() AS r
          FROM VALUES (2, DATE '2024-07-15') AS o(id, d)
        ),
        v_mid AS (
          SELECT id, d, r, monotonically_increasing_id() AS mid, spark_partition_id() AS pid
          FROM u_mid
        ),
        eval_mid AS (
          SELECT
            v_mid.id,
            v_mid.r >= CAST(0.0 AS DOUBLE) AS rok,
            v_mid.mid >= 0 AS mok,
            v_mid.pid >= 0 AS pok,
            (
              SELECT SUM(m.val)
              FROM set_tz_share_mid_pq m
              WHERE m.flt > CAST(0.0 AS DOUBLE)
                AND CAST(m.ts AS DATE) = v_mid.d
                AND (
                  SELECT SUM(i.v)
                  FROM i1_ny i
                  WHERE CAST(i.ts AS DATE) = m.d_key
                  GROUP BY i.ts
                  HAVING SUM(i.v) > m.min_v
                ) > 50
            ) AS res
          FROM v_mid
        )
        SELECT
          (
            SELECT SUM(
              CASE
                WHEN (id = 2 AND res = 75) OR (id = 4 AND res = 600) THEN 0
                ELSE 1
              END
            )
            FROM eval_lim
          ) AS bad_lim,
          (
            SELECT SUM(
              CASE
                WHEN id = 2 AND rok AND mok AND pok AND res = 75 THEN 0
                ELSE 1
              END
            )
            FROM eval_mid
          ) AS bad_mid
        """
      Then query result ordered
        | bad_lim | bad_mid |
        | 0       | 0       |
      When query
        """
        WITH i1_ny AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 150),
            (TIMESTAMP '2024-07-15 03:00:00Z', 250),
            (TIMESTAMP '2024-07-16 01:00:00Z', 60),
            (TIMESTAMP '2024-07-16 02:30:00Z', 180)
          AS t(ts, v)
        ),
        v3a AS (
          SELECT id, CAST(bad_date AS DATE) AS parsed_d
          FROM (
            SELECT * FROM set_tz_share_raw_pq
            WHERE (id + CAST(rand() * CAST(0.0 AS DOUBLE) AS INT)) > 1
          ) sub
        ),
        v3c AS (
          SELECT id, CAST(bad_date AS DATE) AS parsed_d
          FROM (
            SELECT * FROM set_tz_share_raw_pq
            WHERE (id + CAST(rand() * CAST(0.0 AS DOUBLE) AS INT)) > 1
          ) sub
          GROUP BY id, CAST(bad_date AS DATE)
        ),
        v3d AS (
          SELECT id, rn, CAST(bad_date AS DATE) AS parsed_d
          FROM (
            SELECT id, bad_date, ROW_NUMBER() OVER (ORDER BY id) AS rn
            FROM set_tz_share_raw_pq
            WHERE (id + CAST(rand() * CAST(0.0 AS DOUBLE) AS INT)) > 1
          ) w
          WHERE CAST(bad_date AS DATE) >= DATE '2024-01-01' AND rand() >= CAST(0.0 AS DOUBLE)
        )
        SELECT
          a.id,
          d.rn,
          CAST(a.parsed_d AS STRING) AS ds,
          (
            SELECT SUM(m.val)
            FROM set_tz_share_mid_pq m
            WHERE m.flt > CAST(0.0 AS DOUBLE)
              AND CAST(m.ts AS DATE) = a.parsed_d
              AND (
                SELECT SUM(i.v)
                FROM i1_ny i
                WHERE CAST(i.ts AS DATE) = m.d_key
                GROUP BY i.ts
                HAVING SUM(i.v) > m.min_v
              ) > 50
          ) AS res_a,
          (
            SELECT SUM(m.val)
            FROM set_tz_share_mid_pq m
            WHERE m.flt > CAST(0.0 AS DOUBLE)
              AND CAST(m.ts AS DATE) = c.parsed_d
              AND (
                SELECT SUM(i.v)
                FROM i1_ny i
                WHERE CAST(i.ts AS DATE) = m.d_key
                GROUP BY i.ts
                HAVING SUM(i.v) > m.min_v
              ) > 50
          ) AS res_c,
          (
            SELECT SUM(m.val)
            FROM set_tz_share_mid_pq m
            WHERE m.flt > CAST(0.0 AS DOUBLE)
              AND CAST(m.ts AS DATE) = d.parsed_d
              AND (
                SELECT SUM(i.v)
                FROM i1_ny i
                WHERE CAST(i.ts AS DATE) = m.d_key
                GROUP BY i.ts
                HAVING SUM(i.v) > m.min_v
              ) > 50
          ) AS res_d
        FROM v3a a
        JOIN v3c c ON a.id = c.id
        JOIN v3d d ON a.id = d.id
        """
      Then query result ordered
        | id | rn | ds         | res_a | res_c | res_d |
        | 2  | 1  | 2024-07-15 | 75    | 75    | 75    |
      When query
        """
        WITH i1_ny AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 150),
            (TIMESTAMP '2024-07-15 03:00:00Z', 250),
            (TIMESTAMP '2024-07-16 01:00:00Z', 60),
            (TIMESTAMP '2024-07-16 02:30:00Z', 180)
          AS t(ts, v)
        ),
        v_r1 AS (
          SELECT
            o.id,
            o.d,
            EXISTS (
              SELECT 1 FROM set_tz_share_helper_pq h
              WHERE h.id = o.id AND rand() < CAST(0.5 AS DOUBLE)
            ) AS flag
          FROM set_tz_share_outer_pq o
          WHERE o.flt > CAST(0.0 AS DOUBLE)
        ),
        v_r5 AS (
          SELECT
            o.id,
            o.d,
            EXISTS (
              SELECT 1 FROM set_tz_share_helper_pq h
              WHERE h.id = o.id
            ) AS flag
          FROM set_tz_share_outer_pq o
          WHERE o.flt > CAST(0.0 AS DOUBLE) AND rand() >= CAST(0.0 AS DOUBLE)
        ),
        v_r10 AS (
          SELECT o.id, o.d, lat.hid
          FROM (
            SELECT * FROM set_tz_share_outer_pq
            WHERE flt > CAST(0.0 AS DOUBLE) AND rand() >= CAST(0.0 AS DOUBLE)
          ) o
          LEFT JOIN LATERAL (
            SELECT h.id AS hid
            FROM set_tz_share_helper_pq h
            WHERE h.id = o.id
          ) lat ON TRUE
        ),
        v_r11 AS (
          SELECT o.id, o.d, lat.hid
          FROM (
            SELECT * FROM set_tz_share_outer_pq
            WHERE flt > CAST(0.0 AS DOUBLE) AND rand() >= CAST(0.0 AS DOUBLE)
          ) o
          JOIN LATERAL (
            SELECT h.id AS hid
            FROM set_tz_share_helper_pq h
            WHERE h.id = o.id
          ) lat
        )
        SELECT
          r1.id,
          (r1.flag IS NOT NULL AND r5.flag IS NOT NULL) AS flags_ok,
          r10.hid AS hid_left,
          r11.hid AS hid_inner,
          CAST(r1.d AS STRING) AS ds,
          (
            SELECT SUM(m.val)
            FROM set_tz_share_mid_pq m
            WHERE m.flt > CAST(0.0 AS DOUBLE)
              AND CAST(m.ts AS DATE) = r1.d
              AND (
                SELECT SUM(i.v)
                FROM i1_ny i
                WHERE CAST(i.ts AS DATE) = m.d_key
                GROUP BY i.ts
                HAVING SUM(i.v) > m.min_v
              ) > 50
          ) AS res_r1,
          (
            SELECT SUM(m.val)
            FROM set_tz_share_mid_pq m
            WHERE m.flt > CAST(0.0 AS DOUBLE)
              AND CAST(m.ts AS DATE) = r5.d
              AND (
                SELECT SUM(i.v)
                FROM i1_ny i
                WHERE CAST(i.ts AS DATE) = m.d_key
                GROUP BY i.ts
                HAVING SUM(i.v) > m.min_v
              ) > 50
          ) AS res_r5,
          (
            SELECT SUM(m.val)
            FROM set_tz_share_mid_pq m
            WHERE m.flt > CAST(0.0 AS DOUBLE)
              AND CAST(m.ts AS DATE) = r10.d
              AND (
                SELECT SUM(i.v)
                FROM i1_ny i
                WHERE CAST(i.ts AS DATE) = m.d_key
                GROUP BY i.ts
                HAVING SUM(i.v) > m.min_v
              ) > 50
          ) AS res_r10,
          (
            SELECT SUM(m.val)
            FROM set_tz_share_mid_pq m
            WHERE m.flt > CAST(0.0 AS DOUBLE)
              AND CAST(m.ts AS DATE) = r11.d
              AND (
                SELECT SUM(i.v)
                FROM i1_ny i
                WHERE CAST(i.ts AS DATE) = m.d_key
                GROUP BY i.ts
                HAVING SUM(i.v) > m.min_v
              ) > 50
          ) AS res_r11
        FROM v_r1 r1
        JOIN v_r5 r5 ON r1.id = r5.id
        JOIN v_r10 r10 ON r1.id = r10.id
        JOIN v_r11 r11 ON r1.id = r11.id
        ORDER BY r1.id
        """
      Then query result ordered
        | id | flags_ok | hid_left | hid_inner | ds         | res_r1 | res_r5 | res_r10 | res_r11 |
        | 2  | true     | 2        | 2         | 2024-07-15 | 75     | 75     | 75      | 75      |
        | 3  | true     | 3        | 3         | 2024-07-16 | NULL   | NULL   | NULL    | NULL    |
        | 4  | true     | 4        | 4         | 2024-07-17 | 600    | 600    | 600     | 600     |

    @sail-only
    Scenario: Volatile window limit prunes unmatched multi-row nested subquery groups
      Given config spark.sql.session.timeZone = UTC
      Given config spark.sql.ansi.enabled = true
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE 'America/New_York'
        """
      When query
        """
        WITH i1_ny AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-15 01:00:00Z', 150),
            (TIMESTAMP '2024-07-15 03:00:00Z', 250),
            (TIMESTAMP '2024-07-16 01:00:00Z', 60),
            (TIMESTAMP '2024-07-16 02:30:00Z', 180)
          AS t(ts, v)
        ),
        m_src AS (
          SELECT * FROM VALUES
            (12, CAST(1.0 AS DOUBLE), TIMESTAMP '2024-07-15 02:00:00Z', 99, DATE '2024-07-14', 100),
            (20, CAST(2.0 AS DOUBLE), TIMESTAMP '2024-07-16 02:30:00Z', 75, DATE '2024-07-15', 100)
          AS m(mid_id, flt, ts, val, d_key, min_v)
        ),
        v AS (
          SELECT id, d, SUM(rand()) OVER (ORDER BY id ASC) AS rw
          FROM VALUES
            (99, DATE '2024-07-14'),
            (2, DATE '2024-07-15')
          AS o(id, d)
          LIMIT 1
        )
        SELECT
          v.id,
          v.rw >= CAST(0.0 AS DOUBLE) AS rw_ok,
          CAST(v.d AS STRING) AS ds,
          (
            SELECT SUM(m.val)
            FROM m_src m
            WHERE m.flt > CAST(0.0 AS DOUBLE)
              AND CAST(m.ts AS DATE) = v.d
              AND (
                SELECT SUM(i.v)
                FROM i1_ny i
                WHERE CAST(i.ts AS DATE) = m.d_key
                GROUP BY i.ts
                HAVING SUM(i.v) > m.min_v
              ) > 50
          ) AS res
        FROM v
        """
      Then query result ordered
        | id | rw_ok | ds         | res |
        | 2  | true  | 2024-07-15 | 75  |

    @spark-4
    Scenario: Stacked volatile filters and non-associative aggregates share single-evaluation outer subquery domains
      Given variable mid_loc for temporary directory set_tz_stk_mid_pq
      Given variable avg_loc for temporary directory set_tz_stk_avg_pq
      Given variable sum_loc for temporary directory set_tz_stk_sum_pq
      Given config spark.sql.session.timeZone = UTC
      Given config spark.sql.ansi.enabled = true
      Given final statement
        """
        DROP TABLE IF EXISTS set_tz_stk_mid_pq
        """
      Given final statement
        """
        DROP TABLE IF EXISTS set_tz_stk_avg_pq
        """
      Given final statement
        """
        DROP TABLE IF EXISTS set_tz_stk_sum_pq
        """
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE 'America/New_York'
        """
      Given statement template
        """
        CREATE TABLE set_tz_stk_mid_pq (
          mid_id INT,
          flt DOUBLE,
          ts TIMESTAMP,
          val INT,
          d_key DATE,
          min_v INT
        ) USING parquet LOCATION {{ mid_loc.sql }}
        """
      Given statement
        """
        INSERT INTO set_tz_stk_mid_pq VALUES
          (12, CAST(1.0 AS DOUBLE), TIMESTAMP '2024-07-15 02:00:00Z', 99,  DATE '2024-07-14', 100),
          (20, CAST(2.0 AS DOUBLE), TIMESTAMP '2024-07-16 02:30:00Z', 75,  DATE '2024-07-15', 100),
          (30, CAST(3.0 AS DOUBLE), TIMESTAMP '2024-07-18 02:30:00Z', 600, DATE '2024-07-17', 100)
        """
      Given statement template
        """
        CREATE TABLE set_tz_stk_avg_pq (
          p INT,
          x BIGINT
        ) USING parquet LOCATION {{ avg_loc.sql }}
        """
      Given statement
        """
        INSERT INTO set_tz_stk_avg_pq VALUES (0, CAST(1152921504606846976 AS BIGINT))
        """
      Given statement
        """
        INSERT INTO set_tz_stk_avg_pq VALUES (1, CAST(1 AS BIGINT))
        """
      Given statement
        """
        INSERT INTO set_tz_stk_avg_pq VALUES (2, CAST(1 AS BIGINT))
        """
      Given statement
        """
        INSERT INTO set_tz_stk_avg_pq VALUES (3, CAST(-1152921504606846976 AS BIGINT))
        """
      Given statement template
        """
        CREATE TABLE set_tz_stk_sum_pq (
          p INT,
          x BIGINT
        ) USING parquet LOCATION {{ sum_loc.sql }}
        """
      Given statement
        """
        INSERT INTO set_tz_stk_sum_pq VALUES (0, CAST(9223372036854775807 AS BIGINT))
        """
      Given statement
        """
        INSERT INTO set_tz_stk_sum_pq VALUES (1, CAST(1 AS BIGINT))
        """
      Given statement
        """
        INSERT INTO set_tz_stk_sum_pq VALUES (2, CAST(-1 AS BIGINT))
        """
      When query
        """
        WITH i1_simple AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-16 01:00:00Z', 60),
            (TIMESTAMP '2024-07-16 02:30:00Z', 180),
            (TIMESTAMP '2024-07-18 02:30:00Z', 600)
          AS t(ts, v)
        ),
        h AS (
          SELECT id AS hid FROM range(2000)
        ),
        v AS (
          SELECT id AS rid, DATE '2024-07-15' AS d, rand() AS r
          FROM range(2000)
        ),
        sub AS (
          SELECT
            v.rid,
            v.r,
            (
              SELECT SUM(m.val)
              FROM set_tz_stk_mid_pq m
              WHERE m.flt > CAST(0.0 AS DOUBLE)
                AND CAST(m.ts AS DATE) = v.d
                AND (
                  SELECT SUM(i.v)
                  FROM i1_simple i
                  WHERE CAST(i.ts AS DATE) = m.d_key
                ) > 50
            ) AS res
          FROM v
        )
        SELECT COUNT(*) BETWEEN 750 AND 1250 AS stacked_ok
        FROM h
        LEFT JOIN (
          SELECT * FROM sub
          WHERE res > 10 AND rand() < CAST(0.5 AS DOUBLE)
        ) s ON h.hid = s.rid
        WHERE s.res < 100
        """
      Then query result
        | stacked_ok |
        | true       |
      When query
        """
        WITH i1_simple AS (
          SELECT * FROM VALUES
            (TIMESTAMP '2024-07-16 01:00:00Z', 60),
            (TIMESTAMP '2024-07-16 02:30:00Z', 180),
            (TIMESTAMP '2024-07-18 02:30:00Z', 600)
          AS t(ts, v)
        ),
        v_avg AS (
          SELECT
            CASE WHEN avg_x = CAST(0.0 AS DOUBLE) THEN DATE '2024-07-15' ELSE DATE '2024-07-17' END AS d
          FROM (
            SELECT AVG(x) AS avg_x
            FROM (SELECT /*+ REPARTITION(4, p) */ x FROM set_tz_stk_avg_pq) s
          ) a
        ),
        v_try_avg AS (
          SELECT
            CASE WHEN avg_x = CAST(0.0 AS DOUBLE) THEN DATE '2024-07-15' ELSE DATE '2024-07-17' END AS d
          FROM (
            SELECT try_avg(x) AS avg_x
            FROM (SELECT /*+ REPARTITION(4, p) */ x FROM set_tz_stk_avg_pq) s
          ) a
        ),
        v_try_sum AS (
          SELECT
            CASE WHEN sx < 0 THEN DATE '2024-07-15' ELSE DATE '2024-07-17' END AS d
          FROM (
            SELECT COALESCE(try_sum(x), CAST(-1 AS BIGINT)) AS sx
            FROM (SELECT /*+ REPARTITION(3, p) */ x FROM set_tz_stk_sum_pq) s
          ) a
        ),
        eval_avg AS (
          SELECT
            v_avg.d,
            (
              SELECT SUM(m.val)
              FROM set_tz_stk_mid_pq m
              WHERE m.flt > CAST(0.0 AS DOUBLE)
                AND CAST(m.ts AS DATE) = v_avg.d
                AND (
                  SELECT SUM(i.v)
                  FROM i1_simple i
                  WHERE CAST(i.ts AS DATE) = m.d_key
                ) > 50
            ) AS res
          FROM v_avg
        ),
        eval_try_avg AS (
          SELECT
            v_try_avg.d,
            (
              SELECT SUM(m.val)
              FROM set_tz_stk_mid_pq m
              WHERE m.flt > CAST(0.0 AS DOUBLE)
                AND CAST(m.ts AS DATE) = v_try_avg.d
                AND (
                  SELECT SUM(i.v)
                  FROM i1_simple i
                  WHERE CAST(i.ts AS DATE) = m.d_key
                ) > 50
            ) AS res
          FROM v_try_avg
        ),
        eval_try_sum AS (
          SELECT
            v_try_sum.d,
            (
              SELECT SUM(m.val)
              FROM set_tz_stk_mid_pq m
              WHERE m.flt > CAST(0.0 AS DOUBLE)
                AND CAST(m.ts AS DATE) = v_try_sum.d
                AND (
                  SELECT SUM(i.v)
                  FROM i1_simple i
                  WHERE CAST(i.ts AS DATE) = m.d_key
                ) > 50
            ) AS res
          FROM v_try_sum
        )
        SELECT
          (
            SELECT COUNT(*) = 1 AND MIN(
              (d = DATE '2024-07-15' AND res = 75) OR (d = DATE '2024-07-17' AND res = 600)
            )
            FROM eval_avg
          ) AS avg_ok,
          (
            SELECT COUNT(*) = 1 AND MIN(
              (d = DATE '2024-07-15' AND res = 75) OR (d = DATE '2024-07-17' AND res = 600)
            )
            FROM eval_try_avg
          ) AS try_avg_ok,
          (
            SELECT COUNT(*) = 1 AND MIN(
              (d = DATE '2024-07-15' AND res = 75) OR (d = DATE '2024-07-17' AND res = 600)
            )
            FROM eval_try_sum
          ) AS try_sum_ok
        """
      Then query result
        | avg_ok | try_avg_ok | try_sum_ok |
        | true   | true       | true       |

    @spark-4
    Scenario: Midnight spring-forward DST gaps evaluate CAST(d AS TIMESTAMP) predicates accurately across Parquet tables and post-2099 years
      Given variable loc_hav_d2ts for temporary directory set_tz_havana_date_gap_pq
      Given variable loc_bei_d2ts for temporary directory set_tz_beirut_date_gap_pq
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        DROP TABLE IF EXISTS set_tz_havana_date_gap_pq
        """
      Given final statement
        """
        DROP TABLE IF EXISTS set_tz_beirut_date_gap_pq
        """
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement template
        """
        CREATE TABLE set_tz_havana_date_gap_pq (id INT, d DATE)
        USING parquet LOCATION {{ loc_hav_d2ts.sql }}
        """
      Given statement
        """
        INSERT INTO set_tz_havana_date_gap_pq VALUES
          (1, DATE '2024-03-09'),
          (2, DATE '2024-03-10'),
          (3, DATE '2024-03-11'),
          (4, DATE '2105-03-07'),
          (5, DATE '2105-03-08'),
          (6, DATE '2105-03-09')
        """
      Given statement template
        """
        CREATE TABLE set_tz_beirut_date_gap_pq (id INT, d DATE)
        USING parquet LOCATION {{ loc_bei_d2ts.sql }}
        """
      Given statement
        """
        INSERT INTO set_tz_beirut_date_gap_pq VALUES
          (1, DATE '2024-03-30'),
          (2, DATE '2024-03-31'),
          (3, DATE '2024-04-01')
        """
      Given statement
        """
        SET TIME ZONE 'America/Havana'
        """
      When query
        """
        SELECT
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_havana_date_gap_pq WHERE id <= 3 AND CAST(d AS TIMESTAMP) = TIMESTAMP '2024-03-10 01:00:00' ORDER BY id)) AS eq_2024,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_havana_date_gap_pq WHERE id <= 3 AND CAST(d AS TIMESTAMP) = CAST(DATE '2024-03-10' AS TIMESTAMP) ORDER BY id)) AS eq_self_2024,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_havana_date_gap_pq WHERE id <= 3 AND CAST(d AS TIMESTAMP) <=> TIMESTAMP '2024-03-10 01:00:00' ORDER BY id)) AS nseq_2024,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_havana_date_gap_pq WHERE id <= 3 AND CAST(d AS TIMESTAMP) != TIMESTAMP '2024-03-10 01:00:00' ORDER BY id)) AS ne_2024,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_havana_date_gap_pq WHERE id <= 3 AND CAST(d AS TIMESTAMP) < TIMESTAMP '2024-03-10 01:00:00' ORDER BY id)) AS lt_2024,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_havana_date_gap_pq WHERE id <= 3 AND CAST(d AS TIMESTAMP) >= TIMESTAMP '2024-03-10 01:00:00' ORDER BY id)) AS ge_2024,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_havana_date_gap_pq WHERE id <= 3 AND CAST(d AS TIMESTAMP) IN (TIMESTAMP '2024-03-10 01:00:00') ORDER BY id)) AS in_2024,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_havana_date_gap_pq WHERE id <= 3 AND CAST(d AS TIMESTAMP) BETWEEN TIMESTAMP '2024-03-10 01:00:00' AND TIMESTAMP '2024-03-10 02:00:00' ORDER BY id)) AS btw_2024,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_havana_date_gap_pq WHERE id >= 4 AND CAST(d AS TIMESTAMP) = TIMESTAMP '2105-03-08 01:00:00' ORDER BY id)) AS eq_2105,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_havana_date_gap_pq WHERE id >= 4 AND CAST(d AS TIMESTAMP) = CAST(DATE '2105-03-08' AS TIMESTAMP) ORDER BY id)) AS eq_self_2105,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_havana_date_gap_pq WHERE id >= 4 AND CAST(d AS TIMESTAMP) < CAST(DATE '2105-03-08' AS TIMESTAMP) ORDER BY id)) AS lt_2105
        """
      Then query result
        | eq_2024 | eq_self_2024 | nseq_2024 | ne_2024 | lt_2024 | ge_2024 | in_2024 | btw_2024 | eq_2105 | eq_self_2105 | lt_2105 |
        | [2]     | [2]          | [2]       | [1, 3]  | [1]     | [2, 3]  | [2]     | [2]      | [5]     | [5]          | [4]     |
      When query
        """
        SELECT id
        FROM set_tz_havana_date_gap_pq
        WHERE CAST(d AS TIMESTAMP) BETWEEN TIMESTAMP '2024-03-10 01:00:00' AND TIMESTAMP '2024-03-10 02:00:00'
        ORDER BY id
        """
      Then query result ordered
        | id |
        | 2  |
      When query
        """
        SELECT
          (
            SELECT collect_list(id) FROM (
              SELECT id
              FROM (
                SELECT id, CAST(d AS TIMESTAMP) AS ts FROM set_tz_havana_date_gap_pq WHERE id <= 3
                UNION ALL
                SELECT 99 AS id, TIMESTAMP '2024-03-10 01:00:00' AS ts
              ) u
              WHERE ts = TIMESTAMP '2024-03-10 01:00:00'
              ORDER BY id
            )
          ) AS union_eq,
          (
            SELECT collect_list(id) FROM (
              SELECT id
              FROM set_tz_havana_date_gap_pq
              WHERE id <= 3 AND to_timestamp(d) = TIMESTAMP '2024-03-10 01:00:00'
              ORDER BY id
            )
          ) AS to_ts_eq,
          (
            SELECT collect_list(id) FROM (
              SELECT id
              FROM set_tz_havana_date_gap_pq
              WHERE id <= 3
                AND date_trunc('day', CAST(d AS TIMESTAMP) + INTERVAL '11' HOURS) = TIMESTAMP '2024-03-10 01:00:00'
              ORDER BY id
            )
          ) AS trunc_eq
        """
      Then query result
        | union_eq | to_ts_eq | trunc_eq |
        | [2, 99]  | [2]      | [2]      |
      Given statement
        """
        SET TIME ZONE 'Asia/Beirut'
        """
      When query
        """
        SELECT
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_beirut_date_gap_pq WHERE CAST(d AS TIMESTAMP) = TIMESTAMP '2024-03-31 01:00:00' ORDER BY id)) AS eq_bei,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_beirut_date_gap_pq WHERE CAST(d AS TIMESTAMP) < CAST(DATE '2024-03-31' AS TIMESTAMP) ORDER BY id)) AS lt_bei,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_beirut_date_gap_pq WHERE CAST(d AS TIMESTAMP) >= CAST(DATE '2024-03-31' AS TIMESTAMP) ORDER BY id)) AS ge_bei
        """
      Then query result
        | eq_bei | lt_bei | ge_bei |
        | [2]    | [1]    | [2, 3] |

    @spark-4
    Scenario: Correlated scalar subqueries with ROLLUP, CUBE, GROUPING SETS, and LEFT JOIN preserve synthesized NULL groups above nested subqueries
      Given variable loc_gs_t1 for temporary directory set_tz_gs_dom_t1_pq
      Given variable loc_gs_t2 for temporary directory set_tz_gs_dom_t2_pq
      Given variable loc_gs_t3 for temporary directory set_tz_gs_dom_t3_pq
      Given variable loc_gs_r for temporary directory set_tz_gs_dom_r_pq
      Given final statement
        """
        DROP TABLE IF EXISTS set_tz_gs_dom_t1_pq
        """
      Given final statement
        """
        DROP TABLE IF EXISTS set_tz_gs_dom_t2_pq
        """
      Given final statement
        """
        DROP TABLE IF EXISTS set_tz_gs_dom_t3_pq
        """
      Given final statement
        """
        DROP TABLE IF EXISTS set_tz_gs_dom_r_pq
        """
      Given statement template
        """
        CREATE TABLE set_tz_gs_dom_t1_pq (k INT)
        USING parquet LOCATION {{ loc_gs_t1.sql }}
        """
      Given statement template
        """
        CREATE TABLE set_tz_gs_dom_t2_pq (k INT, v INT)
        USING parquet LOCATION {{ loc_gs_t2.sql }}
        """
      Given statement template
        """
        CREATE TABLE set_tz_gs_dom_t3_pq (k INT, v INT)
        USING parquet LOCATION {{ loc_gs_t3.sql }}
        """
      Given statement template
        """
        CREATE TABLE set_tz_gs_dom_r_pq (k INT, rk INT)
        USING parquet LOCATION {{ loc_gs_r.sql }}
        """
      Given statement
        """
        INSERT INTO set_tz_gs_dom_t1_pq VALUES (99), (NULL)
        """
      Given statement
        """
        INSERT INTO set_tz_gs_dom_t2_pq VALUES (1, 10), (2, 20)
        """
      Given statement
        """
        INSERT INTO set_tz_gs_dom_t3_pq VALUES (1, 100), (2, 200)
        """
      Given statement
        """
        INSERT INTO set_tz_gs_dom_r_pq VALUES (1, 1)
        """
      When query
        """
        SELECT
          t1.k,
          (
            SELECT SUM(t2.v)
            FROM set_tz_gs_dom_t2_pq t2
            WHERE (SELECT MAX(t3.v) FROM set_tz_gs_dom_t3_pq t3 WHERE t3.k = t2.k) > 0
            GROUP BY ROLLUP(t2.k)
            HAVING COALESCE(t2.k, 99) = t1.k
          ) AS rollup_coalesce,
          (
            SELECT SUM(t2.v)
            FROM set_tz_gs_dom_t2_pq t2
            WHERE (SELECT MAX(t3.v) FROM set_tz_gs_dom_t3_pq t3 WHERE t3.k = t2.k) > 0
            GROUP BY CUBE(t2.k)
            HAVING t2.k <=> t1.k
          ) AS cube_null_safe,
          (
            SELECT SUM(t2.v)
            FROM set_tz_gs_dom_t2_pq t2
            WHERE (SELECT MAX(t3.v) FROM set_tz_gs_dom_t3_pq t3 WHERE t3.k = t2.k) > 0
            GROUP BY GROUPING SETS ((t2.k), ())
            HAVING t2.k <=> t1.k
          ) AS gsets_null_safe,
          (
            SELECT SUM(t2.v)
            FROM set_tz_gs_dom_t2_pq t2
            LEFT JOIN (
              SELECT r.k, r.rk
              FROM set_tz_gs_dom_r_pq r
              WHERE (SELECT MAX(t3.v) FROM set_tz_gs_dom_t3_pq t3 WHERE t3.k = r.k) > 0
            ) r_sub ON t2.k = r_sub.k
            WHERE COALESCE(r_sub.rk, 99) = t1.k
          ) AS left_join_nullable_rhs
        FROM set_tz_gs_dom_t1_pq t1
        ORDER BY t1.k NULLS FIRST
        """
      Then query result ordered
        | k    | rollup_coalesce | cube_null_safe | gsets_null_safe | left_join_nullable_rhs |
        | NULL | NULL            | 30             | 30              | NULL                   |
        | 99   | 30              | NULL           | NULL            | 20                     |

    @spark-4
    Scenario: Uncast DATE and TIMESTAMP coercion across UNION, UNION ALL, conditionals, and GREATEST/LEAST preserves session midnight and midnight DST gaps
      Given variable loc_ny_du for temporary directory set_tz_ny_date_union_pq
      Given variable loc_hav_du for temporary directory set_tz_havana_date_union_pq
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        DROP TABLE IF EXISTS set_tz_ny_date_union_pq
        """
      Given final statement
        """
        DROP TABLE IF EXISTS set_tz_havana_date_union_pq
        """
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement template
        """
        CREATE TABLE set_tz_ny_date_union_pq (id INT, d DATE)
        USING parquet LOCATION {{ loc_ny_du.sql }}
        """
      Given statement
        """
        INSERT INTO set_tz_ny_date_union_pq VALUES
          (1, DATE '2024-07-15'),
          (2, DATE '2024-07-16')
        """
      Given statement template
        """
        CREATE TABLE set_tz_havana_date_union_pq (id INT, d DATE)
        USING parquet LOCATION {{ loc_hav_du.sql }}
        """
      Given statement
        """
        INSERT INTO set_tz_havana_date_union_pq VALUES
          (1, DATE '2024-03-09'),
          (2, DATE '2024-03-10'),
          (3, DATE '2024-03-11'),
          (4, DATE '2105-03-07'),
          (5, DATE '2105-03-08'),
          (6, DATE '2105-03-09')
        """
      Given statement
        """
        SET TIME ZONE 'America/New_York'
        """
      When query
        """
        SELECT
          (
            SELECT collect_list(concat(CAST(id AS STRING), ':', typeof(u_ts), ':', CAST(u_ts AS STRING)))
            FROM (
              SELECT id, u_ts
              FROM (
                SELECT id, d AS u_ts FROM set_tz_ny_date_union_pq WHERE id = 1
                UNION ALL
                SELECT 10 AS id, TIMESTAMP '2024-07-15 12:00:00' AS u_ts
                UNION ALL
                SELECT id, d AS u_ts FROM set_tz_ny_date_union_pq WHERE id = 2
              ) u
              ORDER BY id
            )
          ) AS ny_union_all,
          (
            SELECT collect_list(id)
            FROM (
              SELECT id
              FROM (
                SELECT id, d AS u_ts FROM set_tz_ny_date_union_pq
                UNION ALL
                SELECT 10 AS id, TIMESTAMP '2024-07-15 12:00:00' AS u_ts
              ) u
              WHERE u_ts = TIMESTAMP '2024-07-15 12:00:00'
              ORDER BY id
            )
          ) AS ny_union_filtered,
          (
            SELECT collect_list(CAST(u_ts AS STRING))
            FROM (
              SELECT u_ts
              FROM (
                SELECT d AS u_ts FROM set_tz_ny_date_union_pq WHERE id = 1
                UNION
                SELECT TIMESTAMP '2024-07-15 00:00:00' AS u_ts
              ) u
              ORDER BY u_ts
            )
          ) AS ny_union_distinct,
          (
            SELECT collect_list(concat(typeof(s), ':', CAST(s.x AS STRING)))
            FROM (
              SELECT id, s
              FROM (
                SELECT id, named_struct('x', d) AS s FROM set_tz_ny_date_union_pq WHERE id = 1
                UNION ALL
                SELECT 10 AS id, named_struct('x', TIMESTAMP '2024-07-15 12:00:00') AS s
              ) u
              ORDER BY id
            )
          ) AS ny_union_struct,
          (
            SELECT collect_list(concat(typeof(a), ':', CAST(a[0] AS STRING)))
            FROM (
              SELECT id, a
              FROM (
                SELECT id, array(d) AS a FROM set_tz_ny_date_union_pq WHERE id = 1
                UNION ALL
                SELECT 10 AS id, array(TIMESTAMP '2024-07-15 12:00:00') AS a
              ) u
              ORDER BY id
            )
          ) AS ny_union_array,
          (
            SELECT collect_list(concat(typeof(m), ':', CAST(m[TIMESTAMP '2024-07-15 00:00:00'] AS STRING)))
            FROM (
              SELECT id, m
              FROM (
                SELECT id, map(d, d) AS m FROM set_tz_ny_date_union_pq WHERE id = 1
                UNION ALL
                SELECT 10 AS id, map(TIMESTAMP '2024-07-15 00:00:00', TIMESTAMP '2024-07-15 12:00:00') AS m
              ) u
              ORDER BY id
            )
          ) AS ny_union_map,
          concat(
            typeof(GREATEST(DATE '2024-07-15', TIMESTAMP '2024-07-14 21:00:00')),
            ':',
            CAST(GREATEST(DATE '2024-07-15', TIMESTAMP '2024-07-14 21:00:00') AS STRING),
            ':',
            CAST(LEAST(DATE '2024-07-15', TIMESTAMP '2024-07-14 21:00:00') AS STRING)
          ) AS ny_greatest_least
        """
      Then query result
        | ny_union_all                                                                                             | ny_union_filtered | ny_union_distinct     | ny_union_struct                                                                | ny_union_array                                                               | ny_union_map                                                                               | ny_greatest_least                                  |
        | [1:timestamp:2024-07-15 00:00:00, 2:timestamp:2024-07-16 00:00:00, 10:timestamp:2024-07-15 12:00:00]     | [10]              | [2024-07-15 00:00:00] | [struct<x:timestamp>:2024-07-15 00:00:00, struct<x:timestamp>:2024-07-15 12:00:00] | [array<timestamp>:2024-07-15 00:00:00, array<timestamp>:2024-07-15 12:00:00] | [map<timestamp,timestamp>:2024-07-15 00:00:00, map<timestamp,timestamp>:2024-07-15 12:00:00] | timestamp:2024-07-15 00:00:00:2024-07-14 21:00:00 |
      Given statement
        """
        SET TIME ZONE 'America/Havana'
        """
      When query
        """
        SELECT
          (
            SELECT collect_list(id) FROM (
              SELECT id FROM (
                SELECT id, d AS u_ts FROM set_tz_havana_date_union_pq WHERE id <= 2
                UNION ALL
                SELECT id, d AS u_ts FROM set_tz_havana_date_union_pq WHERE id = 3
                UNION ALL
                SELECT 99 AS id, TIMESTAMP '2024-03-10 01:00:00' AS u_ts
              ) u
              WHERE u_ts = TIMESTAMP '2024-03-10 01:00:00'
              ORDER BY id
            )
          ) AS union_all_2024,
          (
            SELECT collect_list(CAST(u_ts AS STRING)) FROM (
              SELECT u_ts FROM (
                SELECT d AS u_ts FROM set_tz_havana_date_union_pq WHERE id = 2
                UNION
                SELECT TIMESTAMP '2024-03-10 01:00:00' AS u_ts
              ) u
              ORDER BY u_ts
            )
          ) AS union_distinct_2024,
          (
            SELECT collect_list(id) FROM (
              SELECT id FROM (
                SELECT id, d AS u_ts FROM set_tz_havana_date_union_pq WHERE id >= 4
                UNION ALL
                SELECT 199 AS id, CAST(DATE '2105-03-08' AS TIMESTAMP) AS u_ts
              ) u
              WHERE u_ts = CAST(DATE '2105-03-08' AS TIMESTAMP)
              ORDER BY id
            )
          ) AS union_all_2105,
          (
            SELECT collect_list(CAST(u_ts AS STRING)) FROM (
              SELECT u_ts FROM (
                SELECT d AS u_ts FROM set_tz_havana_date_union_pq WHERE id = 5
                UNION
                SELECT CAST(DATE '2105-03-08' AS TIMESTAMP) AS u_ts
              ) u
              ORDER BY u_ts
            )
          ) AS union_distinct_2105
        """
      Then query result
        | union_all_2024 | union_distinct_2024   | union_all_2105 | union_distinct_2105   |
        | [2, 99]        | [2024-03-10 01:00:00] | [5, 199]       | [2105-03-08 01:00:00] |
      When query
        """
        SELECT
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_havana_date_union_pq WHERE id <= 3 AND NULLIF(d, CAST(DATE '2024-03-10' AS TIMESTAMP)) IS NULL ORDER BY id)) AS nullif_2024,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_havana_date_union_pq WHERE id <= 3 AND IF(true, d, TIMESTAMP '2000-01-01 00:00:00') = CAST(DATE '2024-03-10' AS TIMESTAMP) ORDER BY id)) AS if_const_2024,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_havana_date_union_pq WHERE id <= 3 AND IF(id > 0, d, TIMESTAMP '2000-01-01 00:00:00') = CAST(DATE '2024-03-10' AS TIMESTAMP) ORDER BY id)) AS if_col_2024,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_havana_date_union_pq WHERE id <= 3 AND CASE WHEN true THEN d ELSE TIMESTAMP '2000-01-01 00:00:00' END = CAST(DATE '2024-03-10' AS TIMESTAMP) ORDER BY id)) AS case_const_2024,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_havana_date_union_pq WHERE id <= 3 AND CASE WHEN id > 0 THEN d ELSE TIMESTAMP '2000-01-01 00:00:00' END = CAST(DATE '2024-03-10' AS TIMESTAMP) ORDER BY id)) AS case_col_2024,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_havana_date_union_pq WHERE id <= 3 AND COALESCE(d, TIMESTAMP '2000-01-01 00:00:00') = CAST(DATE '2024-03-10' AS TIMESTAMP) ORDER BY id)) AS coalesce_2024,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_havana_date_union_pq WHERE id <= 3 AND GREATEST(d, TIMESTAMP '2000-01-01 00:00:00') = CAST(DATE '2024-03-10' AS TIMESTAMP) ORDER BY id)) AS greatest_2024,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_havana_date_union_pq WHERE id <= 3 AND LEAST(d, TIMESTAMP '2200-01-01 00:00:00') = CAST(DATE '2024-03-10' AS TIMESTAMP) ORDER BY id)) AS least_2024,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_havana_date_union_pq WHERE id >= 4 AND NULLIF(d, CAST(DATE '2105-03-08' AS TIMESTAMP)) IS NULL ORDER BY id)) AS nullif_2105,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_havana_date_union_pq WHERE id >= 4 AND IF(true, d, TIMESTAMP '2000-01-01 00:00:00') = CAST(DATE '2105-03-08' AS TIMESTAMP) ORDER BY id)) AS if_const_2105,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_havana_date_union_pq WHERE id >= 4 AND IF(id > 0, d, TIMESTAMP '2000-01-01 00:00:00') = CAST(DATE '2105-03-08' AS TIMESTAMP) ORDER BY id)) AS if_col_2105,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_havana_date_union_pq WHERE id >= 4 AND CASE WHEN true THEN d ELSE TIMESTAMP '2000-01-01 00:00:00' END = CAST(DATE '2105-03-08' AS TIMESTAMP) ORDER BY id)) AS case_const_2105,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_havana_date_union_pq WHERE id >= 4 AND CASE WHEN id > 0 THEN d ELSE TIMESTAMP '2000-01-01 00:00:00' END = CAST(DATE '2105-03-08' AS TIMESTAMP) ORDER BY id)) AS case_col_2105,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_havana_date_union_pq WHERE id >= 4 AND COALESCE(d, TIMESTAMP '2000-01-01 00:00:00') = CAST(DATE '2105-03-08' AS TIMESTAMP) ORDER BY id)) AS coalesce_2105,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_havana_date_union_pq WHERE id >= 4 AND GREATEST(d, TIMESTAMP '2000-01-01 00:00:00') = CAST(DATE '2105-03-08' AS TIMESTAMP) ORDER BY id)) AS greatest_2105,
          (SELECT collect_list(id) FROM (SELECT id FROM set_tz_havana_date_union_pq WHERE id >= 4 AND LEAST(d, TIMESTAMP '2200-01-01 00:00:00') = CAST(DATE '2105-03-08' AS TIMESTAMP) ORDER BY id)) AS least_2105
        """
      Then query result
        | nullif_2024 | if_const_2024 | if_col_2024 | case_const_2024 | case_col_2024 | coalesce_2024 | greatest_2024 | least_2024 | nullif_2105 | if_const_2105 | if_col_2105 | case_const_2105 | case_col_2105 | coalesce_2105 | greatest_2105 | least_2105 |
        | [2]         | [2]           | [2]         | [2]             | [2]           | [2]           | [2]           | [2]        | [5]         | [5]           | [5]         | [5]             | [5]           | [5]           | [5]           | [5]        |

    @sail-only
    Scenario: SQL UNION BY NAME coerces uncast DATE and TIMESTAMP in the session time zone across midnight DST gaps
      Given config spark.sql.session.timeZone = UTC
      Given final statement
        """
        SET TIME ZONE 'UTC'
        """
      Given statement
        """
        SET TIME ZONE 'America/New_York'
        """
      When query
        """
        SELECT id, typeof(u_ts) AS ty, CAST(u_ts AS STRING) AS s
        FROM (
          SELECT 1 AS id, DATE '2024-07-15' AS u_ts
          UNION BY NAME
          SELECT TIMESTAMP '2024-07-15 12:00:00' AS u_ts, 2 AS id
        ) u
        ORDER BY id
        """
      Then query result ordered
        | id | ty        | s                   |
        | 1  | timestamp | 2024-07-15 00:00:00 |
        | 2  | timestamp | 2024-07-15 12:00:00 |
      Given statement
        """
        SET TIME ZONE 'America/Havana'
        """
      When query
        """
        SELECT
          (
            SELECT collect_list(id) FROM (
              SELECT id FROM (
                SELECT 1 AS id, DATE '2024-03-09' AS u_ts
                UNION BY NAME
                SELECT DATE '2024-03-10' AS u_ts, 2 AS id
                UNION BY NAME
                SELECT TIMESTAMP '2024-03-10 01:00:00' AS u_ts, 99 AS id
              ) u
              WHERE u_ts = TIMESTAMP '2024-03-10 01:00:00'
              ORDER BY id
            )
          ) AS hav_2024,
          (
            SELECT collect_list(id) FROM (
              SELECT id FROM (
                SELECT 4 AS id, DATE '2105-03-07' AS u_ts
                UNION BY NAME
                SELECT DATE '2105-03-08' AS u_ts, 5 AS id
                UNION BY NAME
                SELECT CAST(DATE '2105-03-08' AS TIMESTAMP) AS u_ts, 199 AS id
              ) u
              WHERE u_ts = CAST(DATE '2105-03-08' AS TIMESTAMP)
              ORDER BY id
            )
          ) AS hav_2105
        """
      Then query result
        | hav_2024 | hav_2105 |
        | [2, 99]  | [5, 199] |
