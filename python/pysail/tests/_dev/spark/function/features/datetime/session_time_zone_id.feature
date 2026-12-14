# SPDX-License-Identifier: Apache-2.0

Feature: Timestamp functions use the zone that the session time zone id resolves to

  # Spark resolves the session time zone with `ZoneId.of(id, ZoneId.SHORT_IDS)`, so a short id
  # such as `IST` is `Asia/Kolkata` and `GMT+8` is `+08:00`, while `current_timezone()` returns
  # the id as it was set.

  Rule: A short id or a non-canonical offset works like the zone it resolves to

    Scenario Outline: Timestamp literals and functions in the session time zone <zone>
      Given config spark.sql.session.timeZone = <zone>
      When query
        """
        SELECT
          current_timezone() AS zone,
          unix_seconds(TIMESTAMP '2024-03-10 22:45:30') AS literal,
          hour(TIMESTAMP '2024-03-10 22:45:30') AS hour,
          to_date(TIMESTAMP '2024-03-10 22:45:30') AS date,
          CAST(date_trunc('DAY', TIMESTAMP '2024-03-10 22:45:30') AS STRING) AS day,
          unix_timestamp('2024-03-10 22:45:30') AS parsed,
          unix_seconds(make_timestamp(2024, 3, 10, 22, 45, 30)) AS made,
          CAST(from_utc_timestamp(TIMESTAMP '2024-03-10 22:45:30', 'UTC') AS STRING) AS from_utc,
          CAST(TIMESTAMP '2024-03-10 22:45:30' + INTERVAL 3 HOURS AS STRING) AS later
        """
      Then query result
        | zone   | literal   | hour | date       | day                 | parsed    | made      | from_utc            | later               |
        | <zone> | <seconds> | 22   | 2024-03-10 | 2024-03-10 00:00:00 | <seconds> | <seconds> | 2024-03-10 22:45:30 | 2024-03-11 01:45:30 |

      Examples:
        | zone  | seconds    |
        | IST   | 1710090930 |
        | PST   | 1710135930 |
        | GMT+8 | 1710081930 |
        | +5:30 | 1710090930 |

    Scenario Outline: A zone written in a timestamp literal resolves as the session zone does
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT unix_seconds(TIMESTAMP '2024-03-10 22:45:30 <zone>') AS literal
        """
      Then query result
        | literal   |
        | <seconds> |

      Examples:
        | zone          | seconds    |
        | Asia/Kolkata  | 1710090930 |
        | GMT+8         | 1710081930 |
        | +5:30         | 1710090930 |

    Scenario Outline: Date sequences in the session time zone <zone>
      Given config spark.sql.session.timeZone = <zone>
      When query
        """
        SELECT CAST(sequence(DATE '2024-01-30', DATE '2024-03-01', INTERVAL 1 MONTH) AS STRING) AS months
        """
      Then query result
        | months                   |
        | [2024-01-30, 2024-02-29] |

      Examples:
        | zone  |
        | IST   |
        | GMT+8 |

    Scenario Outline: A zone in a TIMESTAMP_NTZ literal is ignored when Spark accepts it
      When query
        """
        SELECT CAST(TIMESTAMP_NTZ '2024-03-10 22:45:30 <zone>' AS STRING) AS ntz
        """
      Then query result
        | ntz                 |
        | 2024-03-10 22:45:30 |

      Examples:
        | zone  |
        | IST   |
        | GMT+8 |

    Scenario: A TIMESTAMP_NTZ literal with an invalid zone fails
      When query
        """
        SELECT TIMESTAMP_NTZ '2024-03-10 22:45:30 Mars/Olympus' AS ntz
        """
      Then query error .*
