# SPDX-License-Identifier: Apache-2.0

Feature: INTERVAL DAY TO SECOND literal parsing and operations

  Rule: Basic literals

    Scenario Outline: Literal: <case>
      When query
        """
        SELECT INTERVAL <lit> DAY TO SECOND AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                   | lit           | result                               |
        | negative interval      | '-3 04:05:06' | INTERVAL '-3 04:05:06' DAY TO SECOND |
        | negative zero interval | '-0 00:00:00' | INTERVAL '0 00:00:00' DAY TO SECOND  |

    Scenario: negative hours in interval is invalid
      When query
        """
        SELECT INTERVAL '3 -04:00:00' DAY TO SECOND AS result
        """
      Then query error (?i)invalid.*interval

    Scenario: Zero multi-unit intervals preserve their syntactic family
      When query
        """
        SELECT
          typeof(INTERVAL 0 YEAR 0 MONTH) AS year_month_type,
          typeof(INTERVAL 0 DAY 0 SECOND) AS day_time_type
        """
      Then query result
        | year_month_type        | day_time_type          |
        | interval year to month | interval day to second |

  Rule: Overflow and large values

    # Spark validates each field of a DAY TO SECOND literal and rejects an out-of-range hour
    # instead of carrying it into days: "requirement failed: hour 25 outside range [0, 23]".
    Scenario: overflow hours into days
      When query
        """
        SELECT INTERVAL '0 25:00:00' DAY TO SECOND AS result
        """
      Then query error hour 25 outside range \[0, 23\]

    Scenario: nine-digit and point-prefixed fractional second literals
      When query
        """
        SELECT
          CAST(INTERVAL '1.123456789' SECOND AS INTERVAL DAY TO SECOND) AS s_quoted,
          CAST(INTERVAL 1.123456789 SECOND AS INTERVAL DAY TO SECOND) AS s_unquoted,
          CAST(INTERVAL '.5' SECOND AS INTERVAL DAY TO SECOND) AS point_quoted,
          CAST(INTERVAL '-.5' SECOND AS INTERVAL DAY TO SECOND) AS neg_point_quoted,
          CAST(INTERVAL .5 SECOND AS INTERVAL DAY TO SECOND) AS point_unquoted,
          CAST(INTERVAL -.5 SECOND AS INTERVAL DAY TO SECOND) AS neg_point_unquoted
        """
      Then query result
        | s_quoted                                    | s_unquoted                                  | point_quoted                           | neg_point_quoted                        | point_unquoted                         | neg_point_unquoted                      |
        | INTERVAL '0 00:00:01.123456' DAY TO SECOND  | INTERVAL '0 00:00:01.123456' DAY TO SECOND  | INTERVAL '0 00:00:00.5' DAY TO SECOND  | INTERVAL '-0 00:00:00.5' DAY TO SECOND  | INTERVAL '0 00:00:00.5' DAY TO SECOND  | INTERVAL '-0 00:00:00.5' DAY TO SECOND  |

    @spark-4
    Scenario Outline: Sub-nanosecond fractional second precision is rejected for <expr>
      When query
        """
        SELECT <expr> AS result
        """
      Then query error INVALID_INTERVAL_FORMAT\.INVALID_PRECISION

      Examples:
        | expr                                         |
        | INTERVAL '1.1234567891' SECOND               |
        | INTERVAL 1.1234567891 SECOND                 |
        | INTERVAL '-1.1234567891' SECOND              |
        | INTERVAL -1.1234567891 SECOND                |
        | INTERVAL '.1234567891' SECOND                |
        | INTERVAL .1234567891 SECOND                  |
        | INTERVAL 1 HOUR 2.1234567891 SECONDS         |
        | INTERVAL 1 DAY '2.1234567891' SECOND         |

  Rule: Cast operations

    Scenario Outline: Cast: <case>
      When query
        """
        SELECT CAST(<expr> AS INTERVAL DAY TO SECOND) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                                 | expr                                                | result                              |
        | roundtrip cast to string and back    | CAST(INTERVAL '2 10:20:30' DAY TO SECOND AS STRING) | INTERVAL '2 10:20:30' DAY TO SECOND |
        | cast HOUR TO SECOND to DAY TO SECOND | INTERVAL '12:30:45' HOUR TO SECOND                  | INTERVAL '0 12:30:45' DAY TO SECOND |

    Scenario: Qualified interval TRY_CAST rejects point-prefixed, trailing-dot, and over-precision strings
      When query
        """
        SELECT
          CAST(TRY_CAST('0.5' AS INTERVAL SECOND) AS STRING) AS valid_bare,
          CAST(TRY_CAST("INTERVAL '0.5' SECOND" AS INTERVAL SECOND) AS STRING) AS valid_lit,
          TRY_CAST('.5' AS INTERVAL SECOND) AS point_bare,
          TRY_CAST("INTERVAL '.5' SECOND" AS INTERVAL SECOND) AS point_lit,
          TRY_CAST("INTERVAL '-.5' SECOND" AS INTERVAL SECOND) AS neg_point_lit,
          TRY_CAST("INTERVAL -'.5' SECOND" AS INTERVAL SECOND) AS outer_neg_point_lit,
          TRY_CAST('1.' AS INTERVAL SECOND) AS trailing_dot_bare,
          TRY_CAST("INTERVAL '1.' SECOND" AS INTERVAL SECOND) AS trailing_dot_lit,
          TRY_CAST('1.1234567891' AS INTERVAL SECOND) AS over_prec_bare,
          TRY_CAST("INTERVAL '1.1234567891' SECOND" AS INTERVAL SECOND) AS over_prec_lit
        """
      Then query result
        | valid_bare             | valid_lit              | point_bare | point_lit | neg_point_lit | outer_neg_point_lit | trailing_dot_bare | trailing_dot_lit | over_prec_bare | over_prec_lit |
        | INTERVAL '00.5' SECOND | INTERVAL '00.5' SECOND | NULL       | NULL      | NULL          | NULL                | NULL              | NULL             | NULL           | NULL          |

    Scenario Outline: Qualified interval CAST rejects malformed fractional second string <input>
      When query
        """
        SELECT CAST(<input> AS INTERVAL SECOND) AS result
        """
      Then query error (?i)(interval|INVALID_INTERVAL_FORMAT|SQL parser)

      Examples:
        | input                            |
        | '.5'                             |
        | "INTERVAL '.5' SECOND"           |
        | "INTERVAL '-.5' SECOND"          |
        | "INTERVAL -'.5' SECOND"          |
        | '1.'                             |
        | "INTERVAL '1.' SECOND"           |
        | '1.1234567891'                   |
        | "INTERVAL '1.1234567891' SECOND" |

  Rule: Arithmetic and comparison

    Scenario Outline: Arithmetic: <case>
      When query
        """
        SELECT <expr> AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                  | expr                                                                      | result                              |
        | addition of intervals | INTERVAL '0 23:00:00' DAY TO SECOND + INTERVAL '0 02:00:00' DAY TO SECOND | INTERVAL '1 01:00:00' DAY TO SECOND |

    Scenario Outline: string and day-time interval addition with <operand order>
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT <expr> AS result
        FROM VALUES
          ('2026-01-01 00:00:00'),
          ('2026-03-15 12:30:00'),
          ('not-a-timestamp'),
          (CAST(NULL AS STRING))
        AS t(ts_str)
        """
      Then query result
        | result              |
        | 2026-01-01 00:00:05 |
        | 2026-03-15 12:30:05 |
        | NULL                |
        | NULL                |
      Then query schema
        """
        root
         |-- result: string (nullable = true)
        """

      Examples:
        | operand order  | expr                                  |
        | string first   | ts_str + INTERVAL 1 SECOND * 5         |
        | interval first | INTERVAL 1 SECOND * 5 + ts_str         |

    Scenario: string and day-time interval addition under ANSI mode
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT ts_str + INTERVAL 1 SECOND * 5 AS result
        FROM VALUES
          ('2026-01-01 00:00:00'),
          (CAST(NULL AS STRING))
        AS t(ts_str)
        """
      Then query result
        | result              |
        | 2026-01-01 00:00:05 |
        | NULL                |
      Then query schema
        """
        root
         |-- result: string (nullable = true)
        """

    Scenario: invalid string and day-time interval addition errors under ANSI mode
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT ts_str + INTERVAL 1 SECOND * 5 AS result
        FROM VALUES ('not-a-timestamp') AS t(ts_str)
        """
      Then query error (?i)(timestamp|CAST_INVALID_INPUT|found n at 0:1)

    Scenario Outline: string and whole-day interval addition keeps local time across DST with <operand order>
      Given config spark.sql.session.timeZone = America/Los_Angeles
      When query
        """
        SELECT <expr> AS result
        FROM VALUES
          ('2019-03-09 12:00:00'),
          ('2019-11-02 12:00:00')
        AS t(ts_str)
        """
      Then query result
        | result              |
        | 2019-03-10 12:00:00 |
        | 2019-11-03 12:00:00 |

      Examples:
        | operand order  | expr                     |
        | string first   | ts_str + INTERVAL 1 DAY  |
        | interval first | INTERVAL 1 DAY + ts_str  |

    Scenario Outline: leap-second string and interval addition returns NULL in legacy mode with <operand order>
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT <expr> AS result
        """
      Then query result
        | result |
        | NULL   |

      Examples:
        | operand order  | expr                                                |
        | string first   | '2026-06-15 23:59:60' + INTERVAL 1 SECOND           |
        | interval first | INTERVAL 1 SECOND + '2026-06-15 23:59:60'           |

    Scenario Outline: leap-second string and interval addition errors in ANSI mode with <operand order>
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT <expr> AS result
        """
      Then query error (?i)(timestamp|CAST_INVALID_INPUT|leap seconds)

      Examples:
        | operand order  | expr                                                |
        | string first   | '2026-06-15 23:59:60' + INTERVAL 1 SECOND           |
        | interval first | INTERVAL 1 SECOND + '2026-06-15 23:59:60'           |

    # Same field validation as above: Spark will not even parse `INTERVAL '1 24:00:00'`, so the
    # normalized-equality comparison never runs.
    Scenario: equality with normalized form
      When query
        """
        SELECT INTERVAL '1 24:00:00' DAY TO SECOND = INTERVAL '2 00:00:00' DAY TO SECOND AS result
        """
      Then query error hour 24 outside range \[0, 23\]

    Scenario: comparison in WHERE clause
      When query
        """
        SELECT * FROM (VALUES (1)) t(a)
        WHERE INTERVAL '2 03:04:05' DAY TO SECOND > INTERVAL '1 23:59:59' DAY TO SECOND
        """
      Then query result
        | a |
        | 1 |

  Rule: Subquery and projection

    Scenario: VALUES widens interval qualifiers across rows
      When query
        """
        SELECT day_time, year_month
        FROM VALUES
          (INTERVAL 1 DAY, INTERVAL 1 YEAR),
          (INTERVAL 1 HOUR, INTERVAL 1 MONTH),
          (NULL, NULL)
        AS t(day_time, year_month)
        """
      Then query schema
        """
        root
         |-- day_time: interval day to hour (nullable = true)
         |-- year_month: interval year to month (nullable = true)
        """

    Scenario: interval in subquery
      When query
        """
        SELECT x FROM (SELECT INTERVAL '3 10:00:00' DAY TO SECOND AS x) t
        """
      Then query result
        | x                                   |
        | INTERVAL '3 10:00:00' DAY TO SECOND |

    Scenario Outline: rejects non-ASCII Unicode digits in <label>
      When query
        """
        SELECT <expr> AS result
        """
      Then query error (?i)(interval|second|literal|SQL parser|INVALID_INTERVAL_FORMAT)

      Examples:
        | label                           | expr                                       |
        | point-prefixed Arabic-Indic     | INTERVAL '.123456٧' SECOND                 |
        | signed plus Arabic-Indic        | INTERVAL '+.123456٧' SECOND                |
        | signed minus Arabic-Indic       | INTERVAL '-.123456٧' SECOND                |
        | point-prefixed fullwidth digit  | INTERVAL '.123456７' SECOND                |
        | integer-prefixed Arabic-Indic   | INTERVAL '1.123456٧' SECOND                |
        | multi-unit point-prefixed digit | INTERVAL 1 HOUR '.123456٧' SECOND          |
        | day-to-second Unicode digit     | INTERVAL '0 01:02:03.123456٧' DAY TO SECOND |
        | cast Unicode digit              | CAST('1.123456٧' AS INTERVAL SECOND)       |

    Scenario: TRY_CAST returns NULL for non-ASCII Unicode digits in INTERVAL SECOND string
      When query
        """
        SELECT TRY_CAST('1.123456٧' AS INTERVAL SECOND) AS result
        """
      Then query result
        | result |
        | NULL   |
