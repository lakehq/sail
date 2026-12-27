# SPDX-License-Identifier: Apache-2.0

Feature: to_timestamp_ntz

  Rule: Result values (migrated from test_to_timestamp_ntz.txt doctests)

    Scenario: to_timestamp_ntz doctest #1 (result) — input LTZ timestamps under Amsterdam
      Given config spark.sql.session.timeZone = Europe/Amsterdam
      When query
        """
        SELECT ts FROM VALUES (TIMESTAMP_LTZ '2023-01-01 10:00:00'), (TIMESTAMP_LTZ '2023-01-01 03:00:00') AS t(ts)
        """
      Then query result
        | ts                  |
        | 2023-01-01 10:00:00 |
        | 2023-01-01 03:00:00 |

    Scenario: to_timestamp_ntz doctest #2 (result)
      Given config spark.sql.session.timeZone = Europe/Amsterdam
      When query
        """
        SELECT to_timestamp_ntz(ts) AS r FROM VALUES (TIMESTAMP_LTZ '2023-01-01 10:00:00'), (TIMESTAMP_LTZ '2023-01-01 03:00:00') AS t(ts)
        """
      Then query result
        | r                   |
        | 2023-01-01 10:00:00 |
        | 2023-01-01 03:00:00 |

  Rule: Output schema (migrated from test_to_timestamp_ntz.txt printSchema doctests)

    # The inline-table TIMESTAMP column is non-nullable and the conversion cannot fail, so
    # Spark keeps the result non-nullable. Sail widens it.
    @function(nullability)
    Scenario: to_timestamp_ntz doctest #3 (schema)
      Given config spark.sql.session.timeZone = Europe/Amsterdam
      When query
        """
        SELECT to_timestamp_ntz(ts) AS r FROM VALUES (TIMESTAMP_LTZ '2023-01-01 10:00:00'), (TIMESTAMP_LTZ '2023-01-01 03:00:00') AS t(ts)
        """
      Then query schema
        """
        root
         |-- r: timestamp_ntz (nullable = false)
        """

  Rule: to_timestamp_ntz does NOT accept numeric input, unlike to_timestamp
    # ParseToTimestamp.inputTypes adds NumericType to the accepted set only when the
    # target `dataType.isInstanceOf[TimestampType]`, and TimestampNTZType is a SIBLING of
    # TimestampType, not a subclass. So for an NTZ target the number is implicitly cast to
    # STRING first and then parsed, and the text '1' is not a timestamp. Plain
    # to_timestamp instead casts the number to TIMESTAMP with SECONDS semantics and
    # succeeds. An implementation that routes both through one numeric path diverges on
    # exactly one of them, so the pair below is what discriminates.
    # Measured on Spark JVM 4.2.0.

    Scenario: to_timestamp accepts a number, as seconds since the epoch
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT to_timestamp(1) AS result
        """
      Then query result
        | result              |
        | 1970-01-01 00:00:01 |

    Scenario Outline: to_timestamp_ntz rejects a non-parseable type under ANSI: <case>
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT to_timestamp_ntz(<input>) AS result
        """
      Then query error cannot be cast to "TIMESTAMP_NTZ" because it is malformed

      Examples:
        | case    | input                      |
        | zero    | 0                          |
        | integer | 1                          |
        | double  | 1.5                        |
        | decimal | CAST(1.5 AS DECIMAL(10,2)) |
        | boolean | true                       |
        | binary  | X'48656C6C6F'              |

    Scenario Outline: to_timestamp_ntz turns the same input into NULL without ANSI: <case>
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT to_timestamp_ntz(<input>) AS result
        """
      Then query result
        | result |
        | NULL   |

      Examples:
        | case    | input                      |
        | zero    | 0                          |
        | integer | 1                          |
        | double  | 1.5                        |
        | decimal | CAST(1.5 AS DECIMAL(10,2)) |
        | boolean | true                       |
        | binary  | X'48656C6C6F'              |

  Rule: FixedDateTimePattern fast path (yyyy/MM/dd HH:mm:ss and yyyy-MM-dd HH:mm:ss)

    Scenario: Fixed pattern parses leap day, proleptic year 0000, and preserves DST spring-forward wall-clock without shifting
      Given config spark.sql.session.timeZone = America/Los_Angeles
      When query
        """
        SELECT
          CAST(to_timestamp_ntz('2024/02/29 12:34:56', 'yyyy/MM/dd HH:mm:ss') AS STRING) AS leap_slash,
          CAST(to_timestamp_ntz('2024-02-29 12:34:56', 'yyyy-MM-dd HH:mm:ss') AS STRING) AS leap_dash,
          CAST(to_timestamp_ntz('2024-03-10 02:30:00', 'yyyy-MM-dd HH:mm:ss') AS STRING) AS dst_gap_wall,
          CAST(to_timestamp_ntz('2024/11/03 01:30:00', 'yyyy/MM/dd HH:mm:ss') AS STRING) AS dst_overlap_wall,
          CAST(to_timestamp_ntz('0000/01/01 00:00:00', 'yyyy/MM/dd HH:mm:ss') AS STRING) AS y0_slash,
          CAST(to_timestamp_ntz('0000-01-01 00:00:00', 'yyyy-MM-dd HH:mm:ss') AS STRING) AS y0_dash
        """
      Then query result
        | leap_slash          | leap_dash           | dst_gap_wall        | dst_overlap_wall    | y0_slash            | y0_dash             |
        | 2024-02-29 12:34:56 | 2024-02-29 12:34:56 | 2024-03-10 02:30:00 | 2024-11-03 01:30:00 | 0000-01-01 00:00:00 | 0000-01-01 00:00:00 |

    Scenario Outline: Fixed pattern rejects invalid dates and YearOfEra year 0000 in to_timestamp_ntz under ANSI: <case>
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT to_timestamp_ntz(<input>, <fmt>) AS result
        """
      Then query error (?i)(cannot be parsed|CANNOT_PARSE_TIMESTAMP|Invalid|YearOfEra)

      Examples:
        | case                  | input                    | fmt                     |
        | non-leap Feb 29 slash | '2023/02/29 12:34:56'    | 'yyyy/MM/dd HH:mm:ss'   |
        | month 13 dash         | '2024-13-01 00:00:00'    | 'yyyy-MM-dd HH:mm:ss'   |
        | year 0000 slash + era | '0000/01/01 00:00:00 AD' | 'yyyy/MM/dd HH:mm:ss G' |
        | year 0000 dash + era  | '0000-01-01 00:00:00 AD' | 'yyyy-MM-dd HH:mm:ss G' |

    Scenario Outline: Fixed pattern returns NULL for invalid dates and YearOfEra year 0000 in to_timestamp_ntz when ANSI is false: <case>
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT to_timestamp_ntz(<input>, <fmt>) AS result
        """
      Then query result
        | result |
        | NULL   |

      Examples:
        | case                  | input                    | fmt                     |
        | non-leap Feb 29 slash | '2023/02/29 12:34:56'    | 'yyyy/MM/dd HH:mm:ss'   |
        | month 13 dash         | '2024-13-01 00:00:00'    | 'yyyy-MM-dd HH:mm:ss'   |
        | year 0000 dash + era  | '0000-01-01 00:00:00 AD' | 'yyyy-MM-dd HH:mm:ss G' |
