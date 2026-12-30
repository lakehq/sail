# SPDX-License-Identifier: Apache-2.0

Feature: Spark numeric cast semantics
  # Reference results from Spark JVM 4.3.0 with ANSI enabled unless indicated.

  Rule: Time and timestamp casts use seconds

    Scenario: Timestamp integers floor negative fractions and decimals retain exact microseconds
      When query
        """
        SELECT CAST(timestamp_micros(x) AS BIGINT) AS seconds,
               TRY_CAST(timestamp_micros(x) AS INT) AS narrow,
               CAST(timestamp_micros(x) AS DECIMAL(38,18)) AS precise
        FROM VALUES (-1L), (-1000000L), (1000001L), (9223372036854775807L), (NULL) AS t(x)
        """
      Then query result
        | seconds       | narrow | precise                          |
        | -1            | -1     | -0.000001000000000000            |
        | -1            | -1     | -1.000000000000000000            |
        | 1             | 1      | 1.000001000000000000             |
        | 9223372036854 | NULL   | 9223372036854.775807000000000000 |
        | NULL          | NULL   | NULL                             |

    Scenario: Timestamp casts saturate integral seconds and truncate fractional microseconds
      When query
        """
        SELECT unix_micros(CAST(9223372036854775807L AS TIMESTAMP)) AS high,
               unix_micros(CAST(-9223372036854775808L AS TIMESTAMP)) AS low,
               unix_micros(CAST(2.1234569 AS TIMESTAMP)) AS fractional,
               TRY_CAST(DOUBLE('NaN') AS TIMESTAMP) IS NULL AS invalid,
               TRY_CAST(1e30D AS TIMESTAMP) IS NULL AS overflow
        """
      Then query result
        | high                | low                  | fractional | invalid | overflow |
        | 9223372036854775807 | -9223372036854775808 | 2123456    | true    | true     |

    Scenario: Extreme timestamp strings render the entire microsecond range
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT CAST(CAST(9223372036854775807L AS TIMESTAMP) AS STRING) AS high,
               CAST(CAST(-9223372036854775808L AS TIMESTAMP) AS STRING) AS low
        """
      Then query result
        | high                          | low                           |
        | +294247-01-10 04:00:54.775807 | -290308-12-21 19:59:05.224192 |

    Scenario: Wide decimal seconds use Spark literal and column precision
      When query
        """
        SELECT unix_micros(CAST(999999999999999999999999999999999999.99 AS TIMESTAMP)) AS folded,
               unix_micros(CAST(CAST(concat('99999999999999999999999999999999999', CAST(id AS STRING), '.99')
                                    AS DECIMAL(38,2)) AS TIMESTAMP)) AS dynamic
        FROM range(9, 10)
        """
      Then query result
        | folded               | dynamic              |
        | -6640025486929952768 | -6640025486929962768 |

    @spark-4.1
    Scenario: A time of day counts seconds from midnight
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT CAST(TIME '12:34:56.123456' AS BIGINT) AS seconds,
               CAST(TIME '12:34:56.123456' AS DECIMAL(38,18)) AS precise,
               TRY_CAST(TIME '12:34:56.123456' AS SMALLINT) AS narrow
        """
      Then query result
        | seconds | precise                  | narrow |
        | 45296   | 45296.123456000000000000 | NULL   |

    @spark-4.3
    Scenario: Time casts attach the session date and parse complete time strings
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.session.timeZone = America/Los_Angeles
      When query
        """
        SELECT CAST(CAST(t AS TIMESTAMP) AS DATE) = current_date() AS today,
               CAST(CAST(t AS TIMESTAMP_NTZ) AS DATE) = current_date() AS local_today,
               CAST(CAST(t AS TIMESTAMP) AS TIME) = t AS same_time,
               TRY_CAST('12' AS TIME) IS NULL AS invalid
        FROM VALUES (TIME '12:34:56.123456') AS v(t)
        """
      Then query result
        | today | local_today | same_time | invalid |
        | true  | true        | true      | true    |

  Rule: Interval casts use the trailing field

    Scenario: Interval type names retain the target qualifier
      When query
        """
        SELECT typeof(CAST(1 AS INTERVAL YEAR)) AS years,
               typeof(CAST(1 AS INTERVAL SECOND)) AS seconds,
               typeof(CAST(1 AS INTERVAL DAY TO HOUR)) AS hours
        """
      Then query result
        | years         | seconds         | hours                |
        | interval year | interval second | interval day to hour |

    Scenario: Decimal intervals round at the microsecond and truncate to integer seconds
      When query
        """
        SELECT CAST(CAST(2.1234569 AS INTERVAL DAY TO SECOND) AS DECIMAL(10,6)) AS positive,
               CAST(CAST(-0.0000005 AS INTERVAL SECOND) AS DECIMAL(10,6)) AS negative,
               CAST(INTERVAL '-1 01:02:03.5' DAY TO SECOND AS BIGINT) AS seconds,
               CAST(INTERVAL '-1 01:02:03.5' DAY TO SECOND AS DECIMAL(38,18)) AS precise
        """
      Then query result
        | positive | negative  | seconds | precise                   |
        | 2.123457 | -0.000001 | -90123  | -90123.500000000000000000 |

    Scenario: Year month and day time intervals retain the declared unit
      When query
        """
        SELECT CAST(CAST(1.5 AS INTERVAL YEAR) AS BIGINT) AS years,
               CAST(CAST(1.5 AS INTERVAL MONTH) AS DECIMAL(5,2)) AS months,
               CAST(INTERVAL '1 02' DAY TO HOUR AS BIGINT) AS hours,
               CAST(INTERVAL '1 02:03' DAY TO MINUTE AS DECIMAL(10,2)) AS minutes,
               CAST(CAST(-2 AS INTERVAL DAY) AS BIGINT) AS days
        """
      Then query result
        | years | months | hours | minutes | days |
        | 1     | 2.00   | 26    | 1563.00 | -2   |

    Scenario: TRY_CAST detects overflow after scaling to physical interval units
      When query
        """
        SELECT TRY_CAST(9223372036854775807L AS INTERVAL SECOND) IS NULL AS seconds,
               TRY_CAST(2147483648L AS INTERVAL MONTH) IS NULL AS months,
               TRY_CAST(99999999999999999999999999999.99 AS INTERVAL DAY) IS NULL AS days
        """
      Then query result
        | seconds | months | days |
        | true    | true   | true |

  Rule: Scalar conversion and overflow

    Scenario: Booleans and exact decimals convert in both directions
      When query
        """
        SELECT CAST(true AS DECIMAL(5,2)) AS one, CAST(false AS DECIMAL(5,2)) AS zero,
               CAST(0.00 AS BOOLEAN) AS f, CAST(-0.01 AS BOOLEAN) AS t,
               TRY_CAST(true AS DECIMAL(1,1)) AS overflow
        """
      Then query result
        | one  | zero | f     | t    | overflow |
        | 1.00 | 0.00 | false | true | NULL     |

    Scenario: Legacy decimal strings retain small values and the scale of zero
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT CAST(CAST(0 AS DECIMAL(38,18)) AS STRING) AS zero,
               CAST(CAST(0.000000123 AS DECIMAL(38,18)) AS STRING) AS small
        """
      Then query result
        | zero  | small            |
        | 0E-18 | 1.23000000000E-7 |

    Scenario: Legacy integer binary casts preserve the source width and big endian order
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT hex(CAST(258 AS BINARY)) AS i, hex(CAST(-2S AS BINARY)) AS s,
               hex(CAST(1L AS BINARY)) AS l
        """
      Then query result
        | i        | s    | l                |
        | 00000102 | FFFE | 0000000000000001 |

    Scenario: Legacy integer casts wrap numeric values and saturate floating point values
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT CAST(128 AS TINYINT) AS b, CAST(2147483648L AS INT) AS i,
               CAST(DOUBLE('NaN') AS INT) AS n, CAST(DOUBLE('Infinity') AS INT) AS inf,
               CAST(18446744073709551617.9 AS BIGINT) AS l
        """
      Then query result
        | b    | i           | n | inf        | l |
        | -128 | -2147483648 | 0 | 2147483647 | 1 |

    Scenario: Legacy string casts truncate decimals and null malformed or overflowing values
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT CAST('-.5' AS BIGINT) AS a, CAST('123.456' AS TINYINT) AS b,
               CAST('32768' AS SMALLINT) AS c, CAST('invalid' AS BOOLEAN) AS d,
               CAST('invalid' AS DOUBLE) AS e, TRY_CAST('123.456' AS TINYINT) AS f
        """
      Then query result
        | a | b   | c    | d    | e    | f    |
        | 0 | 123 | NULL | NULL | NULL | NULL |

    Scenario Outline: Invalid casts are rejected during analysis for <expr>
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT <expr>
        """
      Then query error .*DATATYPE_MISMATCH.*

      Examples:
        | expr                             |
        | CAST(1 AS ARRAY<INT>)            |
        | TRY_CAST(1 AS ARRAY<INT>)        |
        | CAST(1 AS TIMESTAMP_NTZ)         |
        | CAST(1.0D AS INTERVAL SECOND)    |
        | CAST(1 AS DATE)                  |
        | CAST(1.2 AS VOID)                |
        | CAST(258 AS BINARY)              |
        | TRY_CAST(258 AS BINARY)          |

  Rule: Geospatial casts preserve the spatial reference system

    @spark-4.3
    Scenario: Geospatial casts distinguish geography and geometry from their binary storage
      When query
        """
        SELECT typeof(CAST(st_geogfromwkb(wkb) AS GEOMETRY(4326))) AS geom,
               typeof(CAST(st_geomfromwkb(wkb, 4326) AS GEOGRAPHY(4326))) AS geog,
               hex(st_asbinary(st_geomfromwkb(wkb, 4326))) AS payload
        FROM VALUES (X'0101000000000000000000F03F0000000000000040') AS t(wkb)
        """
      Then query result
        | geom           | geog            | payload                                    |
        | geometry(4326) | geography(4326) | 0101000000000000000000F03F0000000000000040 |
      When query
        """
        SELECT CAST(X'0101000000000000000000F03F0000000000000040' AS GEOMETRY(4326))
        """
      Then query error .*DATATYPE_MISMATCH.*
