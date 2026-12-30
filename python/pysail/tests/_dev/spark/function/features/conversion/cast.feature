# SPDX-License-Identifier: Apache-2.0

Feature: CAST expressions

  Rule: Timestamp timezone conversion

    Scenario: casting TIMESTAMP_NTZ to TIMESTAMP resolves the session-zone gap and overlap
      Given config spark.sql.session.timeZone = America/Los_Angeles
      When query
        """
        SELECT label, unix_micros(CAST(value AS TIMESTAMP)) AS result
        FROM VALUES
          ('gap', TIMESTAMP_NTZ '2021-03-14 02:30:00'),
          ('overlap', TIMESTAMP_NTZ '2021-11-07 01:30:00')
          AS t(label, value)
        ORDER BY label
        """
      Then query result ordered
        | label   | result           |
        | gap     | 1615717800000000 |
        | overlap | 1636273800000000 |

    Scenario Outline: casting TIMESTAMP_NTZ to TIMESTAMP supports fixed offset <timezone>
      Given config spark.sql.session.timeZone = <timezone>
      Given config spark.sql.ansi.enabled = <ansi>
      When query
        """
        SELECT
          unix_micros(CAST(value AS TIMESTAMP)) AS cast_result,
          unix_micros(TRY_CAST(value AS TIMESTAMP)) AS try_result,
          CAST(CAST(NULL AS TIMESTAMP_NTZ) AS TIMESTAMP) IS NULL AS null_result
        FROM VALUES (TIMESTAMP_NTZ '1970-01-01 00:00:00') AS t(value)
        """
      Then query result
        | cast_result | try_result | null_result |
        | <result>    | <result>   | true        |

      Examples:
        | timezone | ansi  | result       |
        | +01      | true  | -3600000000  |
        | +0130    | false | -5400000000  |
        | +01:30   | true  | -5400000000  |
        | -0130    | false | 5400000000   |
        | -00:00   | true  | 0            |
        | +18:00   | false | -64800000000 |

  Rule: DATE cast ANSI behavior

    Scenario: casting a malformed string to DATE returns null when ANSI mode is disabled
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT CAST('not-a-date' AS DATE) AS result
        """
      Then query result
        | result |
        | NULL   |

    Scenario: casting a malformed string to DATE fails when ANSI mode is enabled
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT CAST('not-a-date' AS DATE) AS result
        """
      Then query error CAST_INVALID_INPUT

  @function(nullability)
  Rule: Output schema

    Scenario: a non-null literal input to cast yields the schema Spark declares
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT cast('10' as int) AS result
        """
      Then query schema
        """
        root
         |-- result: integer (nullable = true)
        """

  Rule: Legacy STRING to INT casts

    Scenario: decimal strings truncate and overflowing strings return NULL
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT id, CAST(value AS INT) AS result
        FROM VALUES
          (0, '100'),
          (1, '1.23'),
          (2, '-4.56'),
          (3, '2147483647.999'),
          (4, '-2147483648.999'),
          (5, '2178802287'),
          (6, '2147483648'),
          (7, '-2147483649'),
          (8, '2147483648.0'),
          (9, '123.a'),
          (10, CAST(NULL AS STRING))
        AS data(id, value)
        ORDER BY id
        """
      Then query result ordered
        | id | result      |
        | 0  | 100         |
        | 1  | 1           |
        | 2  | -4          |
        | 3  | 2147483647  |
        | 4  | -2147483648 |
        | 5  | NULL        |
        | 6  | NULL        |
        | 7  | NULL        |
        | 8  | NULL        |
        | 9  | NULL        |
        | 10 | NULL        |

    Scenario: overflowing strings do not abort a filter predicate
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT value
        FROM VALUES ('2178802287'), ('100'), ('2147483648') AS data(value)
        WHERE CAST(value AS INT) = 100
        """
      Then query result
        | value |
        | 100   |

  Rule: Legacy numeric to integer casts

    Scenario Outline: overflowing number <value> converts without an error
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT
          CAST(value AS TINYINT) AS tinyint,
          CAST(value AS SMALLINT) AS smallint,
          CAST(value AS INT) AS int,
          CAST(value AS BIGINT) AS bigint
        FROM VALUES (<value>) AS data(value)
        """
      Then query result
        | tinyint   | smallint   | int   | bigint   |
        | <tinyint> | <smallint> | <int> | <bigint> |

      Examples:
        | value                                    | tinyint | smallint | int         | bigint               |
        | 3000000000D                              | -1      | -1       | 2147483647  | 3000000000           |
        | -3000000000D                             | 0       | 0        | -2147483648 | -3000000000          |
        | 1e30D                                    | -1      | -1       | 2147483647  | 9223372036854775807  |
        | CAST('NaN' AS DOUBLE)                    | 0       | 0        | 0           | 0                    |
        | CAST('Infinity' AS DOUBLE)               | -1      | -1       | 2147483647  | 9223372036854775807  |
        | CAST('-Infinity' AS FLOAT)               | 0       | 0        | -2147483648 | -9223372036854775808 |
        | -1.9D                                    | -1      | -1       | -1          | -1                   |
        | 70000F                                   | 112     | 4464     | 70000       | 70000                |
        | 4294967308L                              | 12      | 12       | 12          | 4294967308           |
        | 300                                      | 44      | 300      | 300         | 300                  |
        | 4294967308.5BD                           | 12      | 12       | 12          | 4294967308           |
        | -1.9BD                                   | -1      | -1       | -1          | -1                   |
        | 99999999999999999999BD                   | -1      | -1       | 1661992959  | 7766279631452241919  |
        | 99999999999999999999999999999999999999BD | -1      | -1       | -1          | 687399551400673279   |
        | -0.0D                                    | 0       | 0        | 0           | 0                    |
        | CAST(NULL AS DOUBLE)                     | NULL    | NULL     | NULL        | NULL                 |

    Scenario Outline: numbers in array <value> convert like scalars
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT CAST(value AS <type>) AS result
        FROM VALUES (<value>) AS data(value)
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | value                           | type              | result                 |
        | array(3000000000D, NULL, -1.5D) | ARRAY<INT>        | [2147483647, NULL, -1] |
        | array(array(4294967308L), NULL) | ARRAY<ARRAY<INT>> | [[12], NULL]           |
        | array(4294967308.5BD)           | ARRAY<INT>        | [12]                   |
        | CAST(array() AS ARRAY<DOUBLE>)  | ARRAY<INT>        | []                     |
        | CAST(NULL AS ARRAY<DOUBLE>)     | ARRAY<INT>        | NULL                   |

    Scenario: integer cast functions convert numbers like CAST
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT
          tinyint(value) AS tinyint,
          smallint(value) AS smallint,
          int(value) AS int,
          bigint(value) AS bigint
        FROM VALUES (1e30D) AS data(value)
        """
      Then query result
        | tinyint | smallint | int        | bigint              |
        | -1      | -1       | 2147483647 | 9223372036854775807 |

    Scenario: only fractional sources make an integer cast nullable
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT
          CAST(d AS INT) AS double,
          CAST(f AS BIGINT) AS float,
          CAST(n AS INT) AS decimal,
          int(d) AS function,
          CAST(b AS INT) AS bigint,
          CAST(array(d) AS ARRAY<INT>) AS array
        FROM VALUES (3000000000D, 1F, 4294967308.5BD, 4294967308L) AS data(d, f, n, b)
        """
      Then query schema
        """
        root
         |-- double: integer (nullable = true)
         |-- float: long (nullable = true)
         |-- decimal: integer (nullable = true)
         |-- function: integer (nullable = true)
         |-- bigint: integer (nullable = false)
         |-- array: array (nullable = false)
         |    |-- element: integer (containsNull = true)
        """
      Then query result
        | double     | float | decimal | function   | bigint | array        |
        | 2147483647 | 1     | 12      | 2147483647 | 12     | [2147483647] |

    Scenario: rows group by a clamped integer cast
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT CAST(value AS INT) AS k, count(*) AS c
        FROM VALUES (3e9D), (4e9D), (1D), (CAST(NULL AS DOUBLE)) AS data(value)
        GROUP BY CAST(value AS INT)
        ORDER BY k
        """
      Then query result ordered
        | k          | c |
        | NULL       | 1 |
        | 1          | 1 |
        | 2147483647 | 2 |

    Scenario: a wrapping integer cast filters rows
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT value
        FROM VALUES (4294967308L), (12L), (13L) AS data(value)
        WHERE CAST(value AS INT) = 12
        ORDER BY value
        """
      Then query result ordered
        | value      |
        | 12         |
        | 4294967308 |

    Scenario: a wrapping integer cast joins rows
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT a.value, b.k
        FROM VALUES (4294967308L), (12L), (13L) AS a(value)
        JOIN VALUES (12), (14) AS b(k) ON CAST(a.value AS INT) = b.k
        ORDER BY a.value
        """
      Then query result ordered
        | value      | k  |
        | 12         | 12 |
        | 4294967308 | 12 |

    Scenario: a wrapping integer cast correlates a subquery
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT
          k,
          (SELECT max(v) FROM VALUES (4294967308L, 1), (12L, 2), (13L, 3) AS i(b, v)
           WHERE CAST(b AS INT) = k) AS scalar,
          (SELECT count(*) FROM VALUES (4294967308L), (12L), (13L) AS i(b)
           WHERE CAST(b AS INT) = k) AS count,
          EXISTS (SELECT 1 FROM VALUES (4294967308L) AS i(b) WHERE CAST(b AS INT) = k) AS found
        FROM VALUES (12), (13), (14), (CAST(NULL AS INT)) AS o(k)
        ORDER BY k
        """
      Then query result ordered
        | k    | scalar | count | found |
        | NULL | NULL   | 0     | false |
        | 12   | 2      | 2     | true  |
        | 13   | 3      | 1     | false |
        | 14   | NULL   | 0     | false |

    @sail-bug
    Scenario Outline: numbers in <type> convert like scalars
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT CAST(<value> AS <type>).a AS result
        FROM VALUES (3000000000D) AS data(d)
        """
      Then query result
        | result     |
        | 2147483647 |

      Examples:
        | value                | type             |
        | map('a', d)          | MAP<STRING, INT> |
        | named_struct('a', d) | STRUCT<a: INT>   |

  Rule: ANSI and TRY casts stay strict

    Scenario Outline: ANSI CAST rejects overflowing number <value>
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT CAST(value AS <type>) AS result
        FROM VALUES (<value>) AS data(value)
        """
      Then query error (CAST_OVERFLOW|[Cc]an't cast|out of range)

      Examples:
        | value              | type       |
        | 3000000000D        | INT        |
        | 4294967308L        | INT        |
        | array(3000000000D) | ARRAY<INT> |

    Scenario Outline: TRY_CAST returns NULL for overflowing numbers with ANSI <ansi>
      Given config spark.sql.ansi.enabled = <ansi>
      When query
        """
        SELECT
          TRY_CAST(d AS INT) AS double,
          TRY_CAST(b AS INT) AS bigint,
          TRY_CAST(array(d) AS ARRAY<INT>) AS array
        FROM VALUES (3000000000D, 4294967308L) AS data(d, b)
        """
      Then query result
        | double | bigint | array  |
        | NULL   | NULL   | [NULL] |

      Examples:
        | ansi  |
        | true  |
        | false |

    Scenario Outline: ANSI CAST rejects <case>
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT CAST(<input> AS INT) AS result
        """
      Then query error <error>

      Examples:
        | case                    | input        | error      |
        | a decimal string        | '1.23'       | 1.23       |
        | an overflowing integer  | '2147483648' | 2147483648 |

    Scenario: TRY_CAST returns NULL for decimal and overflowing strings
      When query
        """
        SELECT id, TRY_CAST(value AS INT) AS result
        FROM VALUES
          (0, '100'),
          (1, '1.23'),
          (2, '2147483648')
        AS data(id, value)
        ORDER BY id
        """
      Then query result ordered
        | id | result |
        | 0  | 100    |
        | 1  | NULL   |
        | 2  | NULL   |
