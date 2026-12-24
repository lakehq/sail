# SPDX-License-Identifier: Apache-2.0

Feature: shiftrightunsigned output schema

  @function(nullability)
  Rule: Output schema

    Scenario: a non-null literal input to shiftrightunsigned yields the schema Spark declares
      When query
        """
        SELECT shiftrightunsigned(4, 1) AS result
        """
      Then query schema
        """
        root
         |-- result: integer (nullable = false)
        """

    Scenario: a non-null column input to shiftrightunsigned yields the schema Spark declares
      When query
        """
        SELECT shiftrightunsigned(CAST(id AS INT), 1) AS result FROM range(3)
        """
      Then query schema
        """
        root
         |-- result: integer (nullable = false)
        """

    Scenario: a nullable column input to shiftrightunsigned stays nullable
      When query
        """
        SELECT shiftrightunsigned(c, 1) AS result FROM VALUES (4), (CAST(NULL AS INT)) AS t(c)
        """
      Then query schema
        """
        root
         |-- result: integer (nullable = true)
        """

  Rule: The sign bit is shifted like any other bit

    Scenario: shiftrightunsigned on INT values
      When query
        """
        SELECT
          v,
          shiftrightunsigned(v, 0) AS by_0,
          shiftrightunsigned(v, 1) AS by_1,
          v >>> 31 AS by_31
        FROM VALUES (0), (5), (-1), (-7), (2147483647), (-2147483648), (CAST(NULL AS INT)) AS t(v)
        """
      Then query result
        | v           | by_0        | by_1       | by_31 |
        | 0           | 0           | 0          | 0     |
        | 5           | 5           | 2          | 0     |
        | -1          | -1          | 2147483647 | 1     |
        | -7          | -7          | 2147483644 | 1     |
        | 2147483647  | 2147483647  | 1073741823 | 0     |
        | -2147483648 | -2147483648 | 1073741824 | 1     |
        | NULL        | NULL        | NULL       | NULL  |

    Scenario: shiftrightunsigned on BIGINT values
      When query
        """
        SELECT
          v,
          shiftrightunsigned(v, 0) AS by_0,
          shiftrightunsigned(v, 1) AS by_1,
          v >>> 63 AS by_63
        FROM VALUES (5L), (-1L), (-7L), (9223372036854775807L), (-9223372036854775807L - 1L) AS t(v)
        """
      Then query result
        | v                    | by_0                 | by_1                | by_63 |
        | 5                    | 5                    | 2                   | 0     |
        | -1                   | -1                   | 9223372036854775807 | 1     |
        | -7                   | -7                   | 9223372036854775804 | 1     |
        | 9223372036854775807  | 9223372036854775807  | 4611686018427387903 | 0     |
        | -9223372036854775808 | -9223372036854775808 | 4611686018427387904 | 1     |

    Scenario: shiftrightunsigned widens TINYINT and SMALLINT to INT
      When query
        """
        SELECT
          shiftrightunsigned(-8Y, 1) AS b,
          shiftrightunsigned(-8S, 1) AS s,
          typeof(shiftrightunsigned(-8Y, 1)) AS t
        """
      Then query result
        | b          | s          | t   |
        | 2147483644 | 2147483644 | int |

  Rule: The shift amount wraps at the bit width

    Scenario: shiftrightunsigned by a negative or large amount
      When query
        """
        SELECT
          shiftrightunsigned(-7, 32) AS int_by_32,
          shiftrightunsigned(-7, 33) AS int_by_33,
          shiftrightunsigned(-7, -1) AS int_by_minus_1,
          shiftrightunsigned(-7L, 65) AS bigint_by_65,
          shiftrightunsigned(-7, CAST(NULL AS INT)) AS by_null
        """
      Then query result
        | int_by_32 | int_by_33  | int_by_minus_1 | bigint_by_65        | by_null |
        | -7        | 2147483644 | 1              | 9223372036854775804 | NULL    |
