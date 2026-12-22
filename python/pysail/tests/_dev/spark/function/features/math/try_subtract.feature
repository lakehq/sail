# SPDX-License-Identifier: Apache-2.0

Feature: try_subtract output schema

  @function(nullability)
  Rule: Output schema

    Scenario: a non-null literal input to try_subtract yields the schema Spark declares
      When query
        """
        SELECT try_subtract(2, 1) AS result
        """
      Then query schema
        """
        root
         |-- result: integer (nullable = true)
        """

    Scenario: a non-null column input to try_subtract yields the schema Spark declares
      When query
        """
        SELECT try_subtract(CAST(id AS INT), 1) AS result FROM range(3)
        """
      Then query schema
        """
        root
         |-- result: integer (nullable = true)
        """

    Scenario: a nullable column input to try_subtract stays nullable
      When query
        """
        SELECT try_subtract(c, 1) AS result FROM VALUES (2), (CAST(NULL AS INT)) AS t(c)
        """
      Then query schema
        """
        root
         |-- result: integer (nullable = true)
        """

  Rule: Date subtraction

    Scenario Outline: try_subtract(DATE, INT) handles <case>
      When query
        """
        SELECT try_subtract(<date_expr>, <days_expr>) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case              | date_expr                 | days_expr        | result     |
        | basic subtraction | DATE '2024-03-10'         | 10               | 2024-02-29 |
        | null date         | CAST(NULL AS DATE)        | 5                | NULL       |
        | null days         | DATE '2024-03-10'         | CAST(NULL AS INT)| NULL       |
        | min-date overflow | DATE '-5877641-06-23'     | 1                | NULL       |
