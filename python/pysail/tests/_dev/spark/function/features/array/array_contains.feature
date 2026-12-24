# SPDX-License-Identifier: Apache-2.0

Feature: array_contains output schema

  @function(nullability)
  Rule: Output schema

    @sail-bug
    Scenario: a non-null literal input to array_contains yields the schema Spark declares
      When query
        """
        SELECT array_contains(array(1, 2, 3), 2) AS result
        """
      Then query schema
        """
        root
         |-- result: boolean (nullable = false)
        """

    Scenario: a nullable column input to array_contains stays nullable
      When query
        """
        SELECT array_contains(c, 2) AS result FROM VALUES (array(1, 2, 3)), (CAST(NULL AS ARRAY<INT>)) AS t(c)
        """
      Then query schema
        """
        root
         |-- result: boolean (nullable = true)
        """

  Rule: NULL values

    Scenario: array_contains with NULL arrays, items and elements
      When query
        """
        SELECT id, array_contains(a, x) AS result, NOT array_contains(a, x) AS negated
        FROM VALUES
          (1, array(1, 2), 1),
          (2, array(1, 2), 3),
          (3, array(1, NULL), 1),
          (4, array(1, NULL), 3),
          (5, array(1, 2), CAST(NULL AS INT)),
          (6, array(CAST(NULL AS INT)), CAST(NULL AS INT)),
          (7, CAST(array() AS ARRAY<INT>), 1),
          (8, CAST(array() AS ARRAY<INT>), CAST(NULL AS INT)),
          (9, CAST(NULL AS ARRAY<INT>), 1)
        AS t(id, a, x)
        """
      Then query result
        | id | result | negated |
        | 1  | true   | false   |
        | 2  | false  | true    |
        | 3  | true   | false   |
        | 4  | NULL   | NULL    |
        | 5  | NULL   | NULL    |
        | 6  | NULL   | NULL    |
        | 7  | false  | true    |
        | 8  | NULL   | NULL    |
        | 9  | NULL   | NULL    |

    Scenario: a negated array_contains filter drops arrays with NULL items
      When query
        """
        SELECT a FROM VALUES (array(1, NULL)), (array(2)), (array(3)) AS t(a)
        WHERE NOT array_contains(a, 3)
        """
      Then query result
        | a   |
        | [2] |

    Scenario: array_contains with string and nested arrays
      When query
        """
        SELECT
          array_contains(array('a', NULL), 'a') AS found,
          array_contains(array('a', NULL), 'b') AS unknown,
          array_contains(array(array(1), NULL), array(2)) AS nested_unknown,
          array_contains(array(array(1, NULL)), array(1)) AS nested_missing
        """
      Then query result
        | found | unknown | nested_unknown | nested_missing |
        | true  | NULL    | NULL           | false          |
