# SPDX-License-Identifier: Apache-2.0

Feature: bool_and, bool_or, bit_and, bit_or and bit_xor

  Rule: Grouped aggregation

    Scenario: grouped bool and bit aggregates return NULL for an all-NULL group
      When query
        """
        SELECT
          g,
          bool_and(b) AS b_and,
          bool_or(b) AS b_or,
          bit_and(v) AS v_and,
          bit_or(v) AS v_or,
          bit_xor(v) AS v_xor
        FROM VALUES
          ('a', true, 3), ('a', NULL, 5),
          ('b', CAST(NULL AS BOOLEAN), CAST(NULL AS INT)), ('b', NULL, NULL) AS t(g, b, v)
        GROUP BY g
        ORDER BY g
        """
      Then query result ordered
        | g | b_and | b_or | v_and | v_or | v_xor |
        | a | true  | true | 1     | 7    | 6     |
        | b | NULL  | NULL | NULL  | NULL | NULL  |

    Scenario: bit_xor with DISTINCT ignores duplicate values
      When query
        """
        SELECT bit_xor(v) AS b_xor, bit_xor(DISTINCT v) AS b_xor_distinct
        FROM VALUES (3), (3), (5) AS t(v)
        """
      Then query result
        | b_xor | b_xor_distinct |
        | 5     | 6              |
