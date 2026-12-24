# SPDX-License-Identifier: Apache-2.0

Feature: bit_and, bit_or and bit_xor over sliding window frames

  Rule: Sliding frames retract values that leave the frame

    Scenario: bit_and, bit_or and bit_xor with ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
      When query
        """
        SELECT
          o,
          bit_and(o) OVER (ORDER BY o ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_and,
          bit_or(o) OVER (ORDER BY o ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_or,
          bit_xor(o) OVER (ORDER BY o ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_xor
        FROM VALUES (1), (2), (3), (4) AS t(o)
        ORDER BY o
        """
      Then query result ordered
        | o | b_and | b_or | b_xor |
        | 1 | 1     | 1    | 1     |
        | 2 | 0     | 3    | 3     |
        | 3 | 2     | 3    | 1     |
        | 4 | 0     | 7    | 7     |

    Scenario: bits are restored and cleared as values leave a ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING frame
      When query
        """
        SELECT
          id,
          bit_and(a) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS a_and,
          bit_xor(a) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS a_xor,
          bit_or(o) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS o_or
        FROM VALUES
          (1, 15, 0), (2, 14, 1), (3, 13, 2), (4, 11, 4), (5, 7, 8), (6, 15, 0), (7, 15, 0) AS t(id, a, o)
        ORDER BY id
        """
      Then query result ordered
        | id | a_and | a_xor | o_or |
        | 1  | 14    | 1     | 1    |
        | 2  | 12    | 12    | 3    |
        | 3  | 8     | 7     | 7    |
        | 4  | 0     | 15    | 15   |
        | 5  | 1     | 14    | 14   |
        | 6  | 3     | 12    | 12   |
        | 7  | 7     | 7     | 8    |

    Scenario: bit_and, bit_or and bit_xor with RANGE BETWEEN 1 PRECEDING AND CURRENT ROW and peer rows
      When query
        """
        SELECT
          o,
          v,
          bit_and(v) OVER (ORDER BY o RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_and,
          bit_or(v) OVER (ORDER BY o RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_or,
          bit_xor(v) OVER (ORDER BY o RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_xor
        FROM VALUES (1, 1), (1, 2), (2, 4), (4, 8) AS t(o, v)
        ORDER BY o, v
        """
      Then query result ordered
        | o | v | b_and | b_or | b_xor |
        | 1 | 1 | 0     | 3    | 3     |
        | 1 | 2 | 0     | 3    | 3     |
        | 2 | 4 | 0     | 7    | 7     |
        | 4 | 8 | 8     | 8    | 8     |

  Rule: NULL and empty frames

    Scenario: bit aggregates ignore NULL and return NULL for an all-NULL frame
      When query
        """
        SELECT
          id,
          bit_and(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_and,
          bit_or(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_or,
          bit_xor(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_xor
        FROM VALUES
          (1, CAST(NULL AS INT)), (2, 6), (3, NULL), (4, NULL), (5, 3), (6, 5) AS t(id, v)
        ORDER BY id
        """
      Then query result ordered
        | id | b_and | b_or | b_xor |
        | 1  | NULL  | NULL | NULL  |
        | 2  | 6     | 6    | 6     |
        | 3  | 6     | 6    | 6     |
        | 4  | NULL  | NULL | NULL  |
        | 5  | 3     | 3    | 3     |
        | 6  | 1     | 7    | 6     |

    Scenario: bit aggregates return NULL for an empty frame
      When query
        """
        SELECT
          id,
          bit_and(v) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS b_and,
          bit_or(v) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS b_or,
          bit_xor(v) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS b_xor
        FROM VALUES (1, 1), (2, 2), (3, 4), (4, 8) AS t(id, v)
        ORDER BY id
        """
      Then query result ordered
        | id | b_and | b_or | b_xor |
        | 1  | NULL  | NULL | NULL  |
        | 2  | 1     | 1    | 1     |
        | 3  | 0     | 3    | 3     |
        | 4  | 0     | 6    | 6     |

    Scenario: bit aggregates of a NULL literal over a sliding frame return NULL
      When query
        """
        SELECT
          o,
          bit_and(NULL) OVER (ORDER BY o ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_and,
          bit_or(NULL) OVER (ORDER BY o ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_or,
          bit_xor(NULL) OVER (ORDER BY o ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_xor
        FROM VALUES (1), (2), (3) AS t(o)
        ORDER BY o
        """
      Then query result ordered
        | o | b_and | b_or | b_xor |
        | 1 | NULL  | NULL | NULL  |
        | 2 | NULL  | NULL | NULL  |
        | 3 | NULL  | NULL | NULL  |

  Rule: Partitions reset the frame

    Scenario: bit aggregates with PARTITION BY and a sliding frame
      When query
        """
        SELECT
          g,
          id,
          bit_and(v) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_and,
          bit_or(v) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_or,
          bit_xor(v) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_xor
        FROM VALUES
          ('a', 1, 3), ('a', 2, 5), ('a', 3, 6),
          ('b', 1, NULL), ('b', 2, 12), ('b', 3, 10) AS t(g, id, v)
        ORDER BY g, id
        """
      Then query result ordered
        | g | id | b_and | b_or | b_xor |
        | a | 1  | 3     | 3    | 3     |
        | a | 2  | 1     | 7    | 6     |
        | a | 3  | 4     | 7    | 3     |
        | b | 1  | NULL  | NULL | NULL  |
        | b | 2  | 12    | 12   | 12    |
        | b | 3  | 8     | 14   | 6     |

  Rule: Every integer width, including negative values and the sign bit

    Scenario Outline: bit aggregates over <type> with ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
      When query
        """
        SELECT
          id,
          v,
          bit_and(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_and,
          bit_or(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_or,
          bit_xor(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_xor
        FROM (
          SELECT id, CAST(s AS <type>) AS v
          FROM VALUES
            (1, '<min>'), (2, '-1'), (3, '<max>'), (4, '0'), (5, '-2'),
            (6, '5'), (7, '-8'), (8, '3'), (9, '1') AS t(id, s)
        )
        ORDER BY id
        """
      Then query result ordered
        | id | v     | b_and | b_or  | b_xor |
        | 1  | <min> | <min> | <min> | <min> |
        | 2  | -1    | <min> | -1    | <max> |
        | 3  | <max> | <max> | -1    | <min> |
        | 4  | 0     | 0     | <max> | <max> |
        | 5  | -2    | 0     | -2    | -2    |
        | 6  | 5     | 4     | -1    | -5    |
        | 7  | -8    | 0     | -3    | -3    |
        | 8  | 3     | 0     | -5    | -5    |
        | 9  | 1     | 1     | 3     | 2     |

      Examples:
        | type     | min                  | max                 |
        | TINYINT  | -128                 | 127                 |
        | SMALLINT | -32768               | 32767               |
        | INT      | -2147483648          | 2147483647          |
        | BIGINT   | -9223372036854775808 | 9223372036854775807 |

    Scenario Outline: bit aggregates over a sliding frame return the input type <type>
      When query
        """
        SELECT
          bit_and(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_and,
          bit_or(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_or,
          bit_xor(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_xor
        FROM (SELECT 1 AS id, CAST(1 AS <type>) AS v)
        """
      Then query column types
        | column | type   |
        | b_and  | <name> |
        | b_or   | <name> |
        | b_xor  | <name> |

      Examples:
        | type     | name     |
        | TINYINT  | tinyint  |
        | SMALLINT | smallint |
        | INT      | int      |
        | BIGINT   | bigint   |
