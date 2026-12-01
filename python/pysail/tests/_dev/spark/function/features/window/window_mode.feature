# SPDX-License-Identifier: Apache-2.0

Feature: mode over sliding window frames

  Rule: Sliding frames retract values that leave the frame

    Scenario: mode with ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
      When query
        """
        SELECT
          id,
          v,
          mode(v) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS m
        FROM VALUES (1, 1), (2, 1), (3, 2), (4, 2), (5, 2), (6, 3), (7, 3), (8, 3) AS t(id, v)
        ORDER BY id
        """
      Then query result ordered
        | id | v | m |
        | 1  | 1 | 1 |
        | 2  | 1 | 1 |
        | 3  | 2 | 1 |
        | 4  | 2 | 2 |
        | 5  | 2 | 2 |
        | 6  | 3 | 2 |
        | 7  | 3 | 3 |
        | 8  | 3 | 3 |

    Scenario: mode over doubles with ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
      When query
        """
        SELECT
          id,
          mode(v) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS m
        FROM (
          SELECT id, CAST(x AS DOUBLE) AS v
          FROM VALUES (1, 1.5), (2, 1.5), (3, 2.5), (4, 2.5), (5, 2.5) AS t(id, x)
        )
        ORDER BY id
        """
      Then query result ordered
        | id | m   |
        | 1  | 1.5 |
        | 2  | 1.5 |
        | 3  | 1.5 |
        | 4  | 2.5 |
        | 5  | 2.5 |

    @spark-4
    Scenario: deterministic mode returns the lowest tied value with ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING
      When query
        """
        SELECT
          id,
          v,
          mode(v, true) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS m
        FROM VALUES (1, 5), (2, -3), (3, 5), (4, -3), (5, 7), (6, 7), (7, 7) AS t(id, v)
        ORDER BY id
        """
      Then query result ordered
        | id | v  | m  |
        | 1  | 5  | -3 |
        | 2  | -3 | 5  |
        | 3  | 5  | -3 |
        | 4  | -3 | -3 |
        | 5  | 7  | 7  |
        | 6  | 7  | 7  |
        | 7  | 7  | 7  |

  Rule: NULL frames

    Scenario: mode ignores NULL and returns NULL for an all-NULL frame
      When query
        """
        SELECT
          id,
          mode(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS m
        FROM VALUES
          (1, 'x'), (2, CAST(NULL AS STRING)), (3, NULL), (4, 'y'), (5, 'y'), (6, NULL) AS t(id, v)
        ORDER BY id
        """
      Then query result ordered
        | id | m    |
        | 1  | x    |
        | 2  | x    |
        | 3  | NULL |
        | 4  | y    |
        | 5  | y    |
        | 6  | y    |

  Rule: Partitions reset the frame

    @spark-4
    Scenario: deterministic mode with PARTITION BY and a sliding frame
      When query
        """
        SELECT
          g,
          id,
          mode(v, true) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS m
        FROM VALUES
          ('a', 1, 'p'), ('a', 2, 'q'), ('a', 3, 'q'),
          ('b', 1, 'r'), ('b', 2, 'r'), ('b', 3, 's') AS t(g, id, v)
        ORDER BY g, id
        """
      Then query result ordered
        | g | id | m |
        | a | 1  | p |
        | a | 2  | p |
        | a | 3  | q |
        | b | 1  | r |
        | b | 2  | r |
        | b | 3  | r |
