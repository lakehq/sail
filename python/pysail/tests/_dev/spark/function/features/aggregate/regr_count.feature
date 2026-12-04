# SPDX-License-Identifier: Apache-2.0

Feature: regr_count aggregate function

  Rule: regr_count counts the pairs where both inputs are non-null

    # Collected so that PySpark converts the Arrow result: Spark returns BIGINT here,
    # and PySpark cannot convert an unsigned 64-bit integer column.
    Scenario Outline: regr_count: <case>
      When query
        """
        SELECT regr_count(y, x) AS n FROM VALUES <rows> AS tab(y, x)
        """
      Then query result collected
        | n   |
        | <n> |

      Examples:
        | case                      | rows                                 | n |
        | all pairs non-null        | (1, 2), (2, 2), (2, 3), (2, 4)       | 4 |
        | null x                    | (1, null)                            | 0 |
        | null y                    | (null, 1)                            | 0 |
        | one null x                | (1, 2), (2, null), (2, 3), (2, 4)    | 3 |
        | one null x and one null y | (1, 2), (2, null), (null, 3), (2, 4) | 2 |

    Scenario: regr_count per group
      When query
        """
        SELECT g, regr_count(y, x) AS n
        FROM VALUES ('a', 1, 2), ('a', 2, null), ('b', 3, 4), ('b', 5, 6) AS tab(g, y, x)
        GROUP BY g
        ORDER BY g
        """
      Then query result collected ordered
        | g | n |
        | a | 1 |
        | b | 2 |

    Scenario: regr_count as a window function
      When query
        """
        SELECT g, regr_count(y, x) OVER (PARTITION BY g) AS n
        FROM VALUES ('a', 1, 2), ('a', 2, null), ('b', 3, 4) AS tab(g, y, x)
        ORDER BY g
        """
      Then query result collected ordered
        | g | n |
        | a | 1 |
        | a | 1 |
        | b | 1 |

    Scenario: regr_count over no rows in a correlated subquery is 0
      When query
        """
        SELECT o.k, (SELECT regr_count(t.y, t.x) FROM VALUES (1, 1, 2) AS t(k, y, x) WHERE t.k = o.k) AS n
        FROM VALUES (1), (2) AS o(k)
        ORDER BY o.k
        """
      Then query result collected ordered
        | k | n |
        | 1 | 1 |
        | 2 | 0 |

  Rule: Output schema

    @function(nullability)
    Scenario: regr_count is a non-nullable BIGINT
      When query
        """
        SELECT regr_count(y, x) AS n FROM VALUES (1, 2), (2, null) AS tab(y, x)
        """
      Then query schema
        """
        root
         |-- n: long (nullable = false)
        """
