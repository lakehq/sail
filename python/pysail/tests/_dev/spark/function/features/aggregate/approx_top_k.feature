# SPDX-License-Identifier: Apache-2.0

@spark-4.1
@function(sketch)
Feature: approx_top_k functions

  Rule: approx_top_k returns the most frequent items with their counts

    Scenario: approx_top_k returns the k most frequent integers in descending order
      When query
        """
        SELECT
          approx_top_k(col, 2)[0].item AS first_item,
          approx_top_k(col, 2)[0].count AS first_count,
          approx_top_k(col, 2)[1].item AS second_item,
          approx_top_k(col, 2)[1].count AS second_count,
          size(approx_top_k(col, 2)) AS size
        FROM VALUES (1), (2), (2), (3), (3), (3), (4) AS tab(col)
        """
      Then query result
        | first_item | first_count | second_item | second_count | size |
        | 3          | 3           | 2           | 2            | 2    |

    Scenario: approx_top_k returns at most 5 items by default
      When query
        """
        SELECT size(approx_top_k(col)) AS size
        FROM VALUES (1), (2), (3), (4), (5), (6), (7) AS tab(col)
        """
      Then query result
        | size |
        | 5    |

    Scenario: approx_top_k counts strings
      When query
        """
        SELECT
          approx_top_k(col, 1)[0].item AS item,
          approx_top_k(col, 1)[0].count AS count
        FROM VALUES ('a'), ('b'), ('c'), ('c'), ('c'), ('c'), ('d'), ('d') AS tab(col)
        """
      Then query result
        | item | count |
        | c    | 4     |

    Scenario: approx_top_k counts nulls as an item
      When query
        """
        SELECT
          approx_top_k(col, 2)[0].item IS NULL AS first_is_null,
          approx_top_k(col, 2)[0].count AS first_count,
          approx_top_k(col, 2)[1].item AS second_item,
          approx_top_k(col, 2)[1].count AS second_count
        FROM VALUES (1), (1), (CAST(NULL AS INT)), (CAST(NULL AS INT)), (CAST(NULL AS INT)) AS tab(col)
        """
      Then query result
        | first_is_null | first_count | second_item | second_count |
        | true          | 3           | 1           | 2            |

    Scenario: approx_top_k of an empty group is an empty array
      When query
        """
        SELECT size(approx_top_k(col)) AS size
        FROM VALUES (1) AS tab(col)
        WHERE col > 1
        """
      Then query result
        | size |
        | 0    |

    Scenario Outline: approx_top_k preserves the item type <type>
      When query
        """
        SELECT approx_top_k(CAST(col AS <type>), 1)[0].item AS item
        FROM VALUES (1), (1), (2) AS tab(col)
        """
      Then query result
        | item   |
        | <item> |

      Examples:
        | type     | item |
        | tinyint  | 1    |
        | smallint | 1    |
        | int      | 1    |
        | bigint   | 1    |
        | float    | 1.0  |
        | double   | 1.0  |

    Scenario Outline: approx_top_k preserves the non-numeric item type <type>
      When query
        """
        SELECT approx_top_k(col, 1)[0].item AS item
        FROM VALUES (<value>), (<value>), (<other>) AS tab(col)
        """
      Then query result
        | item   |
        | <item> |
      Then query column types
        | column | type   |
        | item   | <type> |

      Examples:
        | value                          | other                          | item                | type          |
        | true                           | false                          | true                | boolean       |
        | DATE '2024-01-01'              | DATE '2024-01-02'              | 2024-01-01          | date          |
        | TIMESTAMP '2024-01-01 00:00:00' | TIMESTAMP '2024-01-02 00:00:00' | 2024-01-01 00:00:00 | timestamp     |
        | CAST(1.50 AS DECIMAL(10, 2))   | CAST(2.50 AS DECIMAL(10, 2))   | 1.50                | decimal(10,2) |
        | 'a'                            | 'b'                            | a                   | string        |

    Scenario: approx_top_k groups by key
      When query
        """
        SELECT key, approx_top_k(col, 1)[0].item AS item
        FROM VALUES ('x', 1), ('x', 1), ('x', 2), ('y', 3), ('y', 4), ('y', 4) AS tab(key, col)
        GROUP BY key
        ORDER BY key
        """
      Then query result ordered
        | key | item |
        | x   | 1    |
        | y   | 4    |

  Rule: accumulate, combine and estimate split the computation

    Scenario: approx_top_k_estimate reads a sketch built by approx_top_k_accumulate
      When query
        """
        SELECT
          approx_top_k_estimate(approx_top_k_accumulate(col), 1)[0].item AS item,
          approx_top_k_estimate(approx_top_k_accumulate(col), 1)[0].count AS count
        FROM VALUES (1), (2), (2), (2), (3) AS tab(col)
        """
      Then query result
        | item | count |
        | 2    | 3     |

    Scenario: approx_top_k_combine merges sketches
      When query
        """
        SELECT
          approx_top_k_estimate(approx_top_k_combine(sketch, 100), 1)[0].item AS item,
          approx_top_k_estimate(approx_top_k_combine(sketch, 100), 1)[0].count AS count
        FROM (
          SELECT approx_top_k_accumulate(col) AS sketch FROM VALUES (1), (1), (2) AS tab(col)
          UNION ALL
          SELECT approx_top_k_accumulate(col) AS sketch FROM VALUES (2), (2), (3) AS tab(col)
        ) AS sketches
        """
      Then query result
        | item | count |
        | 2    | 3     |

    Scenario: approx_top_k_combine without maxItemsTracked requires equal sketch sizes
      When query
        """
        SELECT approx_top_k_combine(sketch)
        FROM (
          SELECT approx_top_k_accumulate(col, 10) AS sketch FROM VALUES (1) AS tab(col)
          UNION ALL
          SELECT approx_top_k_accumulate(col, 20) AS sketch FROM VALUES (1) AS tab(col)
        ) AS sketches
        """
      Then query error (?i)maxItemsTracked|SKETCH_SIZE_NOT_MATCH

  Rule: invalid arguments are rejected

    Scenario Outline: approx_top_k rejects <case>
      When query
        """
        SELECT approx_top_k(col, <args>) FROM VALUES (1) AS tab(col)
        """
      Then query error (?i)<message>

      Examples:
        | case                            | args       | message         |
        | a non-positive k                | 0          | k must be\|NON_POSITIVE_ARG |
        | maxItemsTracked less than k     | 10, 5      | maxItemsTracked |
        | maxItemsTracked above the limit | 1, 1000001 | maxItemsTracked |

    Scenario: approx_top_k rejects unsupported input types
      When query
        """
        SELECT approx_top_k(col) FROM VALUES (X'01') AS tab(col)
        """
      Then query error (?i)not support
