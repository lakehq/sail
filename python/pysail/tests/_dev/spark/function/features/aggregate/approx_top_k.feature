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

    Scenario: approx_top_k counts 0.0 and -0.0 as different items
      When query
        """
        SELECT
          CAST(approx_top_k(col, 2)[0].item AS STRING) AS first_item,
          approx_top_k(col, 2)[0].count AS first_count,
          CAST(approx_top_k(col, 2)[1].item AS STRING) AS second_item,
          approx_top_k(col, 2)[1].count AS second_count
        FROM VALUES (CAST('0.0' AS DOUBLE)), (CAST('-0.0' AS DOUBLE)), (CAST('0.0' AS DOUBLE)) AS tab(col)
        """
      Then query result
        | first_item | first_count | second_item | second_count |
        | 0.0        | 2           | -0.0        | 1            |

    Scenario: approx_top_k counts all NaN values as one item
      When query
        """
        SELECT
          CAST(approx_top_k(col, 1)[0].item AS STRING) AS item,
          approx_top_k(col, 1)[0].count AS count
        FROM VALUES (CAST('NaN' AS DOUBLE)), (CAST('NaN' AS DOUBLE)), (1.0D) AS tab(col)
        """
      Then query result
        | item | count |
        | NaN  | 2     |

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
      Then query error (?i)APPROX_TOP_K_SKETCH_SIZE_NOT_MATCH

    Scenario: approx_top_k_combine without maxItemsTracked requires equal sizes for empty sketches
      When query
        """
        SELECT approx_top_k_combine(sketch)
        FROM (
          SELECT approx_top_k_accumulate(col, 20) AS sketch FROM VALUES (1) AS tab(col) WHERE false
          UNION ALL
          SELECT approx_top_k_accumulate(col, 30) AS sketch FROM VALUES (1) AS tab(col) WHERE false
        ) AS sketches
        """
      Then query error (?i)APPROX_TOP_K_SKETCH_SIZE_NOT_MATCH

    Scenario: approx_top_k_combine with maxItemsTracked accepts sketches of different sizes
      When query
        """
        SELECT
          approx_top_k_estimate(approx_top_k_combine(sketch, 40), 1)[0].item AS item,
          approx_top_k_estimate(approx_top_k_combine(sketch, 40), 1)[0].count AS count
        FROM (
          SELECT approx_top_k_accumulate(col, 20) AS sketch FROM VALUES (1), (2) AS tab(col)
          UNION ALL
          SELECT approx_top_k_accumulate(col, 30) AS sketch FROM VALUES (2) AS tab(col)
        ) AS sketches
        """
      Then query result
        | item | count |
        | 2    | 2     |

    Scenario: approx_top_k_combine keeps the items of both sketches when maxItemsTracked is omitted
      When query
        """
        SELECT size(approx_top_k_estimate(approx_top_k_combine(sketch), 6)) AS size
        FROM (
          SELECT approx_top_k_accumulate(col, 6) AS sketch
          FROM VALUES (1), (2), (3), (4), (5), (6) AS tab(col)
          UNION ALL
          SELECT approx_top_k_accumulate(col, 6) AS sketch
          FROM VALUES (7), (8), (9), (10), (11), (12) AS tab(col)
        ) AS sketches
        """
      Then query result
        | size |
        | 6    |

    Scenario Outline: approx_top_k_combine of no sketches is an empty sketch with <case> maxItemsTracked
      When query
        """
        SELECT
          approx_top_k_combine(sketch<size>) IS NULL AS is_null,
          size(approx_top_k_estimate(approx_top_k_combine(sketch<size>), 1)) AS size
        FROM (
          SELECT approx_top_k_accumulate(col, 6) AS sketch FROM VALUES (1) AS tab(col)
        ) AS sketches
        WHERE false
        """
      Then query result
        | is_null | size |
        | false   | 0    |

      Examples:
        | case     | size  |
        | omitted  |       |
        | explicit | , 100 |

    Scenario Outline: approx_top_k_combine rejects sketches of different item types <left> and <right>
      When query
        """
        SELECT approx_top_k_combine(sketch)
        FROM (
          SELECT approx_top_k_accumulate(CAST(col AS <left>)) AS sketch FROM VALUES (1) AS tab(col)
          UNION ALL
          SELECT approx_top_k_accumulate(CAST(col AS <right>)) AS sketch FROM VALUES (2) AS tab(col)
        ) AS sketches
        """
      Then query error (?i)APPROX_TOP_K_SKETCH_TYPE_NOT_MATCH

      Examples:
        | left | right  |
        | int  | bigint |
        | int  | double |

    # Spark declares the result non-nullable here; Sail declares it nullable because a correlated
    # subquery without a matching row yields NULL and Sail cannot make the field nullable only then.
    @sail-only
    Scenario: approx_top_k_combine names the column with the default maxItemsTracked
      When query
        """
        SELECT approx_top_k_combine(sketch)
        FROM (SELECT approx_top_k_accumulate(col) AS sketch FROM VALUES (1) AS tab(col)) AS sketches
        """
      Then query schema
        """
        root
         |-- approx_top_k_combine(sketch, -1): struct (nullable = true)
         |    |-- sketch: binary (nullable = false)
         |    |-- maxItemsTracked: integer (nullable = false)
         |    |-- itemDataType: integer (nullable = true)
         |    |-- itemDataTypeDDL: string (nullable = false)
        """

    Scenario Outline: the state of approx_top_k_accumulate declares the item type <type>
      When query
        """
        SELECT approx_top_k_accumulate(col).itemDataTypeDDL AS ddl
        FROM VALUES (<value>) AS tab(col)
        """
      Then query result
        | ddl   |
        | <ddl> |

      Examples:
        | type    | value                    | ddl                         |
        | int     | 1                        | item INT NOT NULL           |
        | bigint  | 1L                       | item BIGINT NOT NULL        |
        | double  | 1.5D                     | item DOUBLE NOT NULL        |
        | decimal | CAST(1.50 AS DECIMAL(3, 2)) | item DECIMAL(3,2) NOT NULL |
        | date    | DATE '2024-01-01'        | item DATE NOT NULL          |
        | boolean | true                     | item BOOLEAN NOT NULL       |
        | string  | 'a'                      | item string not null        |

    Scenario: approx_top_k_accumulate is NULL for a correlated row without input
      When query
        """
        SELECT a, (
          SELECT approx_top_k_accumulate(b, 20) FROM VALUES (1) AS inner_tab(b) WHERE inner_tab.b = outer_tab.a
        ) IS NULL AS is_null
        FROM VALUES (1), (2) AS outer_tab(a)
        ORDER BY a
        """
      Then query result ordered
        | a | is_null |
        | 1 | false   |
        | 2 | true    |

    Scenario: approx_top_k is NULL for a correlated row without input
      When query
        """
        SELECT a, (
          SELECT approx_top_k(b, 2)[0].item FROM VALUES (1) AS inner_tab(b) WHERE inner_tab.b = outer_tab.a
        ) AS item
        FROM VALUES (1), (2) AS outer_tab(a)
        ORDER BY a
        """
      Then query result ordered
        | a | item |
        | 1 | 1    |
        | 2 | NULL |

  Rule: invalid arguments are rejected

    Scenario Outline: approx_top_k rejects <case>
      When query
        """
        SELECT approx_top_k(col, <args>) FROM VALUES (1) AS tab(col)
        """
      Then query error (?i)<message>

      Examples:
        | case                            | args       | message                                   |
        | a non-positive k                | 0          | APPROX_TOP_K_NON_POSITIVE_ARG             |
        | a non-positive maxItemsTracked  | 1, 0       | APPROX_TOP_K_NON_POSITIVE_ARG             |
        | maxItemsTracked less than k     | 10, 5      | APPROX_TOP_K_MAX_ITEMS_TRACKED_LESS_THAN_K |
        | maxItemsTracked above the limit | 1, 1000001 | APPROX_TOP_K_MAX_ITEMS_TRACKED_EXCEEDS_LIMIT |

    Scenario: approx_top_k_estimate rejects a k that is larger than maxItemsTracked
      When query
        """
        SELECT approx_top_k_estimate(approx_top_k_accumulate(col, 20), 30)
        FROM VALUES (1) AS tab(col)
        """
      Then query error (?i)APPROX_TOP_K_MAX_ITEMS_TRACKED_LESS_THAN_K

    Scenario: approx_top_k_estimate rejects a non-positive k
      When query
        """
        SELECT approx_top_k_estimate(approx_top_k_accumulate(col), 0)
        FROM VALUES (1) AS tab(col)
        """
      Then query error (?i)APPROX_TOP_K_NON_POSITIVE_ARG

    Scenario: approx_top_k rejects unsupported input types
      When query
        """
        SELECT approx_top_k(col) FROM VALUES (X'01') AS tab(col)
        """
      Then query error (?i)not support

  Rule: DISTINCT is not supported yet

    # TODO: Spark deduplicates the input of `approx_top_k(DISTINCT ...)`. Sail rejects `DISTINCT`
    # because the accumulators cannot deduplicate values across partitions.
    @sail-bug
    Scenario: approx_top_k deduplicates the input of DISTINCT
      When query
        """
        SELECT approx_top_k(DISTINCT col, 1)[0].count AS count
        FROM VALUES (7), (7), (8) AS tab(col)
        """
      Then query result
        | count |
        | 1     |
