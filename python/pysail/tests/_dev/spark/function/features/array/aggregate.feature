# SPDX-License-Identifier: Apache-2.0

@function(lambda)
Feature: aggregate higher-order function

  Rule: Array aggregation with lambda functions

    Scenario Outline: Lambda: <case>
      When query
        """
        SELECT aggregate(<args>) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                                                              | args                                                                 | result |
        | aggregate sums integer array with identity finish                 | array(1, 2, 3), 0, (acc, x) -> acc + x                               | 6      |
        | aggregate applies explicit finish lambda                          | array(1, 2, 3), 0, (acc, x) -> acc + x, acc -> acc * 10              | 60     |
        | aggregate applies finish to initial value for empty array         | CAST(array() AS ARRAY<INT>), 0, (acc, x) -> acc + x, acc -> acc * 10 | 0      |
        | aggregate returns NULL for NULL array                             | CAST(NULL AS ARRAY<INT>), 0, (acc, x) -> acc + x, acc -> acc * 10    | NULL   |
        | aggregate handles NULL elements through merge lambda              | array(1, NULL, 3), 0, (acc, x) -> acc + coalesce(x, 0)               | 4      |
        | aggregate merge can reference the element without the accumulator | array(1, 2, 3), 0, (acc, x) -> x                                     | 3      |

    Scenario Outline: reduce: <case>
      When query
        """
        SELECT reduce(<args>) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                                                           | args                                                              | result |
        | reduce is an alias for aggregate                               | array(1, 2, 3), 0, (acc, x) -> acc + x                            | 6      |
        | reduce applies an explicit finish lambda                       | array(1, 2, 3), 0, (acc, x) -> acc + x, acc -> acc * 10           | 60     |
        | reduce merge can reference the element without the accumulator | array(1, 2, 3), 0, (acc, x) -> x                                  | 3      |
        | reduce returns NULL for NULL array                             | CAST(NULL AS ARRAY<INT>), 0, (acc, x) -> acc + x, acc -> acc * 10 | NULL   |

    Scenario: aggregate computes average with struct accumulator
      When query
        """
        SELECT aggregate(
          array(1, 2, 3, 4),
          named_struct('sum', 0, 'cnt', 0),
          (acc, x) -> named_struct('sum', acc.sum + x, 'cnt', acc.cnt + 1),
          acc -> acc.sum / acc.cnt
        ) AS avg
        """
      Then query result
        | avg |
        | 2.5 |

    Scenario: aggregate can capture outer columns per row
      When query
        """
        SELECT aggregate(arr, base, (acc, x) -> acc + x) AS result
        FROM VALUES
          (array(1, 2), 10),
          (array(3), 20)
        AS t(arr, base)
        """
      Then query result
        | result |
        | 13     |
        | 23     |

    Scenario: aggregate supports struct accumulator and finish conversion
      When query
        """
        SELECT aggregate(
          array(
            CAST(20.0 AS DOUBLE),
            CAST(4.0 AS DOUBLE),
            CAST(2.0 AS DOUBLE),
            CAST(6.0 AS DOUBLE),
            CAST(10.0 AS DOUBLE)
          ),
          named_struct('count', 0, 'sum', CAST(0.0 AS DOUBLE)),
          (acc, x) -> named_struct('count', acc.count + 1, 'sum', acc.sum + x),
          acc -> acc.sum / acc.count
        ) AS result
        """
      Then query result
        | result |
        | 8.4    |

    Scenario: aggregate merge references the element and a captured column
      When query
        """
        SELECT aggregate(arr, 0, (acc, x) -> x + base) AS result
        FROM VALUES
          (array(1, 2), 10),
          (array(3), 20)
        AS t(arr, base)
        """
      Then query result
        | result |
        | 12     |
        | 23     |

  Rule: Float extremes and all-NULL elements propagate through the fold

    Scenario Outline: aggregate <case>
      When query
        """
        SELECT aggregate(<arr>, <init>, (acc, x) -> <merge>) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                                                           | arr                                                                                 | init                | merge                | result    |
        | propagates positive infinity                                   | array(CAST('Infinity' AS DOUBLE), 1.0)                                              | CAST(0.0 AS DOUBLE) | acc + x              | Infinity  |
        | propagates negative infinity                                   | array(CAST('-Infinity' AS DOUBLE), 1.0)                                             | CAST(0.0 AS DOUBLE) | acc + x              | -Infinity |
        | propagates NaN                                                 | array(CAST('NaN' AS DOUBLE), 1.0)                                                   | CAST(0.0 AS DOUBLE) | acc + x              | NaN       |
        | of positive and negative infinity is NaN                       | array(CAST('Infinity' AS DOUBLE), CAST('-Infinity' AS DOUBLE))                      | CAST(0.0 AS DOUBLE) | acc + x              | NaN       |
        | over an all-NULL-element array propagates NULL                 | CAST(array(NULL, NULL) AS ARRAY<INT>)                                               | 0                   | acc + x              | NULL      |
        | mixing normal, NULL, infinity and NaN propagates NULL          | array(1.0, CAST(NULL AS DOUBLE), CAST('Infinity' AS DOUBLE), CAST('NaN' AS DOUBLE)) | CAST(0.0 AS DOUBLE) | acc + x              | NULL      |
        | mixing normal, NULL, infinity and NaN with coalesce yields NaN | array(1.0, CAST(NULL AS DOUBLE), CAST('Infinity' AS DOUBLE), CAST('NaN' AS DOUBLE)) | CAST(0.0 AS DOUBLE) | acc + coalesce(x, 0) | NaN       |
        | mixing normal, infinity and NaN yields NaN                     | array(1.0, CAST('Infinity' AS DOUBLE), CAST('NaN' AS DOUBLE))                       | CAST(0.0 AS DOUBLE) | acc + x              | NaN       |
        | mixing normal, NULL and infinity with coalesce yields infinity | array(1.0, CAST(NULL AS DOUBLE), CAST('Infinity' AS DOUBLE))                        | CAST(0.0 AS DOUBLE) | acc + coalesce(x, 0) | Infinity  |

  Rule: ANSI arithmetic inside the merge lambda

    @sail-bug
    Scenario: integer overflow inside merge errors under ANSI on
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT aggregate(array(2000000000, 2000000000), 0, (acc, x) -> acc + x) AS result
        """
      Then query error .*

    Scenario: integer overflow inside merge wraps under ANSI off
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT aggregate(array(2000000000, 2000000000), 0, (acc, x) -> acc + x) AS result
        """
      Then query result
        | result     |
        | -294967296 |

  Rule: Lambda arity is validated against Spark

    Scenario Outline: <fn> rejects <case>
      When query
        """
        SELECT <fn>(array(1, 2, 3), 0, <lambdas>) AS result
        """
      Then query error (?i)lambda function

      Examples:
        | fn        | case                                        | lambdas                          |
        | aggregate | a merge lambda with fewer than 2 parameters | x -> x                           |
        | aggregate | a merge lambda with more than 2 parameters  | (a, b, c) -> a                   |
        | aggregate | a finish lambda with more than 1 parameter  | (acc, x) -> acc + x, (a, b) -> a |

    Scenario: reduce rejects a merge lambda with fewer than 2 parameters
      When query
        """
        SELECT reduce(array(1, 2, 3), 0, acc -> acc + 1) AS result
        """
      Then query error (?i)lambda function

  Rule: Accumulator and merge nested nullabilities align cleanly

    Scenario Outline: aggregate aligns nested types for <case>
      When query
        """
        SELECT aggregate(<args>) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                                                  | args                                                                                                                     | result             |
        | map nullable zero with non-null map_zip_with merge    | array(map('a', 1L), map('a', 2L, 'b', 3L)), CAST(map() AS MAP<STRING, BIGINT>), (acc, x) -> map_zip_with(acc, x, (k, v1, v2) -> coalesce(v1, 0L) + coalesce(v2, 0L)) | {a -> 3, b -> 3}   |
        | map non-null zero with nullable merge                 | array(1, CAST(NULL AS INT)), map('a', 0), (acc, x) -> map('a', x)                                                        | {a -> NULL}        |
        | map non-null zero with nullable merge and finish      | array(1, CAST(NULL AS INT)), map('a', 0), (acc, x) -> map('a', x), acc -> acc['a']                                       | NULL               |
        | array nullable zero with non-null merge               | array(array(1), array(2)), CAST(array() AS ARRAY<INT>), (acc, x) -> array(1, 2)                                          | [1, 2]             |
        | array non-null zero with nullable merge               | array(1, CAST(NULL AS INT)), array(0), (acc, x) -> array(x)                                                              | [NULL]             |
        | nested array of map nullable zero with non-null merge | array(1, 2), CAST(array() AS ARRAY<MAP<STRING, BIGINT>>), (acc, x) -> array(map('k', CAST(x AS BIGINT)))                 | [{k -> 2}]         |
        | nested map of array nullable zero with non-null merge | array(1, 2), CAST(map() AS MAP<STRING, ARRAY<INT>>), (acc, x) -> map('k', array(1))                                      | {k -> [1]}         |
        | struct nullable zero with non-null merge              | array(1, 2), CAST(named_struct('a', 0) AS STRUCT<a: INT>), (acc, x) -> named_struct('a', coalesce(x, 0))                 | {2}                |
        | struct non-null zero with nullable merge              | array(1, CAST(NULL AS INT)), named_struct('a', 0), (acc, x) -> named_struct('a', x)                                      | {NULL}             |
        | struct finish coalesce on widened nullable field      | array(1, CAST(NULL AS INT)), named_struct('a', 0), (acc, x) -> named_struct('a', x), acc -> coalesce(acc.a, -1)          | -1                 |
        | struct finish IS NULL on widened nullable field       | array(1, CAST(NULL AS INT)), named_struct('a', 0), (acc, x) -> named_struct('a', x), acc -> acc.a IS NULL                | true               |
        | struct positional distinct field names                | array(1, 2), named_struct('a', 0, 'b', 1), (acc, x) -> named_struct('c', acc.a + x, 'd', acc.b + 1)                      | {3, 3}             |
        | struct positional swapped field names                 | array(1, 2), named_struct('a', 0, 'b', 1), (acc, x) -> named_struct('b', acc.a + x, 'a', acc.b + 1)                      | {3, 3}             |
        | nested struct of struct non-null zero with nullable   | array(1, CAST(NULL AS INT)), named_struct('s', named_struct('a', 0)), (acc, x) -> named_struct('s', named_struct('a', x)) | {{NULL}}           |
        | map with struct key widened nested field              | array(1, CAST(NULL AS INT)), map(named_struct('k', 0), 1), (acc, x) -> map(named_struct('k', x), 2)                      | {{NULL} -> 2}      |
        | element-first map nullable zero with non-null merge   | array(1, 2), CAST(map() AS MAP<STRING, INT>), (acc, x) -> map('k', 99)                                                   | {k -> 99}          |
        | element-first map non-null zero with nullable merge   | array(1, CAST(NULL AS INT)), map('k', 0), (acc, x) -> map('k', x)                                                        | {k -> NULL}        |

    Scenario: reduce aligns map and struct nullability differences
      When query
        """
        SELECT reduce(
          array(map('a', 1L), map('a', 2L, 'b', 3L)),
          CAST(map() AS MAP<STRING, BIGINT>),
          (acc, x) -> map_zip_with(acc, x, (k, v1, v2) -> coalesce(v1, 0L) + coalesce(v2, 0L))
        ) AS result
        """
      Then query result
        | result           |
        | {a -> 3, b -> 3} |

    Scenario: aggregate handles mixed empty, NULL, and non-empty map arrays
      When query
        """
        SELECT
          id,
          aggregate(
            arr,
            CAST(map() AS MAP<STRING, BIGINT>),
            (acc, x) -> map_zip_with(acc, x, (k, v1, v2) -> coalesce(v1, 0L) + coalesce(v2, 0L))
          ) AS result
        FROM VALUES
          (1, array(map('a', 1L), map('a', 2L, 'b', 3L))),
          (2, CAST(array() AS ARRAY<MAP<STRING, BIGINT>>)),
          (3, CAST(NULL AS ARRAY<MAP<STRING, BIGINT>>)),
          (4, array(map('c', 5L)))
        AS t(id, arr)
        ORDER BY id
        """
      Then query result ordered
        | id | result           |
        | 1  | {a -> 3, b -> 3} |
        | 2  | {}               |
        | 3  | NULL             |
        | 4  | {c -> 5}         |

    Scenario: aggregate handles finish returning non-nullable struct across partial NULL arrays
      When query
        """
        SELECT
          id,
          aggregate(
            arr,
            named_struct('a', 0),
            (acc, x) -> named_struct('a', x),
            acc -> named_struct('v', coalesce(acc.a, -1))
          ) AS result
        FROM VALUES
          (1, CAST(NULL AS ARRAY<INT>)),
          (2, array(CAST(NULL AS INT))),
          (3, array(5))
        AS t(id, arr)
        ORDER BY id
        """
      Then query result ordered
        | id | result |
        | 1  | NULL   |
        | 2  | {-1}   |
        | 3  | {5}    |

    Scenario: aggregate handles nested aggregate inside transform and aggregate
      When query
        """
        SELECT
          transform(
            array(array(1), array(2, CAST(NULL AS INT))),
            inner -> aggregate(inner, map('a', 0), (acc, x) -> map('a', x))
          ) AS transformed,
          aggregate(
            array(array(map('a', 1L)), array(map('b', 2L), map('a', 3L))),
            CAST(map() AS MAP<STRING, BIGINT>),
            (outer_acc, inner) -> aggregate(
              inner,
              outer_acc,
              (acc, m) -> map_zip_with(acc, m, (k, v1, v2) -> coalesce(v1, 0L) + coalesce(v2, 0L))
            )
          ) AS aggregated
        """
      Then query result
        | transformed                  | aggregated       |
        | [{a -> 1}, {a -> NULL}]      | {a -> 4, b -> 2} |

    Scenario: aggregate captures outer map column across NULL array rows
      When query
        """
        SELECT
          id,
          aggregate(
            arr,
            base,
            (acc, x) -> map_zip_with(acc, x, (k, v1, v2) -> coalesce(v1, 0L) + coalesce(v2, 0L))
          ) AS result
        FROM VALUES
          (1, array(map('a', 1L)), map('b', 2L)),
          (2, CAST(NULL AS ARRAY<MAP<STRING, BIGINT>>), map('c', 3L))
        AS t(id, arr, base)
        ORDER BY id
        """
      Then query result ordered
        | id | result           |
        | 1  | {b -> 2, a -> 1} |
        | 2  | NULL             |
