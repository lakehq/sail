# SPDX-License-Identifier: Apache-2.0

Feature: avg

  Rule: Decimal return type is bounded to Decimal(38, 38)

    Scenario Outline: avg and mean bound high-precision decimal return types and values (<case>)
      When query
        """
        SELECT avg(v) AS a, mean(v) AS m
        FROM VALUES
          (CAST(<v1> AS DECIMAL(<p>, <s>))),
          (CAST(<v2> AS DECIMAL(<p>, <s>)))
          AS t(v)
        """
      Then query schema
        """
        root
         |-- a: decimal(<rp>,<rs>) (nullable = true)
         |-- m: decimal(<rp>,<rs>) (nullable = true)
        """
      Then query result
        | a        | m        |
        | <result> | <result> |

      Examples:
        | case  | p  | s  | v1   | v2   | rp | rs | result                                   |
        | 35_2  | 35 | 2  | 1.00 | 2.00 | 38 | 6  | 1.500000                                 |
        | 38_2  | 38 | 2  | 1.00 | 2.00 | 38 | 6  | 1.500000                                 |
        | 38_35 | 38 | 35 | 0.10 | 0.20 | 38 | 38 | 0.15000000000000000000000000000000000000 |
        | 38_38 | 38 | 38 | 0.10 | 0.20 | 38 | 38 | 0.15000000000000000000000000000000000000 |

    Scenario: avg DISTINCT on DECIMAL(38, 2) keeps bounded DECIMAL(38, 6) schema and value
      When query
        """
        SELECT avg(DISTINCT v) AS a
        FROM VALUES
          (CAST(1.00 AS DECIMAL(38, 2))),
          (CAST(2.00 AS DECIMAL(38, 2))),
          (CAST(2.00 AS DECIMAL(38, 2))),
          (CAST(NULL AS DECIMAL(38, 2)))
          AS t(v)
        """
      Then query schema
        """
        root
         |-- a: decimal(38,6) (nullable = true)
        """
      Then query result
        | a        |
        | 1.500000 |

    Scenario: window avg over sum of high-precision decimals keeps bounded DECIMAL(38, 6) schema
      When query
        """
        SELECT
          k,
          avg(sum_v) OVER (PARTITION BY p) AS avg_sum
        FROM (
          SELECT p, k, sum(v) AS sum_v
          FROM VALUES
            ('p1', 'k1', CAST(1.00 AS DECIMAL(28, 2))),
            ('p1', 'k1', CAST(2.00 AS DECIMAL(28, 2))),
            ('p1', 'k2', CAST(5.00 AS DECIMAL(28, 2)))
            AS t(p, k, v)
          GROUP BY p, k
        ) s
        ORDER BY k
        """
      Then query schema
        """
        root
         |-- k: string (nullable = false)
         |-- avg_sum: decimal(38,6) (nullable = true)
        """
      Then query result ordered
        | k  | avg_sum  |
        | k1 | 4.000000 |
        | k2 | 4.000000 |

    Scenario: CASE WHEN with scalar avg subqueries on DECIMAL(38, 2) keeps bounded DECIMAL(38, 6) schema
      When query
        """
        SELECT
          CASE
            WHEN (SELECT count(*) FROM VALUES (1), (2) AS c(x)) > 1
              THEN (SELECT avg(v) FROM VALUES (CAST(1.00 AS DECIMAL(38, 2))), (CAST(3.00 AS DECIMAL(38, 2))) AS t1(v))
            ELSE (SELECT avg(v) FROM VALUES (CAST(10.00 AS DECIMAL(38, 2))), (CAST(20.00 AS DECIMAL(38, 2))) AS t2(v))
          END AS bucket
        """
      Then query schema
        """
        root
         |-- bucket: decimal(38,6) (nullable = true)
        """
      Then query result
        | bucket   |
        | 2.000000 |

    Scenario: sliding window avg retracts values, handles negative decimals, and yields NULL for empty frames
      When query
        """
        SELECT
          id,
          avg(v) OVER (
            ORDER BY id
            ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
          ) AS rolling_avg
        FROM VALUES
          (1, CAST(10.00 AS DECIMAL(38, 2))),
          (2, CAST(-4.00 AS DECIMAL(38, 2))),
          (3, CAST(NULL AS DECIMAL(38, 2))),
          (4, CAST(NULL AS DECIMAL(38, 2))),
          (5, CAST(-6.00 AS DECIMAL(38, 2))),
          (6, CAST(2.00 AS DECIMAL(38, 2)))
          AS t(id, v)
        ORDER BY id
        """
      Then query schema
        """
        root
         |-- id: integer (nullable = false)
         |-- rolling_avg: decimal(38,6) (nullable = true)
        """
      Then query result ordered
        | id | rolling_avg |
        | 1  | 10.000000   |
        | 2  | 3.000000    |
        | 3  | -4.000000   |
        | 4  | NULL        |
        | 5  | -6.000000   |
        | 6  | -2.000000   |

  Rule: Decimal avg uses Spark-compatible HALF_UP rounding

    Scenario Outline: avg rounds positive and negative ties away from zero (<case>)
      When query
        """
        SELECT avg(v) AS a
        FROM VALUES <values> AS t(v)
        """
      Then query result
        | a        |
        | <result> |

      Examples:
        | case          | values                                                                                                                | result                                    |
        | 38_38_pos_tie | (CAST('0.00000000000000000000000000000000000001' AS DECIMAL(38, 38))), (CAST('0.00000000000000000000000000000000000002' AS DECIMAL(38, 38)))   | 0.00000000000000000000000000000000000002  |
        | 38_38_neg_tie | (CAST('-0.00000000000000000000000000000000000001' AS DECIMAL(38, 38))), (CAST('-0.00000000000000000000000000000000000002' AS DECIMAL(38, 38))) | -0.00000000000000000000000000000000000002 |
        | 38_38_neg_0_5 | (CAST('0' AS DECIMAL(38, 38))), (CAST('-0.00000000000000000000000000000000000001' AS DECIMAL(38, 38)))                | -0.00000000000000000000000000000000000001 |
        | 10_0_pos      | (CAST(1 AS DECIMAL(10, 0))), (CAST(2 AS DECIMAL(10, 0))), (CAST(2 AS DECIMAL(10, 0)))                                 | 1.6667                                    |
        | 10_0_neg      | (CAST(-1 AS DECIMAL(10, 0))), (CAST(-2 AS DECIMAL(10, 0))), (CAST(-2 AS DECIMAL(10, 0)))                              | -1.6667                                   |

    Scenario: grouped avg uses HALF_UP rounding on positive and negative ties
      When query
        """
        SELECT g, avg(v) AS a
        FROM VALUES
          ('pos_tie', CAST('0.00000000000000000000000000000000000001' AS DECIMAL(38, 38))),
          ('pos_tie', CAST('0.00000000000000000000000000000000000002' AS DECIMAL(38, 38))),
          ('neg_tie', CAST('-0.00000000000000000000000000000000000001' AS DECIMAL(38, 38))),
          ('neg_tie', CAST('-0.00000000000000000000000000000000000002' AS DECIMAL(38, 38))),
          ('neg_half', CAST('0' AS DECIMAL(38, 38))),
          ('neg_half', CAST('-0.00000000000000000000000000000000000001' AS DECIMAL(38, 38)))
          AS t(g, v)
        GROUP BY g
        ORDER BY g
        """
      Then query result ordered
        | g        | a                                         |
        | neg_half | -0.00000000000000000000000000000000000001 |
        | neg_tie  | -0.00000000000000000000000000000000000002 |
        | pos_tie  | 0.00000000000000000000000000000000000002  |

    Scenario: avg DISTINCT uses HALF_UP rounding on positive and negative half-unit ties
      When query
        """
        SELECT g, avg(DISTINCT v) AS a
        FROM VALUES
          ('pos', CAST('0.00000000000000000000000000000000000001' AS DECIMAL(38, 38))),
          ('pos', CAST('0.00000000000000000000000000000000000002' AS DECIMAL(38, 38))),
          ('pos', CAST('0.00000000000000000000000000000000000002' AS DECIMAL(38, 38))),
          ('neg', CAST('0' AS DECIMAL(38, 38))),
          ('neg', CAST('-0.00000000000000000000000000000000000001' AS DECIMAL(38, 38))),
          ('neg', CAST('-0.00000000000000000000000000000000000001' AS DECIMAL(38, 38)))
          AS t(g, v)
        GROUP BY g
        ORDER BY g
        """
      Then query result ordered
        | g   | a                                         |
        | neg | -0.00000000000000000000000000000000000001 |
        | pos | 0.00000000000000000000000000000000000002  |

    Scenario: window avg uses HALF_UP rounding on positive and negative half-unit ties
      When query
        """
        SELECT
          id,
          avg(v) OVER (PARTITION BY g) AS w_avg
        FROM VALUES
          (1, 'pos', CAST('0.00000000000000000000000000000000000001' AS DECIMAL(38, 38))),
          (2, 'pos', CAST('0.00000000000000000000000000000000000002' AS DECIMAL(38, 38))),
          (3, 'neg', CAST('0' AS DECIMAL(38, 38))),
          (4, 'neg', CAST('-0.00000000000000000000000000000000000001' AS DECIMAL(38, 38)))
          AS t(id, g, v)
        ORDER BY id
        """
      Then query result ordered
        | id | w_avg                                     |
        | 1  | 0.00000000000000000000000000000000000002  |
        | 2  | 0.00000000000000000000000000000000000002  |
        | 3  | -0.00000000000000000000000000000000000001 |
        | 4  | -0.00000000000000000000000000000000000001 |
