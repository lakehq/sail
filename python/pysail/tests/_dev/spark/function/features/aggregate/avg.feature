# SPDX-License-Identifier: Apache-2.0

Feature: avg

  Rule: Decimal return type is bounded to Decimal(38, 38)

    Scenario Outline: avg and mean bound high-precision decimal return types (<case>)
      When query
        """
        SELECT
          avg(CAST(<v1> AS DECIMAL(<p>, <s>))) AS a,
          mean(CAST(<v2> AS DECIMAL(<p>, <s>))) AS m
        FROM VALUES (1), (2) AS t(id)
        """
      Then query schema
        """
        root
         |-- a: decimal(<rp>,<rs>) (nullable = true)
         |-- m: decimal(<rp>,<rs>) (nullable = true)
        """

      Examples:
        | case  | p  | s  | v1      | v2      | rp | rs |
        | 35_2  | 35 | 2  | 1.00    | 2.00    | 38 | 6  |
        | 38_2  | 38 | 2  | 1.00    | 2.00    | 38 | 6  |
        | 38_35 | 38 | 35 | 0.12345 | 0.23455 | 38 | 38 |
        | 38_38 | 38 | 38 | 0.10    | 0.20    | 38 | 38 |

    Scenario Outline: avg and mean compute bounded high-precision decimal values (<case>)
      When query
        """
        SELECT avg(v) AS a, mean(v) AS m
        FROM VALUES
          (CAST(<v1> AS DECIMAL(<p>, <s>))),
          (CAST(<v2> AS DECIMAL(<p>, <s>)))
          AS t(v)
        """
      Then query result
        | a        | m        |
        | <result> | <result> |

      Examples:
        | case  | p  | s  | v1   | v2   | result                                   |
        | 35_2  | 35 | 2  | 1.00 | 2.00 | 1.500000                                 |
        | 38_2  | 38 | 2  | 1.00 | 2.00 | 1.500000                                 |
        | 38_35 | 38 | 35 | 0.10 | 0.20 | 0.15000000000000000000000000000000000000 |
        | 38_38 | 38 | 38 | 0.10 | 0.20 | 0.15000000000000000000000000000000000000 |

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
