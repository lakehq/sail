# SPDX-License-Identifier: Apache-2.0

Feature: Common types for SQL comparisons

  Scenario: Comparison coercion keeps the integral range of a full-precision decimal
    When query
      """
      SELECT id, d = 0.005 AS eq, d > 0.005 AS gt, d BETWEEN -0.005 AND 0.005 AS within_bounds
      FROM (
        SELECT id, CAST(v AS DECIMAL(38,2)) AS d FROM VALUES
          (1, '999999999999999999999999999999999999.99'), (2, '0.01'), (3, '-0.01'), (4, NULL)
          AS t(id, v)
      )
      ORDER BY id
      """
    Then query result collected ordered
      | id | eq    | gt    | within_bounds |
      | 1  | false | true  | false         |
      | 2  | true  | false | true          |
      | 3  | false | false | true          |
      | 4  | NULL  | NULL  | NULL          |

  Scenario: Comparison coercion uses the minimum precision of an integer literal in binary predicates
    When query
      """
      SELECT d = 0 AS eq, 0 < d AS gt, d IN (0, 1) AS in_list
      FROM (
        SELECT CAST('0.00000000000000000000000000000000000005' AS DECIMAL(38,38)) AS d
      )
      """
    Then query result collected
      | eq    | gt   | in_list |
      | false | true | true    |

  Scenario: Comparison coercion preserves floating-point precision when matching decimal keys
    When query
      """
      SELECT a.id AS id FROM
        (SELECT id, CAST(id / 10 AS FLOAT) AS x FROM range(10)) a
        JOIN (SELECT CAST(id / 10 AS DECIMAL(6,1)) AS y FROM range(10)) b ON a.x = b.y
      ORDER BY a.id
      """
    Then query result collected ordered
      | id |
      | 0  |
      | 5  |
    When query
      """
      SELECT 0.1F IN (0.1, 0.2) AS in_list, 1E-16D > 0.0 AS tiny,
        DOUBLE('NaN') > 1.0 AS nan_gt, DOUBLE('Infinity') > 1.0 AS inf_gt
      """
    Then query result collected
      | in_list | tiny | nan_gt | inf_gt |
      | false   | true | true   | true   |

  Scenario Outline: Comparison coercion interprets dates at local midnight
    Given config spark.sql.session.timeZone = <zone>
    When query
      """
      SELECT d = t AS eq, t BETWEEN d AND d AS within_bounds, t IN (d, NULL) AS in_list,
        array(d) = array(t) AS nested
      FROM VALUES (DATE '2024-01-02', TIMESTAMP '2024-01-02 00:00:00') AS v(d, t)
      """
    Then query result collected
      | eq   | within_bounds | in_list | nested |
      | true | true          | true    | true   |

    Examples:
      | zone                |
      | America/Los_Angeles |
      | Asia/Shanghai       |

  Scenario: Comparison coercion preserves the timestamp range for dates
    Given config spark.sql.session.timeZone = UTC
    When query
      """
      SELECT DATE '1500-01-01' = TIMESTAMP '1500-01-01 00:00:00' AS early,
        TIMESTAMP_NTZ '2500-01-01 00:00:00' = DATE '2500-01-01' AS late
      """
    Then query result collected
      | early | late |
      | true  | true |

  Scenario Outline: Comparison coercion distinguishes numeric string predicates from IN
    Given config spark.sql.ansi.enabled = <ansi>
    When query
      """
      SELECT '1.24' = 1.2 AS rounded, '0.0001' > 0.0 AS positive, '1D' = 1D AS suffixed,
        '128' = CAST(127 AS TINYINT) AS too_big, 't' = TRUE AS flag,
        '01' IN (1, 2) AS in_list, '01' IN (SELECT 1) AS in_query
      """
    Then query result collected
      | rounded | positive | suffixed | too_big | flag | in_list | in_query |
      | false   | true     | true     | <big>   | true | <in>    | <in>     |

    Examples:
      | ansi  | big   | in    |
      | true  | false | true  |
      | false | NULL  | false |
