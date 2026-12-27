# SPDX-License-Identifier: Apache-2.0

Feature: Short-circuit evaluation in window functions and filtered aggregates
  Validates short-circuit evaluation for multi-partition top-k ranking windows,
  aggregate windows, filtered aggregates, and co-located windows with volatile
  arguments under ANSI and non-ANSI modes.

  Rule: Multi-partition ranking top-k windows preserve short-circuit predicates

    Scenario Outline: Multi-partition row_number top-k with short-circuit PARTITION BY and ORDER BY on valid rows under ANSI <ansi>
      Given config spark.sql.ansi.enabled = <ansi>
      When query
        """
        SELECT id, x, y, rn
        FROM (
          SELECT
            id,
            x,
            y,
            row_number() OVER (
              PARTITION BY (x != 0 AND 1 / x > 0)
              ORDER BY (y != 0 AND 1 / y > 0), id
            ) AS rn
          FROM (
            SELECT id, 2 AS x, CAST(2 + (id % 3) AS INT) AS y
            FROM range(1, 9, 1, 4)
          )
        )
        WHERE rn <= 2
        ORDER BY id
        """
      Then query result ordered
        | id | x | y | rn |
        | 1  | 2 | 3 | 1  |
        | 2  | 2 | 4 | 2  |

      Examples:
        | ansi  |
        | true  |
        | false |

    Scenario: Multi-partition row_number top-k short-circuits zero divisors in PARTITION BY and ORDER BY under ANSI mode
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT id, x, y, rn
        FROM (
          SELECT
            id,
            x,
            y,
            row_number() OVER (
              PARTITION BY (x != 0 AND 1 / x > 0)
              ORDER BY (y != 0 AND 1 / y > 0), id
            ) AS rn
          FROM (
            SELECT
              id,
              CASE WHEN id <= 4 THEN 0 ELSE 2 END AS x,
              CASE WHEN id IN (1, 5, 6) THEN 0 ELSE 2 END AS y
            FROM range(1, 9, 1, 4)
          )
        )
        WHERE rn <= 2
        ORDER BY id
        """
      Then query result ordered
        | id | x | y | rn |
        | 1  | 0 | 0 | 1  |
        | 2  | 0 | 2 | 2  |
        | 5  | 2 | 0 | 1  |
        | 6  | 2 | 0 | 2  |

    Scenario: Multi-partition rank top-k short-circuits zero divisors in PARTITION BY and ORDER BY under ANSI mode
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT id, x, y, rk
        FROM (
          SELECT
            id,
            x,
            y,
            rank() OVER (
              PARTITION BY (x != 0 AND 1 / x > 0)
              ORDER BY (y != 0 AND 1 / y > 0)
            ) AS rk
          FROM (
            SELECT
              id,
              CASE WHEN id <= 4 THEN 0 ELSE 2 END AS x,
              CASE WHEN id IN (1, 5, 6) THEN 0 ELSE 2 END AS y
            FROM range(1, 9, 1, 4)
          )
        )
        WHERE rk <= 2
        ORDER BY id
        """
      Then query result ordered
        | id | x | y | rk |
        | 1  | 0 | 0 | 1  |
        | 2  | 0 | 2 | 2  |
        | 3  | 0 | 2 | 2  |
        | 4  | 0 | 2 | 2  |
        | 5  | 2 | 0 | 1  |
        | 6  | 2 | 0 | 1  |

  Rule: Aggregate windows, filtered aggregates, and co-located volatile window arguments preserve short-circuiting

    Scenario: Filtered aggregate and plain/sliding aggregate windows short-circuit guarded casts under ANSI mode
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT sum(x) FILTER (WHERE ok AND CAST(s AS INT) > 0) AS filtered_sum
        FROM VALUES
          (1, 10, true, '1'),
          (2, 20, false, 'bad'),
          (3, 30, true, '3')
        AS t(id, x, ok, s)
        """
      Then query result ordered
        | filtered_sum |
        | 40           |
      When query
        """
        SELECT
          id,
          sum(CASE WHEN ok AND CAST(s AS INT) > 0 THEN x END) OVER (
            ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
          ) AS s_plain,
          sum(CASE WHEN ok AND CAST(s AS INT) > 0 THEN x END) OVER (
            ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING
          ) AS s_slide,
          sum(x) FILTER (WHERE ok AND CAST(s AS INT) > 0) OVER (
            ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING
          ) AS s_filter_win,
          count_if(ok AND CAST(s AS INT) > 0) OVER (
            ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING
          ) AS c_slide
        FROM VALUES
          (1, 10, true, '1'),
          (2, 20, false, 'bad'),
          (3, 30, true, '3')
        AS t(id, x, ok, s)
        ORDER BY id
        """
      Then query result ordered
        | id | s_plain | s_slide | s_filter_win | c_slide |
        | 1  | 10      | 10      | 10           | 1       |
        | 2  | 10      | 40      | 40           | 2       |
        | 3  | 40      | 30      | 30           | 1       |

    Scenario: Window FILTER preserves filter-only columns, fallible argument masking, unfiltered NULLs in mode, and first/last_value
      Given config spark.sql.ansi.enabled = true
      When query
        """
        WITH t(id, p, x, s, ok) AS (
          VALUES
            (1, 1, 10, '10', true),
            (2, 1, 99, 'bad', false),
            (3, 1, CAST(NULL AS INT), '20', true),
            (4, 1, 10, '30', true),
            (5, 1, 99, 'bad2', false)
        )
        SELECT
          id,
          sum(CAST(s AS INT)) FILTER (WHERE ok) OVER (
            PARTITION BY p ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
          ) AS s_plain,
          sum(CAST(s AS INT)) FILTER (WHERE ok) OVER (
            PARTITION BY p ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING
          ) AS s_slide,
          count(*) FILTER (WHERE ok) OVER (
            PARTITION BY p ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
          ) AS cnt_star,
          collect_list(x) FILTER (WHERE ok) OVER (
            PARTITION BY p ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
          ) AS clist,
          mode(x) FILTER (WHERE ok) OVER (
            PARTITION BY p ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
          ) AS md,
          first_value(CAST(s AS INT)) FILTER (WHERE ok) OVER (
            PARTITION BY p ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING
          ) AS fv,
          last_value(x) IGNORE NULLS FILTER (WHERE ok) OVER (
            PARTITION BY p ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
          ) AS lv
        FROM t
        ORDER BY id
        """
      Then query result ordered
        | id | s_plain | s_slide | cnt_star | clist    | md | fv | lv |
        | 1  | 10      | 10      | 1        | [10]     | 10 | 10 | 10 |
        | 2  | 10      | 30      | 1        | [10]     | 10 | 10 | 10 |
        | 3  | 30      | 50      | 2        | [10]     | 10 | 20 | 10 |
        | 4  | 60      | 50      | 3        | [10, 10] | 10 | 20 | 10 |
        | 5  | 60      | 30      | 3        | [10, 10] | 10 | 30 | 10 |

    Scenario: Temporal RANGE windows with FILTER short-circuit fallible inner arguments across DST timezones
      Given config spark.sql.ansi.enabled = true
      Given config spark.sql.session.timeZone = America/Los_Angeles
      When query
        """
        WITH t(id, ts, x, s, ok) AS (
          VALUES
            (1, TIMESTAMP '2024-03-09 01:30:00', 10, '10', true),
            (2, TIMESTAMP '2024-03-09 12:00:00', 99, 'bad', false),
            (3, TIMESTAMP '2024-03-10 01:30:00', CAST(NULL AS INT), '20', true),
            (4, TIMESTAMP '2024-03-10 03:30:00', 10, '30', true),
            (5, TIMESTAMP '2024-03-11 01:00:00', 99, 'bad2', false)
        )
        SELECT
          id,
          sum(CAST(s AS INT)) FILTER (WHERE ok) OVER (
            ORDER BY ts RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW
          ) AS s_range,
          mode(x) FILTER (WHERE ok) OVER (
            ORDER BY ts RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW
          ) AS md_range,
          first_value(CAST(s AS INT)) FILTER (WHERE ok) OVER (
            ORDER BY ts RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW
          ) AS fv_range,
          last_value(x) IGNORE NULLS FILTER (WHERE ok) OVER (
            ORDER BY ts RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW
          ) AS lv_range
        FROM t
        ORDER BY id
        """
      Then query result ordered
        | id | s_range | md_range | fv_range | lv_range |
        | 1  | 10      | 10       | 10       | 10       |
        | 2  | 10      | 10       | 10       | 10       |
        | 3  | 30      | 10       | 10       | 10       |
        | 4  | 50      | 10       | 20       | 10       |
        | 5  | 50      | 10       | 20       | 10       |

    Scenario: Co-located lag and nth_value with volatile short-circuit arguments are evaluated independently
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT
          id,
          u_lag IS NOT NULL AS lag_nn,
          u_nth IS NOT NULL AS nth_nn,
          u_lag != u_nth AS diff
        FROM (
          SELECT
            id,
            lag(CASE WHEN ok AND (CAST(s AS INT) > 0 AND rand() >= 0.0) THEN uuid() END, 1) OVER (
              ORDER BY id
            ) AS u_lag,
            nth_value(CASE WHEN ok AND (CAST(s AS INT) > 0 AND rand() >= 0.0) THEN uuid() END, 1) OVER (
              ORDER BY id
            ) AS u_nth
          FROM VALUES
            (1, true, '1'),
            (2, true, '2'),
            (3, false, 'bad'),
            (4, true, '4')
          AS t(id, ok, s)
        )
        ORDER BY id
        """
      Then query result ordered
        | id | lag_nn | nth_nn | diff |
        | 1  | false  | true   | NULL |
        | 2  | true   | true   | true |
        | 3  | true   | true   | true |
        | 4  | false  | true   | NULL |

  Rule: CASE WHEN and IF with short-circuit predicates preserve schema nullability

    Scenario Outline: CASE WHEN and IF with guarded fallible and volatile predicates under ANSI <ansi>
      Given config spark.sql.ansi.enabled = <ansi>
      When query
        """
        SELECT
          id,
          CASE WHEN ok AND CAST(s AS INT) > 0 THEN CAST(s AS INT) ELSE -1 END AS r_cast,
          IF(ok AND y IS NOT NULL AND 1 / x > 0, y, -1) AS r_if,
          CASE WHEN ok AND y IS NOT NULL AND rand() >= 0.0 THEN y ELSE -1 END AS r_rand,
          CASE WHEN (coalesce(y, 0) > 0 AND CAST(s AS INT) > 0) IS TRUE THEN coalesce(y, 0) ELSE -1 END AS r_nn_wrap
        FROM VALUES
          (1, true, '10', 2, 10),
          (2, false, 'bad', 0, CAST(NULL AS INT)),
          (3, true, '0', 2, 20),
          (4, false, '20', 0, 30)
        AS t(id, ok, s, x, y)
        ORDER BY id
        """
      Then query result ordered
        | id | r_cast | r_if | r_rand | r_nn_wrap |
        | 1  | 10     | 10   | 10     | 10        |
        | 2  | -1     | -1   | -1     | -1        |
        | 3  | -1     | 20   | 20     | -1        |
        | 4  | -1     | -1   | -1     | 30        |

      Examples:
        | ansi  |
        | true  |
        | false |
