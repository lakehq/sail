# SPDX-License-Identifier: Apache-2.0

Feature: Window RANGE frame with interval boundaries

  Rule: RANGE frame with INTERVAL PRECEDING on timestamp ORDER BY

    Scenario: count with interval seconds preceding
      When query
        """
        SELECT
          val,
          COUNT(*) OVER (ORDER BY time RANGE BETWEEN INTERVAL '3' SECOND PRECEDING AND CURRENT ROW) AS cnt
        FROM (
          SELECT * FROM VALUES
            (TIMESTAMP '2016-05-25 13:30:00.000', 1),
            (TIMESTAMP '2016-05-25 13:30:01.000', 2),
            (TIMESTAMP '2016-05-25 13:30:03.000', 3),
            (TIMESTAMP '2016-05-25 13:30:06.000', 4),
            (TIMESTAMP '2016-05-25 13:30:10.000', 5)
          AS t(time, val)
        )
        ORDER BY val
        """
      Then query result ordered
        | val | cnt |
        | 1   | 1   |
        | 2   | 2   |
        | 3   | 3   |
        | 4   | 2   |
        | 5   | 1   |

  Rule: RANGE frame with CAST interval boundary

    Scenario: sum with cast interval boundary following
      When query
        """
        SELECT
          bid,
          SUM(bid) OVER (ORDER BY time RANGE BETWEEN INTERVAL '10' SECOND PRECEDING AND CAST(0 AS INTERVAL SECOND) FOLLOWING) AS total_bid
        FROM (
          SELECT * FROM VALUES
            (TIMESTAMP '2016-05-25 13:30:00.023', CAST(720.50 AS DOUBLE)),
            (TIMESTAMP '2016-05-25 13:30:00.030', CAST(51.97 AS DOUBLE))
          AS t(time, bid)
        )
        ORDER BY bid
        """
      Then query result ordered
        | bid   | total_bid |
        | 51.97 | 772.47    |
        | 720.5 | 720.5     |

  Rule: RANGE frame with interval minutes

    Scenario: sum with interval minutes preceding
      When query
        """
        SELECT
          val,
          SUM(val) OVER (ORDER BY time RANGE BETWEEN INTERVAL '3' MINUTE PRECEDING AND CURRENT ROW) AS total
        FROM (
          SELECT * FROM VALUES
            (TIMESTAMP '2016-05-25 13:30:00.000', 10),
            (TIMESTAMP '2016-05-25 13:31:00.000', 20),
            (TIMESTAMP '2016-05-25 13:33:00.000', 30),
            (TIMESTAMP '2016-05-25 13:36:00.000', 40)
          AS t(time, val)
        )
        ORDER BY val
        """
      Then query result ordered
        | val | total |
        | 10  | 10    |
        | 20  | 30    |
        | 30  | 60    |
        | 40  | 70    |

  Rule: RANGE frame with integer boundary on numeric ORDER BY

    Scenario: sum with integer range boundary
      When query
        """
        SELECT
          id,
          SUM(val) OVER (ORDER BY id RANGE BETWEEN 2 PRECEDING AND CURRENT ROW) AS total
        FROM (
          SELECT * FROM VALUES
            (1, 10),
            (2, 20),
            (3, 30),
            (5, 50),
            (8, 80)
          AS t(id, val)
        )
        ORDER BY id
        """
      Then query result ordered
        | id | total |
        | 1  | 10    |
        | 2  | 30    |
        | 3  | 60    |
        | 5  | 80    |
        | 8  | 80    |

  Rule: RANGE frame with interval days on a DATE ORDER BY

    Scenario: count with interval days preceding
      When query
        """
        SELECT
          d,
          COUNT(*) OVER (ORDER BY d RANGE BETWEEN INTERVAL 10 DAYS PRECEDING AND CURRENT ROW) AS cnt
        FROM VALUES (DATE '2024-01-01'), (DATE '2024-01-05'), (DATE '2024-01-20') AS t(d)
        ORDER BY d
        """
      Then query result ordered
        | d          | cnt |
        | 2024-01-01 | 1   |
        | 2024-01-05 | 2   |
        | 2024-01-20 | 1   |

    Scenario: sum with interval days following
      When query
        """
        SELECT
          d,
          SUM(v) OVER (ORDER BY d RANGE BETWEEN CURRENT ROW AND INTERVAL '4' DAY FOLLOWING) AS total
        FROM VALUES (DATE '2024-01-01', 1), (DATE '2024-01-05', 10), (DATE '2024-01-06', 100), (DATE '2024-01-20', 1000) AS t(d, v)
        ORDER BY d
        """
      Then query result ordered
        | d          | total |
        | 2024-01-01 | 11    |
        | 2024-01-05 | 110   |
        | 2024-01-06 | 100   |
        | 2024-01-20 | 1000  |

    Scenario Outline: an offset type a DATE does not take is rejected: <offset>
      When query
        """
        SELECT
          COUNT(*) OVER (ORDER BY d RANGE BETWEEN <offset> PRECEDING AND CURRENT ROW) AS cnt
        FROM VALUES (DATE '2024-01-01') AS t(d)
        """
      Then query error RANGE_FRAME_INVALID_TYPE

      Examples:
        | offset                               |
        | INTERVAL 36 HOURS                    |
        | INTERVAL 24 HOURS                    |
        | INTERVAL '1 0' DAY TO HOUR           |
        | CAST(24 AS INTERVAL HOUR)            |
        | CAST('1 0' AS INTERVAL DAY TO HOUR)  |
        | CAST(4 AS BIGINT)                    |

  Rule: RANGE frame with integer days on a DATE ORDER BY

    Scenario: count with integer days preceding and following
      When query
        """
        SELECT
          d,
          COUNT(*) OVER (ORDER BY d RANGE BETWEEN 4 PRECEDING AND CURRENT ROW) AS cnt_preceding,
          COUNT(*) OVER (ORDER BY d RANGE BETWEEN CURRENT ROW AND 4 FOLLOWING) AS cnt_following
        FROM VALUES (DATE '2024-01-01'), (DATE '2024-01-05'), (DATE '2024-01-20') AS t(d)
        ORDER BY d
        """
      Then query result ordered
        | d          | cnt_preceding | cnt_following |
        | 2024-01-01 | 1             | 2             |
        | 2024-01-05 | 2             | 1             |
        | 2024-01-20 | 1             | 1             |
