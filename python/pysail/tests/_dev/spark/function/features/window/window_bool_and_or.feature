# SPDX-License-Identifier: Apache-2.0

Feature: bool_and, bool_or and their aliases over sliding window frames

  Rule: Sliding frames retract values that leave the frame

    Scenario: bool_and, every, bool_or, any and some with ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
      When query
        """
        SELECT
          o,
          bool_and(o > 1) OVER (ORDER BY o ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_and,
          every(o > 1) OVER (ORDER BY o ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_every,
          bool_or(o > 1) OVER (ORDER BY o ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_or,
          any(o > 1) OVER (ORDER BY o ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_any,
          some(o > 1) OVER (ORDER BY o ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_some
        FROM VALUES (1), (2), (3), (4) AS t(o)
        ORDER BY o
        """
      Then query result ordered
        | o | b_and | b_every | b_or  | b_any | b_some |
        | 1 | false | false   | false | false | false  |
        | 2 | false | false   | true  | true  | true   |
        | 3 | true  | true    | true  | true  | true   |
        | 4 | true  | true    | true  | true  | true   |

    Scenario: bool_and and bool_or with the frames reported in the issue and a cumulative frame
      When query
        """
        SELECT
          o,
          bool_and(o > 1) OVER (ORDER BY o ROWS BETWEEN 1 PRECEDING AND UNBOUNDED FOLLOWING) AS and_rows,
          bool_or(o > 1) OVER (ORDER BY o ROWS BETWEEN 1 PRECEDING AND UNBOUNDED FOLLOWING) AS or_rows,
          bool_and(o > 1) OVER (ORDER BY o RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS and_range,
          bool_or(o > 1) OVER (ORDER BY o RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS or_range,
          bool_and(o > 1) OVER (ORDER BY o ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS and_cum,
          bool_or(o > 1) OVER (ORDER BY o ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS or_cum
        FROM VALUES (1), (2), (3), (4) AS t(o)
        ORDER BY o
        """
      Then query result ordered
        | o | and_rows | or_rows | and_range | or_range | and_cum | or_cum |
        | 1 | false    | true    | false     | false    | false   | false  |
        | 2 | false    | true    | false     | true     | false   | true   |
        | 3 | true     | true    | true      | true     | false   | true   |
        | 4 | true     | true    | true      | true     | false   | true   |

    Scenario: bool_and and bool_or with ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING
      When query
        """
        SELECT
          id,
          b,
          bool_and(b) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS b_and,
          bool_or(b) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS b_or
        FROM VALUES
          (1, true), (2, false), (3, true), (4, true), (5, true),
          (6, true), (7, false), (8, false), (9, false), (10, false) AS t(id, b)
        ORDER BY id
        """
      Then query result ordered
        | id | b     | b_and | b_or  |
        | 1  | true  | false | true  |
        | 2  | false | false | true  |
        | 3  | true  | false | true  |
        | 4  | true  | false | true  |
        | 5  | true  | true  | true  |
        | 6  | true  | false | true  |
        | 7  | false | false | true  |
        | 8  | false | false | true  |
        | 9  | false | false | false |
        | 10 | false | false | false |

    Scenario: bool_and and bool_or with ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING
      When query
        """
        SELECT
          o,
          bool_and(o > 1) OVER (ORDER BY o ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS b_and,
          bool_or(o > 1) OVER (ORDER BY o ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS b_or
        FROM VALUES (1), (2), (3), (4) AS t(o)
        ORDER BY o
        """
      Then query result ordered
        | o | b_and | b_or |
        | 1 | false | true |
        | 2 | true  | true |
        | 3 | true  | true |
        | 4 | true  | true |

  Rule: NULL and empty frames

    Scenario: bool_and and bool_or ignore NULL and return NULL for an all-NULL frame
      When query
        """
        SELECT
          id,
          bool_and(b) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_and,
          bool_or(b) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_or
        FROM VALUES
          (1, CAST(NULL AS BOOLEAN)), (2, true), (3, NULL), (4, NULL), (5, false), (6, true) AS t(id, b)
        ORDER BY id
        """
      Then query result ordered
        | id | b_and | b_or  |
        | 1  | NULL  | NULL  |
        | 2  | true  | true  |
        | 3  | true  | true  |
        | 4  | NULL  | NULL  |
        | 5  | false | false |
        | 6  | false | true  |

    Scenario: bool_and and bool_or return NULL for an empty frame
      When query
        """
        SELECT
          id,
          bool_and(b) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS b_and,
          bool_or(b) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS b_or
        FROM VALUES (1, true), (2, false), (3, true), (4, true) AS t(id, b)
        ORDER BY id
        """
      Then query result ordered
        | id | b_and | b_or |
        | 1  | NULL  | NULL |
        | 2  | true  | true |
        | 3  | false | true |
        | 4  | false | true |

  Rule: Partitions reset the frame

    Scenario: bool_and and bool_or with PARTITION BY and a sliding frame
      When query
        """
        SELECT
          g,
          id,
          bool_and(b) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_and,
          bool_or(b) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_or
        FROM VALUES
          ('a', 1, true), ('a', 2, false), ('a', 3, true),
          ('b', 1, true), ('b', 2, true), ('b', 3, NULL) AS t(g, id, b)
        ORDER BY g, id
        """
      Then query result ordered
        | g | id | b_and | b_or |
        | a | 1  | true  | true |
        | a | 2  | false | true |
        | a | 3  | false | true |
        | b | 1  | true  | true |
        | b | 2  | true  | true |
        | b | 3  | true  | true |

  Rule: Result type

    Scenario: bool_and and bool_or return boolean over a sliding frame
      When query
        """
        SELECT
          bool_and(b) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_and,
          bool_or(b) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS b_or
        FROM VALUES (1, true) AS t(id, b)
        """
      Then query column types
        | column | type    |
        | b_and  | boolean |
        | b_or   | boolean |
