# SPDX-License-Identifier: Apache-2.0

@function(sketch)
Feature: Tuple sketch functions

  # The expected results are taken from Apache Spark's
  # sql/core/src/test/resources/sql-tests/results/tuplesketch.sql.out.

  Rule: tuple_sketch_estimate counts the distinct keys

    Scenario Outline: tuple_sketch_estimate_double: <case>
      When query
        """
        SELECT tuple_sketch_estimate_double(<agg>) AS result FROM VALUES
          (1, 1.0D), (2, 2.0D), (3, 3.0D), (4, 4.0D), (5, 5.0D), (6, 6.0D), (7, 7.0D) AS tab(key1, val1)
        """
      Then query result
        | result |
        | 7.0    |

      Examples:
        | case                    | agg                                              |
        | default arguments       | tuple_sketch_agg_double(key1, val1)              |
        | explicit lgNomEntries   | tuple_sketch_agg_double(key1, val1, 12)          |
        | different lgNomEntries  | tuple_sketch_agg_double(key1, val1, 22)          |
        | sum mode                | tuple_sketch_agg_double(key1, val1, 12, 'sum')   |
        | min mode                | tuple_sketch_agg_double(key1, val1, 12, 'min')   |
        | max mode                | tuple_sketch_agg_double(key1, val1, 12, 'max')   |
        | alwaysone mode          | tuple_sketch_agg_double(key1, val1, 12, 'alwaysone') |

    Scenario: tuple_sketch_estimate_integer
      When query
        """
        SELECT tuple_sketch_estimate_integer(tuple_sketch_agg_integer(key1, val1, 12)) AS result
        FROM VALUES
          (1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6), (7, 7) AS tab(key1, val1)
        """
      Then query result
        | result |
        | 7.0    |

  Rule: tuple_sketch_summary aggregates the summaries

    Scenario Outline: tuple_sketch_summary_double: <mode>
      When query
        """
        SELECT tuple_sketch_summary_double(tuple_sketch_agg_double(key1, val1, 12, '<mode>')) AS result
        FROM VALUES
          (1, 1.0D), (2, 2.0D), (3, 3.0D), (4, 4.0D), (5, 5.0D), (6, 6.0D), (7, 7.0D) AS tab(key1, val1)
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | mode      | result |
        | sum       | 28.0   |
        | min       | 28.0   |
        | max       | 28.0   |
        | alwaysone | 7.0    |

    Scenario: tuple_sketch_summary_integer
      When query
        """
        SELECT tuple_sketch_summary_integer(tuple_sketch_agg_integer(key1, val1, 12, 'sum'), 'sum') AS result
        FROM VALUES
          (1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6), (7, 7) AS tab(key1, val1)
        """
      Then query result
        | result |
        | 28     |

  Rule: tuple_sketch_theta is 1.0 when the sketch is not sampled

    Scenario: tuple_sketch_theta_double
      When query
        """
        SELECT tuple_sketch_theta_double(tuple_sketch_agg_double(key1, val1)) AS result
        FROM VALUES
          (1, 1.0D), (2, 2.0D), (3, 3.0D), (4, 4.0D), (5, 5.0D), (6, 6.0D), (7, 7.0D) AS tab(key1, val1)
        """
      Then query result
        | result |
        | 1.0    |

  Rule: sketches serialized by Spark can be read

    # The bytes were produced by Spark 4.3 with
    # tuple_sketch_agg_double(k, v, 12, 'sum') over (1, 1.0), (2, 2.0), (3, 3.0).
    Scenario Outline: Spark-serialized sketch: <function>
      When query
        """
        SELECT <function>(unhex('02030901000ACC93030000000000000015F97DCBBD86A105000000000000F03F00BA40B3C1DA06695D000000000000084000C397FC1281709D1E000000000000004000')<args>) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | function                    | args    | result |
        | tuple_sketch_estimate_double |         | 3.0    |
        | tuple_sketch_summary_double  | , 'sum' | 6.0    |
        | tuple_sketch_theta_double    |         | 1.0    |
