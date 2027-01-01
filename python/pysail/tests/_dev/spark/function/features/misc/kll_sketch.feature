# SPDX-License-Identifier: Apache-2.0

@function(sketch)
Feature: KLL sketch functions

  Rule: kll_sketch_agg and the query functions agree with Spark on a small bigint input

    Scenario Outline: Query a bigint sketch: <case>
      When query
        """
        SELECT <expr> AS result
        FROM (
          SELECT kll_sketch_agg_bigint(col) AS sk FROM VALUES (1), (2), (3), (4), (5) AS tab(col)
        ) AS sketches
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                                | expr                                                                                         | result          |
        | get_n counts the items              | kll_sketch_get_n_bigint(sk)                                                                  | 5               |
        | get_quantile at the median          | kll_sketch_get_quantile_bigint(sk, 0.5)                                                      | 3               |
        | get_quantile at the minimum         | kll_sketch_get_quantile_bigint(sk, 0.0)                                                      | 1               |
        | get_quantile at the maximum         | kll_sketch_get_quantile_bigint(sk, 1.0)                                                      | 5               |
        | get_quantile with an array of ranks | kll_sketch_get_quantile_bigint(sk, array(0.0D, 0.5D, 1.0D))                                  | [1, 3, 5]       |
        | get_quantile with an empty array    | kll_sketch_get_quantile_bigint(sk, CAST(array() AS ARRAY<DOUBLE>))                           | []              |
        | get_quantile reads NaN as zero      | kll_sketch_get_quantile_bigint(sk, CAST('NaN' AS DOUBLE))                                    | 1               |
        | get_quantile reads NULL as zero     | kll_sketch_get_quantile_bigint(sk, array(0.5D, CAST(NULL AS DOUBLE)))                        | [3, 1]          |
        | get_rank of a present value         | kll_sketch_get_rank_bigint(sk, 3)                                                            | 0.6             |
        | get_rank below the minimum          | kll_sketch_get_rank_bigint(sk, 0)                                                            | 0.0             |
        | get_rank above the maximum          | kll_sketch_get_rank_bigint(sk, 6)                                                            | 1.0             |
        | get_rank with an array of values    | kll_sketch_get_rank_bigint(sk, CAST(array(1, 3, 5) AS ARRAY<BIGINT>))                        | [0.2, 0.6, 1.0] |
        | get_rank reads NULL as zero         | kll_sketch_get_rank_bigint(sk, array(CAST(1 AS BIGINT), CAST(NULL AS BIGINT)))               | [0.2, 0.0]      |
        | sketch_merge doubles the count      | kll_sketch_get_n_bigint(kll_sketch_merge_bigint(sk, sk))                                     | 10              |
        | get_n works on another item type    | kll_sketch_get_n_float(sk)                                                                   | 5               |
        | merge, then query in one expression | kll_sketch_get_quantile_bigint(kll_sketch_merge_bigint(sk, sk), 0.5)                         | 3               |

  Rule: double and float sketches

    Scenario Outline: Query a double sketch: <case>
      When query
        """
        SELECT <expr> AS result
        FROM (
          SELECT kll_sketch_agg_double(col) AS sk
          FROM VALUES (CAST(1.5 AS DOUBLE)), (CAST(2.5 AS DOUBLE)), (CAST(3.5 AS DOUBLE)) AS tab(col)
        ) AS sketches
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                         | expr                                                                         | result                                                        |
        | get_n                        | kll_sketch_get_n_double(sk)                                                  | 3                                                             |
        | get_quantile with an array   | kll_sketch_get_quantile_double(sk, array(0.0D, 0.25D, 0.5D, 0.75D, 1.0D))    | [1.5, 1.5, 2.5, 3.5, 3.5]                                     |
        | get_rank with an array       | kll_sketch_get_rank_double(sk, array(0.5D, 1.5D, 2.0D, 2.5D, 3.5D))          | [0.0, 0.3333333333333333, 0.3333333333333333, 0.6666666666666666, 1.0] |

    Scenario: A float sketch returns float quantiles
      When query
        """
        SELECT
          kll_sketch_get_quantile_float(sk, 0.5) AS median,
          typeof(kll_sketch_get_quantile_float(sk, 0.5)) AS type
        FROM (
          SELECT kll_sketch_agg_float(col) AS sk
          FROM VALUES (CAST(1.5 AS FLOAT)), (CAST(2.5 AS FLOAT)), (CAST(3.5 AS FLOAT)) AS tab(col)
        ) AS sketches
        """
      Then query result
        | median | type  |
        | 2.5    | float |

    Scenario: kll_sketch_agg_double accepts float input and ignores NaN
      When query
        """
        SELECT
          kll_sketch_get_n_double(kll_sketch_agg_double(CAST(col AS FLOAT))) AS float_n,
          kll_sketch_get_n_double(kll_sketch_agg_double(CAST(col AS DOUBLE))) AS double_n
        FROM VALUES (1.0), (CAST('NaN' AS DOUBLE)), (2.0) AS tab(col)
        """
      Then query result
        | float_n | double_n |
        | 2       | 2        |

    Scenario: Infinite values are kept
      When query
        """
        SELECT kll_sketch_get_quantile_double(
          kll_sketch_agg_double(col), array(0.0D, 1.0D)
        ) AS result
        FROM VALUES (CAST('-Infinity' AS DOUBLE)), (CAST('Infinity' AS DOUBLE)) AS tab(col)
        """
      Then query result
        | result               |
        | [-Infinity, Infinity] |

  Rule: kll_sketch_agg handles nulls, empty input and the k argument

    Scenario Outline: Aggregate: <case>
      When query
        """
        SELECT <expr> AS result FROM <source> AS tab(col)
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                         | expr                                                         | source                                            | result           |
        | NULL values are skipped      | kll_sketch_get_n_bigint(kll_sketch_agg_bigint(col))          | VALUES (1), (CAST(NULL AS INT)), (3)              | 2                |
        | all-NULL input gives n = 0   | kll_sketch_get_n_bigint(kll_sketch_agg_bigint(col))          | VALUES (CAST(NULL AS INT)), (CAST(NULL AS INT))   | 0                |
        | the empty sketch bytes       | hex(kll_sketch_agg_bigint(col))                              | VALUES (CAST(NULL AS INT))                        | 02010F01C8000800 |
        | the default k is 200         | substr(hex(kll_sketch_agg_bigint(col)), 9, 4)                | VALUES (1), (2)                                   | C800             |
        | the smallest k is 8          | substr(hex(kll_sketch_agg_bigint(col, 8)), 9, 4)             | VALUES (1), (2)                                   | 0800             |
        | the largest k is 65535       | substr(hex(kll_sketch_agg_bigint(col, 65535)), 9, 4)         | VALUES (1), (2)                                   | FFFF             |
        | a single item sketch         | hex(kll_sketch_agg_bigint(col))                              | VALUES (7)                                        | 02020F04C80008000700000000000000 |
        | TINYINT input                | kll_sketch_get_n_bigint(kll_sketch_agg_bigint(CAST(col AS TINYINT))) | VALUES (1), (2)                           | 2                |
        | SMALLINT input               | kll_sketch_get_n_bigint(kll_sketch_agg_bigint(CAST(col AS SMALLINT))) | VALUES (1), (2)                          | 2                |
        | BIGINT input                 | kll_sketch_get_n_bigint(kll_sketch_agg_bigint(CAST(col AS BIGINT))) | VALUES (1), (2)                            | 2                |

    Scenario: GROUP BY builds one sketch per group
      When query
        """
        SELECT g, kll_sketch_get_n_bigint(kll_sketch_agg_bigint(col)) AS n
        FROM VALUES (1, 10), (1, 20), (2, 30), (3, CAST(NULL AS INT)) AS tab(g, col)
        GROUP BY g
        ORDER BY g
        """
      Then query result ordered
        | g | n |
        | 1 | 2 |
        | 2 | 1 |
        | 3 | 0 |

  Rule: invalid input is rejected like Spark

    Scenario Outline: Error: <case>
      When query
        """
        <query>
        """
      Then query error <error>

      Examples:
        | case                          | query                                                                                                          | error                                                |
        | k below the range             | SELECT kll_sketch_agg_bigint(col, 7) FROM VALUES (1) AS tab(col)                                               | KLL_SKETCH_K_OUT_OF_RANGE                            |
        | k above the range             | SELECT kll_sketch_agg_bigint(col, 65536) FROM VALUES (1) AS tab(col)                                           | KLL_SKETCH_K_OUT_OF_RANGE                            |
        | k is not a constant           | SELECT kll_sketch_agg_bigint(col, col) FROM VALUES (1) AS tab(col)                                             | (foldable\|constant\|CONSTANT)                       |
        | bigint sketch rejects double  | SELECT kll_sketch_agg_bigint(CAST(col AS DOUBLE)) FROM VALUES (1) AS tab(col)                                  | (UNEXPECTED_INPUT_TYPE\|does not support input type)  |
        | float sketch rejects int      | SELECT kll_sketch_agg_float(col) FROM VALUES (1) AS tab(col)                                                   | (UNEXPECTED_INPUT_TYPE\|does not support input type)  |
        | quantile above 1              | SELECT kll_sketch_get_quantile_bigint(kll_sketch_agg_bigint(col), 1.5) FROM VALUES (1) AS tab(col)             | KLL_SKETCH_INVALID_QUANTILE_RANGE                    |
        | quantile below 0              | SELECT kll_sketch_get_quantile_bigint(kll_sketch_agg_bigint(col), -0.1) FROM VALUES (1) AS tab(col)            | KLL_SKETCH_INVALID_QUANTILE_RANGE                    |
        | quantile inside an array      | SELECT kll_sketch_get_quantile_bigint(kll_sketch_agg_bigint(col), array(0.5D, 2.0D)) FROM VALUES (1) AS tab(col) | KLL_SKETCH_INVALID_QUANTILE_RANGE                  |
        | garbage bytes in get_n        | SELECT kll_sketch_get_n_bigint(X'0102')                                                                        | KLL_INVALID_INPUT_SKETCH_BUFFER                      |
        | garbage bytes in to_string    | SELECT kll_sketch_to_string_bigint(X'0102')                                                                    | KLL_INVALID_INPUT_SKETCH_BUFFER                      |
        | garbage bytes in sketch_merge | SELECT kll_sketch_merge_bigint(X'0102', X'0102')                                                               | KLL_INVALID_INPUT_SKETCH_BUFFER                      |
        | quantile of an empty sketch   | SELECT kll_sketch_get_quantile_bigint(kll_sketch_agg_bigint(col), 0.5) FROM VALUES (CAST(NULL AS INT)) AS tab(col) | KLL_INVALID_INPUT_SKETCH_BUFFER                  |
        | rank of an empty sketch       | SELECT kll_sketch_get_rank_bigint(kll_sketch_agg_bigint(col), 1) FROM VALUES (CAST(NULL AS INT)) AS tab(col)   | KLL_INVALID_INPUT_SKETCH_BUFFER                      |

  Rule: NULL input gives NULL

    Scenario: Every scalar function returns NULL for a NULL sketch
      When query
        """
        SELECT
          kll_sketch_get_n_bigint(CAST(NULL AS BINARY)) IS NULL AS n_null,
          kll_sketch_to_string_bigint(CAST(NULL AS BINARY)) IS NULL AS string_null,
          kll_sketch_get_quantile_bigint(CAST(NULL AS BINARY), 0.5) IS NULL AS quantile_null,
          kll_sketch_get_rank_bigint(CAST(NULL AS BINARY), 1) IS NULL AS rank_null,
          kll_sketch_merge_bigint(CAST(NULL AS BINARY), sk) IS NULL AS merge_left_null,
          kll_sketch_merge_bigint(sk, CAST(NULL AS BINARY)) IS NULL AS merge_right_null,
          kll_sketch_get_quantile_bigint(sk, CAST(NULL AS DOUBLE)) IS NULL AS quantile_arg_null,
          kll_sketch_get_rank_bigint(sk, CAST(NULL AS BIGINT)) IS NULL AS rank_arg_null
        FROM (
          SELECT kll_sketch_agg_bigint(col) AS sk FROM VALUES (1), (2) AS tab(col)
        ) AS sketches
        """
      Then query result
        | n_null | string_null | quantile_null | rank_null | merge_left_null | merge_right_null | quantile_arg_null | rank_arg_null |
        | true   | true        | true          | true      | true            | true             | true              | true          |

  Rule: kll_merge_agg merges sketches

    Scenario: kll_merge_agg_bigint merges sketch rows
      When query
        """
        SELECT kll_sketch_get_n_bigint(kll_merge_agg_bigint(sk)) AS result
        FROM (
          SELECT kll_sketch_agg_bigint(col) AS sk FROM VALUES (1), (2), (3) AS tab(col)
          UNION ALL
          SELECT kll_sketch_agg_bigint(col) AS sk FROM VALUES (4), (5) AS tab(col)
        ) AS sketches
        """
      Then query result
        | result |
        | 5      |

    Scenario: kll_merge_agg_bigint skips NULL sketches
      When query
        """
        SELECT kll_sketch_get_n_bigint(kll_merge_agg_bigint(sk)) AS result
        FROM VALUES (CAST(NULL AS BINARY)), (CAST(NULL AS BINARY)) AS tab(sk)
        """
      Then query result
        | result |
        | 0      |

    Scenario: kll_merge_agg_bigint merges sketches of different k
      When query
        """
        SELECT kll_sketch_get_n_bigint(kll_merge_agg_bigint(sk)) AS result
        FROM (
          SELECT kll_sketch_agg_bigint(col, 100) AS sk FROM VALUES (1), (2), (3) AS tab(col)
          UNION ALL
          SELECT kll_sketch_agg_bigint(col, 300) AS sk FROM VALUES (4), (5) AS tab(col)
        ) AS sketches
        """
      Then query result
        | result |
        | 5      |

    Scenario: kll_merge_agg_bigint takes an optional k
      When query
        """
        SELECT substr(hex(kll_merge_agg_bigint(sk, 50)), 9, 4) AS result
        FROM (
          SELECT kll_sketch_agg_bigint(col) AS sk FROM VALUES (1), (2), (3), (4), (5) AS tab(col)
        ) AS sketches
        """
      Then query result
        | result |
        | 3200   |

    Scenario: kll_merge_agg_double and kll_merge_agg_float merge their own item types
      When query
        """
        SELECT
          kll_sketch_get_n_double(kll_merge_agg_double(d)) AS double_n,
          kll_sketch_get_n_float(kll_merge_agg_float(f)) AS float_n
        FROM (
          SELECT
            kll_sketch_agg_double(CAST(col AS DOUBLE)) AS d,
            kll_sketch_agg_float(CAST(col AS FLOAT)) AS f
          FROM VALUES (1), (2), (3) AS tab(col)
        ) AS sketches
        """
      Then query result
        | double_n | float_n |
        | 3        | 3       |

  Rule: kll_sketch_to_string matches Spark's text

    Scenario: The summary of a bigint sketch has Spark's length and header
      When query
        """
        SELECT
          length(kll_sketch_to_string_bigint(sk)) AS len,
          instr(kll_sketch_to_string_bigint(sk), 'KllKllLongsSketch Summary:') > 0 AS header,
          instr(kll_sketch_to_string_bigint(sk), '   N                      : 5') > 0 AS n_line,
          instr(kll_sketch_to_string_bigint(sk), '   Compact Storage Bytes  : 80') > 0 AS compact_line
        FROM (
          SELECT kll_sketch_agg_bigint(col) AS sk FROM VALUES (1), (2), (3), (4), (5) AS tab(col)
        ) AS sketches
        """
      Then query result
        | len | header | n_line | compact_line |
        | 654 | true   | true   | true         |

    Scenario: The summary of an empty sketch
      When query
        """
        SELECT
          instr(kll_sketch_to_string_double(sk), '   Empty                  : true') > 0 AS empty_line,
          instr(kll_sketch_to_string_double(sk), '   Min Item               : NaN') > 0 AS min_line,
          instr(kll_sketch_to_string_double(sk), 'KllKllDoublesSketch Summary:') > 0 AS header
        FROM (
          SELECT kll_sketch_agg_double(col) AS sk FROM VALUES (CAST(NULL AS DOUBLE)) AS tab(col)
        ) AS sketches
        """
      Then query result
        | empty_line | min_line | header |
        | true       | true     | true   |

  Rule: large inputs stay within the rank error

    Scenario: A sketch of 100000 values answers within the normalized rank error
      When query
        """
        SELECT
          kll_sketch_get_n_bigint(sk) AS n,
          abs(kll_sketch_get_quantile_bigint(sk, 0.5D) / 100000.0D - 0.5D) <= 0.025D AS median_close,
          abs(kll_sketch_get_quantile_bigint(sk, 0.9D) / 100000.0D - 0.9D) <= 0.025D AS p90_close,
          abs(kll_sketch_get_rank_bigint(sk, 25000) - 0.25D) <= 0.025D AS rank_close
        FROM (
          SELECT kll_sketch_agg_bigint(id) AS sk FROM range(1, 100001)
        ) AS sketches
        """
      Then query result
        | n      | median_close | p90_close | rank_close |
        | 100000 | true         | true      | true       |
