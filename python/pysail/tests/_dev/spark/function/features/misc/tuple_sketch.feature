# SPDX-License-Identifier: Apache-2.0

# The sketches are produced by `tuple_sketch_agg_double` in Spark 4.3.0.
@function(sketch)
@spark-4.2
Feature: Tuple sketch functions

  Rule: tuple_difference_double subtracts the keys of the second sketch

    Scenario Outline: Difference: <case>
      When query
        """
        SELECT hex(tuple_difference_double(l, r)) AS result
        FROM VALUES (X'<left>', X'<right>') AS tab(l, r)
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                                                    | left                                                                                                                                                                     | right                                                                                                                                                                    | result                                                                                                                                                                   |
        | keeps entries missing from the second sketch            | 02030901000ACC93040000000000000015F97DCBBD86A105000000000000F03F00BA40B3C1DA06695D000000000000084000BD3273724691CC14000000000000144000C397FC1281709D1E000000000000004000 | 02030901000ACC93030000000000000015F97DCBBD86A105000000000000F03F00BD3273724691CC1400000000000014400040DE2EE1C9DB3D08000000000000104000                                   | 02030901000ACC930200000000000000BA40B3C1DA06695D000000000000084000C397FC1281709D1E000000000000004000                                                                     |
        | leaves a single entry                                   | 02030901000ACC93040000000000000015F97DCBBD86A105000000000000F03F00BA40B3C1DA06695D000000000000084000BD3273724691CC14000000000000144000C397FC1281709D1E000000000000004000 | 02030901000ACC93030000000000000015F97DCBBD86A105000000000000F03F00BD3273724691CC14000000000000144000C397FC1281709D1E000000000000224000                                   | 01030901000ACC93BA40B3C1DA06695D000000000000084000                                                                                                                       |
        | keeps the summaries and mode of the first sketch        | 02030901000ACC93020000000000000015F97DCBBD86A1050000000000001C4002C397FC1281709D1E000000000000004002                                                                     | 01030901000ACC9315F97DCBBD86A105000000000000F83F00                                                                                                                       | 01030901000ACC93C397FC1281709D1E000000000000004002                                                                                                                       |
        | keeps every entry when the second sketch is empty       | 02030901000ACC93040000000000000015F97DCBBD86A105000000000000F03F00BA40B3C1DA06695D000000000000084000BD3273724691CC14000000000000144000C397FC1281709D1E000000000000004000 | 01030901000ECC93                                                                                                                                                         | 02030901000ACC93040000000000000015F97DCBBD86A105000000000000F03F00BA40B3C1DA06695D000000000000084000BD3273724691CC14000000000000144000C397FC1281709D1E000000000000004000 |
        | keeps a single entry when the second sketch is empty    | 01030901000ACC9315F97DCBBD86A105000000000000F83F00                                                                                                                       | 01030901000ECC93                                                                                                                                                         | 01030901000ACC9315F97DCBBD86A105000000000000F83F00                                                                                                                       |
        | is empty when the first sketch is empty                 | 01030901000ECC93                                                                                                                                                         | 02030901000ACC93040000000000000015F97DCBBD86A105000000000000F03F00BA40B3C1DA06695D000000000000084000BD3273724691CC14000000000000144000C397FC1281709D1E000000000000004000 | 01030901000ECC93                                                                                                                                                         |
        | is empty when both sketches are empty                   | 01030901000ECC93                                                                                                                                                         | 01030901000ECC93                                                                                                                                                         | 01030901000ECC93                                                                                                                                                         |
        | is empty when a sketch is subtracted from itself        | 02030901000ACC93040000000000000015F97DCBBD86A105000000000000F03F00BA40B3C1DA06695D000000000000084000BD3273724691CC14000000000000144000C397FC1281709D1E000000000000004000 | 02030901000ACC93040000000000000015F97DCBBD86A105000000000000F03F00BA40B3C1DA06695D000000000000084000BD3273724691CC14000000000000144000C397FC1281709D1E000000000000004000 | 01030901000ECC93                                                                                                                                                         |
        | trims the first sketch to the theta of the second       | 02030901000ACC93040000000000000015F97DCBBD86A105000000000000F03F00BA40B3C1DA06695D000000000000084000BD3273724691CC14000000000000144000C397FC1281709D1E000000000000004000 | 03030901000ACC93000000000000000016A302D7EE663C3C                                                                                                                         | 03030901000ACC93030000000000000016A302D7EE663C3C15F97DCBBD86A105000000000000F03F00BD3273724691CC14000000000000144000C397FC1281709D1E000000000000004000                   |
        | keeps theta when all entries are removed                | 03030901000ACC93030000000000000016A302D7EE663C3C15F97DCBBD86A105000000000000F03F00BD3273724691CC14000000000000144000C397FC1281709D1E000000000000004000                   | 02030901000ACC93030000000000000015F97DCBBD86A105000000000000F03F00BD3273724691CC14000000000000144000C397FC1281709D1E000000000000224000                                   | 03030901000ACC93000000000000000016A302D7EE663C3C                                                                                                                         |
        | ignores theta of the second sketch for an empty first   | 01030901000ECC93                                                                                                                                                         | 03030901000ACC9300000000000000009BA3841106DDC91B                                                                                                                         | 01030901000ECC93                                                                                                                                                         |
        | keeps theta without entries when the second is empty    | 03030901000ACC9300000000000000009BA3841106DDC91B                                                                                                                         | 01030901000ECC93                                                                                                                                                         | 03030901000ACC9300000000000000009BA3841106DDC91B                                                                                                                         |
        | keeps theta without entries when the second is exact    | 03030901000ACC9300000000000000009BA3841106DDC91B                                                                                                                         | 02030901000ACC93040000000000000015F97DCBBD86A105000000000000F03F00BA40B3C1DA06695D000000000000084000BD3273724691CC14000000000000144000C397FC1281709D1E000000000000004000 | 03030901000ACC9300000000000000009BA3841106DDC91B                                                                                                                         |
        | takes theta of the second when the first has no entries | 03030901000ACC9300000000000000009BA3841106DDC91B                                                                                                                         | 03030901000ACC93000000000000000016A302D7EE663C3C                                                                                                                         | 03030901000ACC93000000000000000016A302D7EE663C3C                                                                                                                         |
        | keeps the smaller theta of the second sketch            | 03030901000ACC93000000000000000016A302D7EE663C3C                                                                                                                         | 03030901000ACC9300000000000000009BA3841106DDC91B                                                                                                                         | 03030901000ACC9300000000000000009BA3841106DDC91B                                                                                                                         |

    Scenario: tuple_difference_double returns null for null arguments
      When query
        """
        SELECT
          id,
          hex(tuple_difference_double(l, r)) AS result,
          tuple_difference_double(NULL, r) AS null_left,
          tuple_difference_double(l, NULL) AS null_right,
          tuple_difference_double(NULL, NULL) AS null_both
        FROM VALUES
          (1, X'01030901000ACC9315F97DCBBD86A105000000000000F83F00', X'01030901000ECC93'),
          (2, NULL, X'01030901000ACC9315F97DCBBD86A105000000000000F83F00'),
          (3, X'01030901000ACC9315F97DCBBD86A105000000000000F83F00', NULL),
          (4, X'01030901000ACC9315F97DCBBD86A105000000000000F83F00', X'01030901000ACC9315F97DCBBD86A105000000000000F83F00'),
          (5, NULL, X'00')
          AS tab(id, l, r)
        ORDER BY id
        """
      Then query result ordered
        | id | result                                             | null_left | null_right | null_both |
        | 1  | 01030901000ACC9315F97DCBBD86A105000000000000F83F00 | NULL      | NULL       | NULL      |
        | 2  | NULL                                               | NULL      | NULL       | NULL      |
        | 3  | NULL                                               | NULL      | NULL       | NULL      |
        | 4  | 01030901000ECC93                                   | NULL      | NULL       | NULL      |
        | 5  | NULL                                               | NULL      | NULL       | NULL      |

    Scenario: Nested differences
      When query
        """
        SELECT tuple_sketch_summary_double(tuple_difference_double(
          tuple_difference_double(
            tuple_sketch_agg_double(k, v),
            tuple_sketch_agg_double(k, v) FILTER (WHERE k = 1)
          ),
          tuple_sketch_agg_double(k, v) FILTER (WHERE k = 2)
        )) AS result
        FROM VALUES (1, 1.0D), (2, 2.0D), (3, 4.0D) AS tab(k, v)
        """
      Then query result
        | result |
        | 4.0    |

    Scenario: tuple_difference_double returns binary
      When query
        """
        SELECT typeof(tuple_difference_double(X'01030901000ACC9315F97DCBBD86A105000000000000F83F00', X'01030901000ACC9315F97DCBBD86A105000000000000F83F00')) AS type
        """
      Then query result
        | type   |
        | binary |

    Scenario Outline: tuple_difference_double rejects <case>
      When query
        """
        SELECT tuple_difference_double(<left>, <right>)
        """
      Then query error <error>

      Examples:
        | case                                   | left                                                  | right                                                                                                             | error                                                        |
        | text bytes                             | CAST('abc' AS BINARY)                                 | X'01030901000ACC9315F97DCBBD86A105000000000000F83F00'                                                             | TUPLE_INVALID_INPUT_SKETCH_BUFFER\]                          |
        | empty bytes                            | X''                                                   | X'01030901000ACC9315F97DCBBD86A105000000000000F83F00'                                                             | TUPLE_INVALID_INPUT_SKETCH_BUFFER\]                          |
        | a truncated sketch                     | X'01030901000ACC9315F97DCBBD86A105000000000000F8'     | X'01030901000ACC9315F97DCBBD86A105000000000000F83F00'                                                             | TUPLE_INVALID_INPUT_SKETCH_BUFFER\]                          |
        | an invalid summary mode                | X'01030901000ACC9315F97DCBBD86A105000000000000F83F04' | X'01030901000ACC9315F97DCBBD86A105000000000000F83F00'                                                             | TUPLE_INVALID_INPUT_SKETCH_BUFFER\]                          |
        | an integer sketch                      | X'01030901000ACC9315F97DCBBD86A1050100000000'         | X'01030901000ACC9315F97DCBBD86A105000000000000F83F00'                                                             | TUPLE_INVALID_INPUT_SKETCH_BUFFER\]                          |
        | an integer sketch with several entries | X'01030901000ACC9315F97DCBBD86A105000000000000F83F00' | X'02030901000ACC93030000000000000015F97DCBBD86A1050100000000BA40B3C1DA06695D0300000000C397FC1281709D1E0200000000' | TUPLE_INVALID_INPUT_SKETCH_BUFFER\]                          |
        | a theta sketch on the left             | X'0104033D011ACC93022D0C35EE5BEFC8AE3EFA70D1DFA7AB80' | X'01030901000ACC9315F97DCBBD86A105000000000000F83F00'                                                             | TUPLE_INVALID_INPUT_SKETCH_BUFFER_FAMILY\].*received COMPACT |
        | a theta sketch on the right            | X'01030901000ACC9315F97DCBBD86A105000000000000F83F00' | X'0104033D011ACC93022D0C35EE5BEFC8AE3EFA70D1DFA7AB80'                                                             | TUPLE_INVALID_INPUT_SKETCH_BUFFER_FAMILY\].*received COMPACT |
        | an HLL sketch                          | X'01030901000ACC9315F97DCBBD86A105000000000000F83F00' | hll_sketch_agg(1)                                                                                                 | TUPLE_INVALID_INPUT_SKETCH_BUFFER_FAMILY\].*received HLL     |
        | integers                               | 1                                                     | 2                                                                                                                 | UNEXPECTED_INPUT_TYPE                                        |
        | strings                                | 'abc'                                                 | 'def'                                                                                                             | UNEXPECTED_INPUT_TYPE                                        |
        | a string on the right                  | X'01030901000ACC9315F97DCBBD86A105000000000000F83F00' | 'def'                                                                                                             | UNEXPECTED_INPUT_TYPE                                        |

  Rule: tuple_sketch_agg_double builds a sketch of keys with summaries

    Scenario Outline: Aggregation mode: <case>
      When query
        """
        SELECT hex(tuple_sketch_agg_double(<args>)) AS result
        FROM VALUES (1, 5.0D), (1, 1.0D), (2, 2.0D), (2, 3.0D), (3, 2.2D) AS tab(k, v)
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                 | args                            | result                                                                                                                                 |
        | sums by default      | k, v                            | 02030901000ACC93030000000000000015F97DCBBD86A105000000000000184000BA40B3C1DA06695D9A9999999999014000C397FC1281709D1E000000000000144000 |
        | sum                  | k, v, 12, 'sum'                 | 02030901000ACC93030000000000000015F97DCBBD86A105000000000000184000BA40B3C1DA06695D9A9999999999014000C397FC1281709D1E000000000000144000 |
        | min                  | k, v, 12, 'min'                 | 02030901000ACC93030000000000000015F97DCBBD86A105000000000000F03F01BA40B3C1DA06695D9A9999999999014001C397FC1281709D1E000000000000004001 |
        | max                  | k, v, 12, 'max'                 | 02030901000ACC93030000000000000015F97DCBBD86A105000000000000144002BA40B3C1DA06695D9A9999999999014002C397FC1281709D1E000000000000084002 |
        | alwaysone            | k, v, 12, 'alwaysone'           | 02030901000ACC93030000000000000015F97DCBBD86A105000000000000F03F03BA40B3C1DA06695D000000000000F03F03C397FC1281709D1E000000000000F03F03 |
        | mode in upper case   | k, v, 12, 'MAX'                 | 02030901000ACC93030000000000000015F97DCBBD86A105000000000000144002BA40B3C1DA06695D9A9999999999014002C397FC1281709D1E000000000000084002 |
        | constant expressions | k, v, 10 + 2, concat('s', 'um') | 02030901000ACC93030000000000000015F97DCBBD86A105000000000000184000BA40B3C1DA06695D9A9999999999014000C397FC1281709D1E000000000000144000 |

    Scenario Outline: Key type: <key>
      When query
        """
        SELECT hex(tuple_sketch_agg_double(<key>, 1.0D)) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | key                       | result                                             |
        | 1                         | 01030901000ACC9315F97DCBBD86A105000000000000F03F00 |
        | 1L                        | 01030901000ACC9315F97DCBBD86A105000000000000F03F00 |
        | 1Y                        | 01030901000ACC9385D2CEE5CAD7A37C000000000000F03F00 |
        | 1S                        | 01030901000ACC9385D2CEE5CAD7A37C000000000000F03F00 |
        | CAST(1 AS DECIMAL(20, 0)) | 01030901000ACC9385D2CEE5CAD7A37C000000000000F03F00 |
        | 1.5D                      | 01030901000ACC93114115368E63790F000000000000F03F00 |
        | CAST(1.5 AS FLOAT)        | 01030901000ACC93114115368E63790F000000000000F03F00 |
        | 0.0D                      | 01030901000ACC93E56B61EEC8804420000000000000F03F00 |
        | -0.0D                     | 01030901000ACC93E56B61EEC8804420000000000000F03F00 |
        | CAST('NaN' AS DOUBLE)     | 01030901000ACC93F5985ED64444880A000000000000F03F00 |
        | 'a'                       | 01030901000ACC9317C11D528507017B000000000000F03F00 |
        | X'61'                     | 01030901000ACC9317C11D528507017B000000000000F03F00 |
        | true                      | 01030901000ACC93A1E77FAC5ED7023C000000000000F03F00 |
        | DATE'2024-01-01'          | 01030901000ACC93ECB54284391D271C000000000000F03F00 |
        | array(1, 2)               | 01030901000ACC93F9E7651C9BE3D926000000000000F03F00 |
        | array(1S, 2S)             | 01030901000ACC93F9E7651C9BE3D926000000000000F03F00 |
        | array(1L, 2L)             | 01030901000ACC93AB6C590F07417D2E000000000000F03F00 |
        | array(1, NULL)            | 01030901000ACC9315F97DCBBD86A105000000000000F03F00 |
        | array(1.5D)               | 01030901000ACC935D9CAA2282E0F924000000000000F03F00 |
        | ''                        | 01030901000ECC93                                   |
        | X''                       | 01030901000ECC93                                   |
        | array()                   | 01030901000ECC93                                   |
        | NULL                      | 01030901000ECC93                                   |
        | CAST(NULL AS INT)         | 01030901000ECC93                                   |

    Scenario Outline: Datetime and interval keys are hashed as strings: <key>
      When query
        """
        SELECT hex(tuple_sketch_agg_double(<key>, 1.0D)) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | key                                    | result                                             |
        | TIMESTAMP'2024-01-01 00:00:00'         | 01030901000ACC93B32A995F1961755D000000000000F03F00 |
        | TIMESTAMP_NTZ'2024-01-01 00:00:00'     | 01030901000ACC93B32A995F1961755D000000000000F03F00 |
        | TIMESTAMP_NTZ'2024-01-01 00:00:00.120' | 01030901000ACC93A4BD87A39AA10D34000000000000F03F00 |
        | TIME'10:00:00'                         | 01030901000ACC93AA937F635D24AB15000000000000F03F00 |
        | INTERVAL '1' DAY                       | 01030901000ACC93470A1D2541590858000000000000F03F00 |
        | INTERVAL '1' YEAR                      | 01030901000ACC930359DBE742EE596E000000000000F03F00 |
        | INTERVAL '1 02:03' DAY TO MINUTE       | 01030901000ACC937173A2144DE65668000000000000F03F00 |

    Scenario: Timestamp keys are hashed in the session time zone
      Given config spark.sql.session.timeZone = Asia/Tokyo
      When query
        """
        SELECT hex(tuple_sketch_agg_double(TIMESTAMP'2024-01-01 00:00:00Z', 1.0D)) AS result
        """
      Then query result
        | result                                             |
        | 01030901000ACC93E5CBED4966C5FB65000000000000F03F00 |

    Scenario: Timestamp keys in a window
      When query
        """
        SELECT id, tuple_sketch_estimate_double(
          tuple_sketch_agg_double(ts, 1.0D) OVER (ORDER BY id)
        ) AS estimate
        FROM VALUES
          (1, TIMESTAMP'2024-01-01 00:00:00'),
          (2, TIMESTAMP'2024-01-01 00:00:00'),
          (3, TIMESTAMP'2024-01-02 00:00:00') AS tab(id, ts)
        """
      Then query result ordered
        | id | estimate |
        | 1  | 1.0      |
        | 2  | 1.0      |
        | 3  | 2.0      |

    Scenario Outline: Summary value: <summary>
      When query
        """
        SELECT hex(tuple_sketch_agg_double(1, <summary>)) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | summary                    | result                                             |
        | 1                          | 01030901000ACC9315F97DCBBD86A105000000000000F03F00 |
        | 1.5                        | 01030901000ACC9315F97DCBBD86A105000000000000F83F00 |
        | CAST(1.5 AS FLOAT)         | 01030901000ACC9315F97DCBBD86A105000000000000F83F00 |
        | '1.5'                      | 01030901000ACC9315F97DCBBD86A105000000000000F83F00 |
        | -0.0D                      | 01030901000ACC9315F97DCBBD86A105000000000000000000 |
        | CAST('Infinity' AS DOUBLE) | 01030901000ACC9315F97DCBBD86A105000000000000F07F00 |
        | CAST('NaN' AS DOUBLE)      | 01030901000ACC9315F97DCBBD86A105000000000000F87F00 |
        | NULL                       | 01030901000ECC93                                   |

    Scenario: Malformed summaries are ignored without ANSI mode
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT hex(tuple_sketch_agg_double(k, v)) AS result
        FROM VALUES (1, 'x'), (2, '1.5') AS tab(k, v)
        """
      Then query result
        | result                                             |
        | 01030901000ACC93C397FC1281709D1E000000000000F83F00 |

    Scenario: Malformed summaries are ignored in a window without ANSI mode
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT k, tuple_sketch_estimate_double(
          tuple_sketch_agg_double(k, v) OVER (ORDER BY k)
        ) AS estimate
        FROM VALUES (1, 'x'), (2, '1.5') AS tab(k, v)
        """
      Then query result ordered
        | k | estimate |
        | 1 | 0.0      |
        | 2 | 1.0      |

    Scenario: Malformed summaries excluded by a filter do not fail
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT g, tuple_sketch_estimate_double(
          tuple_sketch_agg_double(k, v) FILTER (WHERE k > 1)
        ) AS estimate
        FROM VALUES ('a', 1, 'x'), ('a', 2, '1.5'), ('b', 3, '2') AS tab(g, k, v)
        GROUP BY g
        ORDER BY g
        """
      Then query result ordered
        | g | estimate |
        | a | 1.0      |
        | b | 1.0      |

    Scenario: Summaries overflow to infinity
      When query
        """
        SELECT tuple_sketch_summary_double(tuple_sketch_agg_double(k, v)) AS result
        FROM VALUES (1, 1.7E308D), (1, 1.7E308D) AS tab(k, v)
        """
      Then query result
        | result   |
        | Infinity |

    Scenario Outline: NaN summaries with mode <mode>
      When query
        """
        SELECT hex(tuple_sketch_agg_double(k, v, 12, '<mode>')) AS result
        FROM VALUES (1, CAST('NaN' AS DOUBLE)), (1, 2.0D), (2, CAST('NaN' AS DOUBLE)) AS tab(k, v)
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | mode      | result                                                                                               |
        | sum       | 02030901000ACC93020000000000000015F97DCBBD86A105000000000000F87F00C397FC1281709D1E000000000000F87F00 |
        | min       | 02030901000ACC93020000000000000015F97DCBBD86A105000000000000004001C397FC1281709D1E000000000000F07F01 |
        | max       | 02030901000ACC93020000000000000015F97DCBBD86A105000000000000004002C397FC1281709D1E000000000000F0FF02 |
        | alwaysone | 02030901000ACC93020000000000000015F97DCBBD86A105000000000000F03F03C397FC1281709D1E000000000000F03F03 |

    Scenario: Duplicates, DISTINCT and FILTER
      When query
        """
        SELECT
          tuple_sketch_summary_double(tuple_sketch_agg_double(k, v)) AS all_rows,
          tuple_sketch_summary_double(tuple_sketch_agg_double(DISTINCT k, v)) AS distinct_rows,
          tuple_sketch_summary_double(tuple_sketch_agg_double(k, v) FILTER (WHERE v > 1)) AS filtered_rows
        FROM VALUES (1, 1.0D), (1, 1.0D), (1, 2.0D), (2, 5.0D), (2, 5.0D), (NULL, 1.0D), (3, NULL) AS tab(k, v)
        """
      Then query result
        | all_rows | distinct_rows | filtered_rows |
        | 14.0     | 8.0           | 12.0          |

    Scenario: DISTINCT with FILTER, reversed and repeated arguments
      When query
        """
        SELECT
          tuple_sketch_summary_double(tuple_sketch_agg_double(DISTINCT k, v) FILTER (WHERE v > 1)) AS filtered,
          tuple_sketch_summary_double(tuple_sketch_agg_double(DISTINCT v, k)) AS reversed,
          tuple_sketch_summary_double(tuple_sketch_agg_double(v, v)) AS repeated
        FROM VALUES (1, 1), (1, 1), (1, 2), (1, 2) AS tab(k, v)
        """
      Then query result
        | filtered | reversed | repeated |
        | 2.0      | 2.0      | 6.0      |

    Scenario: DISTINCT treats equal floating-point keys as one
      When query
        """
        SELECT tuple_sketch_summary_double(tuple_sketch_agg_double(DISTINCT k, 1.0D)) AS result
        FROM VALUES (0.0D), (-0.0D), (CAST('NaN' AS DOUBLE)), (CAST('NaN' AS DOUBLE)), (NULL) AS tab(k)
        """
      Then query result
        | result |
        | 2.0    |

    Scenario: DISTINCT applies across partitions
      When query
        """
        SELECT
          tuple_sketch_summary_double(tuple_sketch_agg_double(DISTINCT id % 5, 1.0D)) AS int_keys,
          tuple_sketch_summary_double(tuple_sketch_agg_double(DISTINCT string(id % 5), id % 2)) AS string_keys,
          tuple_sketch_summary_double(tuple_sketch_agg_double(DISTINCT array(id % 5), 1.0D)) AS array_keys
        FROM range(0, 100, 1, 4)
        """
      Then query result
        | int_keys | string_keys | array_keys |
        | 5.0      | 5.0         | 5.0        |

    Scenario: Groups with only nulls give empty sketches
      When query
        """
        SELECT g, hex(tuple_sketch_agg_double(k, v)) AS result
        FROM VALUES (1, 1, 1.0D), (1, 2, 2.0D), (2, NULL, 1.0D), (3, 1, NULL) AS tab(g, k, v)
        GROUP BY g
        ORDER BY g
        """
      Then query result ordered
        | g | result                                                                                               |
        | 1 | 02030901000ACC93020000000000000015F97DCBBD86A105000000000000F03F00C397FC1281709D1E000000000000004000 |
        | 2 | 01030901000ECC93                                                                                     |
        | 3 | 01030901000ECC93                                                                                     |

    Scenario: Empty input
      When query
        """
        SELECT
          hex(s) AS sketch,
          tuple_sketch_estimate_double(s) AS estimate,
          tuple_sketch_theta_double(s) AS theta,
          tuple_sketch_summary_double(s) AS sum,
          tuple_sketch_summary_double(s, 'min') AS min,
          tuple_sketch_summary_double(s, 'max') AS max
        FROM (SELECT tuple_sketch_agg_double(k, v) AS s FROM VALUES (1, 5.0D), (1, 1.0D), (2, 2.0D), (2, 3.0D), (3, 2.2D) AS tab(k, v) WHERE false)
        """
      Then query result
        | sketch           | estimate | theta | sum | min | max |
        | 01030901000ECC93 | 0.0      | 1.0   | 0.0 | 0.0 | 0.0 |

    Scenario: Growing window frame
      When query
        """
        SELECT v, tuple_sketch_summary_double(tuple_sketch_agg_double(k, v) OVER (
          ORDER BY v ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        )) AS result
        FROM VALUES (1, 5.0D), (1, 1.0D), (2, 2.0D), (2, 3.0D), (3, 2.2D) AS tab(k, v)
        ORDER BY v
        """
      Then query result ordered
        | v   | result |
        | 1.0 | 1.0    |
        | 2.0 | 3.0    |
        | 2.2 | 5.2    |
        | 3.0 | 8.2    |
        | 5.0 | 13.2   |

    Scenario Outline: Sliding window frame: <mode> <frame>
      When query
        """
        SELECT id, tuple_sketch_summary_double(
          tuple_sketch_agg_double(k, v, 12, '<mode>') OVER (ORDER BY id <frame>)
        ) AS result
        FROM VALUES
          (1, 1, 1.0D), (2, 1, 4.0D), (3, 1, NULL), (4, 2, 2.0D), (5, 1, 3.0D), (6, 1, 5.0D)
          AS tab(id, k, v)
        ORDER BY id
        """
      Then query result ordered
        | id | result |
        | 1  | <r1>   |
        | 2  | <r2>   |
        | 3  | <r3>   |
        | 4  | <r4>   |
        | 5  | <r5>   |
        | 6  | <r6>   |

      Examples:
        | frame                                            | mode | r1   | r2   | r3   | r4  | r5   | r6   |
        | ROWS BETWEEN 1 PRECEDING AND CURRENT ROW         | sum  | 1.0  | 5.0  | 4.0  | 2.0 | 5.0  | 8.0  |
        | ROWS BETWEEN 1 PRECEDING AND CURRENT ROW         | min  | 1.0  | 1.0  | 4.0  | 2.0 | 5.0  | 3.0  |
        | ROWS BETWEEN 1 PRECEDING AND CURRENT ROW         | max  | 1.0  | 4.0  | 4.0  | 2.0 | 5.0  | 5.0  |
        | ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING         | sum  | 5.0  | 5.0  | 6.0  | 5.0 | 10.0 | 8.0  |
        | ROWS BETWEEN 3 PRECEDING AND 2 PRECEDING         | sum  | 0.0  | 0.0  | 1.0  | 5.0 | 4.0  | 2.0  |
        | ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING | sum  | 14.0 | 10.0 | 10.0 | 8.0 | 5.0  | 0.0  |
        | RANGE BETWEEN 2 PRECEDING AND CURRENT ROW        | sum  | 1.0  | 5.0  | 5.0  | 6.0 | 5.0  | 10.0 |

    Scenario: Sliding window frame in estimation mode
      When query
        """
        SELECT count(*) AS count, count(DISTINCT e) > 1 AS varies, min(t) < 1 AS estimated
        FROM (
          SELECT tuple_sketch_estimate_double(s) AS e, tuple_sketch_theta_double(s) AS t
          FROM (
            SELECT tuple_sketch_agg_double(id, 1.0D, 5) OVER (
              ORDER BY id ROWS BETWEEN 99 PRECEDING AND CURRENT ROW
            ) AS s
            FROM range(300)
          )
        )
        """
      Then query result
        | count | varies | estimated |
        | 300   | true   | true      |

    Scenario Outline: DISTINCT trims the sketch like other calls: <count> keys in <partitions> partitions
      When query
        """
        SELECT
          tuple_sketch_estimate_double(d) AS estimate,
          tuple_sketch_summary_double(d) AS summary,
          tuple_sketch_estimate_double(d) = tuple_sketch_estimate_double(s) AS same
        FROM (
          SELECT
            tuple_sketch_agg_double(DISTINCT id % <count>, 1.0D, 5) AS d,
            tuple_sketch_agg_double(id % <count>, 1.0D, 5) AS s
          FROM range(0, <count> * 3, 1, <partitions>)
        )
        """
      Then query result
        | estimate   | summary   | same |
        | <estimate> | <summary> | true |

      Examples:
        | count | partitions | estimate           | summary |
        | 32    | 3          | 32.0               | 32.0    |
        | 33    | 3          | 32.453883117012204 | 32.0    |
        | 1280  | 3          | 1147.5191642313014 | 32.0    |

    Scenario: DISTINCT trims the sketch of each group
      When query
        """
        SELECT
          g,
          tuple_sketch_estimate_double(s) AS estimate,
          tuple_sketch_summary_double(s) AS summary
        FROM (
          SELECT id % 2 AS g, tuple_sketch_agg_double(DISTINCT id, 1.0D, 5) AS s
          FROM range(0, 66, 1, 3)
          GROUP BY id % 2
        )
        ORDER BY g
        """
      Then query result ordered
        | g | estimate           | summary |
        | 0 | 32.453883117012204 | 32.0    |
        | 1 | 32.83005489030682  | 32.0    |

    Scenario: Default arguments in column names
      When query
        """
        SELECT hex(tuple_sketch_agg_double(k, v, 5)), tuple_sketch_summary_double(tuple_sketch_agg_double(DISTINCT k, v, 5))
        FROM VALUES (1, 5.0D), (1, 1.0D), (2, 2.0D), (2, 3.0D), (3, 2.2D) AS tab(k, v)
        """
      Then query result
        | hex(tuple_sketch_agg_double(k, v, 5, sum))                                                                                             | tuple_sketch_summary_double(tuple_sketch_agg_double(DISTINCT k, v, 5, sum), sum) |
        | 02030901000ACC930300000000000000C397FC1281709D1E00000000000014400015F97DCBBD86A105000000000000184000BA40B3C1DA06695D9A9999999999014000 | 13.2                                                                             |

    Scenario Outline: Estimation: <keys> keys in <partitions> partitions with lgNomEntries <lg>
      When query
        """
        SELECT tuple_sketch_estimate_double(s) AS estimate, tuple_sketch_theta_double(s) AS theta, tuple_sketch_summary_double(s) AS sum
        FROM (SELECT tuple_sketch_agg_double(id, 1.0D, <lg>) AS s FROM range(0, <keys>, 1, <partitions>))
        """
      Then query result
        | estimate   | theta   | sum   |
        | <estimate> | <theta> | <sum> |

      Examples:
        | lg | keys   | partitions | estimate           | theta                | sum    |
        | 4  | 16     | 3          | 16.0               | 1.0                  | 16.0   |
        | 4  | 17     | 3          | 16.226941558506102 | 0.9860145205004981   | 16.0   |
        | 4  | 5000   | 3          | 5600.788438380673  | 0.002856740649290798 | 16.0   |
        | 5  | 33     | 1          | 33.0               | 1.0                  | 33.0   |
        | 5  | 33     | 3          | 32.453883117012204 | 0.9860145205004981   | 32.0   |
        | 5  | 100    | 1          | 143.0592520628264  | 0.3564956426418521   | 51.0   |
        | 5  | 5000   | 3          | 4973.284181269331  | 0.006434379945654471 | 32.0   |
        | 12 | 5000   | 3          | 4983.635607474974  | 0.8218899459375388   | 4096.0 |
        | 12 | 100000 | 3          | 98045.91060164096  | 0.04177634717109197  | 4096.0 |

    Scenario Outline: The smallest sketch size with <count> keys in <partitions> partitions
      When query
        """
        SELECT
          tuple_sketch_estimate_double(s) AS estimate,
          tuple_sketch_summary_double(s) AS summary
        FROM (
          SELECT tuple_sketch_agg_double(id, 1.0D, 4) AS s
          FROM range(0, <count>, 1, <partitions>)
        )
        """
      Then query result
        | estimate   | summary   |
        | <estimate> | <summary> |

      Examples:
        | count | partitions | estimate           | summary |
        | 17    | 1          | 17.0               | 17.0    |
        | 17    | 3          | 16.226941558506102 | 16.0    |
        | 30    | 1          | 30.0               | 30.0    |
        | 48    | 1          | 64.56892533464601  | 19.0    |
        | 48    | 3          | 61.88501267014651  | 16.0    |
        | 640   | 1          | 553.1602088365893  | 16.0    |

    Scenario: The smallest sketch size in a sliding window frame
      When query
        """
        SELECT id, tuple_sketch_estimate_double(s) AS estimate, tuple_sketch_summary_double(s) AS summary
        FROM (
          SELECT id, tuple_sketch_agg_double(id, 1.0D, 4) OVER (
            ORDER BY id ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING
          ) AS s
          FROM range(-1, 48, 1, 1)
        )
        WHERE id IN (-1, 30)
        """
      Then query result ordered
        | id | estimate          | summary |
        | -1 | 64.56892533464601 | 19.0    |
        | 30 | 17.0              | 17.0    |

    Scenario Outline: tuple_sketch_agg_double rejects <case>
      When query
        """
        SELECT tuple_sketch_agg_double(<args>)
        FROM VALUES (1, 5.0D), (1, 1.0D), (2, 2.0D), (2, 3.0D), (3, 2.2D) AS tab(k, v)
        """
      Then query error <error>

      Examples:
        | case                           | args                | error                                                     |
        | lgNomEntries below the minimum | k, v, 3             | SKETCH_INVALID_LG_NOM_ENTRIES                             |
        | lgNomEntries above the maximum | k, v, 27            | SKETCH_INVALID_LG_NOM_ENTRIES                             |
        | null lgNomEntries              | k, v, NULL          | UNEXPECTED_NULL                                           |
        | non-constant lgNomEntries      | k, v, k             | NON_FOLDABLE_INPUT                                        |
        | boolean lgNomEntries           | k, v, true          | UNEXPECTED_INPUT_TYPE                                     |
        | unknown mode                   | k, v, 12, 'avg'     | TUPLE_INVALID_SKETCH_MODE                                 |
        | null mode                      | k, v, 12, NULL      | UNEXPECTED_NULL                                           |
        | non-constant mode              | k, v, 12, string(k) | NON_FOLDABLE_INPUT                                        |
        | an array of strings as key     | array('a'), v       | UNEXPECTED_INPUT_TYPE                                     |
        | a map as key                   | map(1, 2), v        | UNEXPECTED_INPUT_TYPE                                     |
        | a boolean summary              | k, true             | UNEXPECTED_INPUT_TYPE                                     |
        | a malformed summary            | k, 'x'              | (CAST_INVALID_INPUT\|[Cc]annot cast)                      |
        | a missing summary              | k                   | (REQUIRED_PARAMETER_NOT_FOUND\|requires 2 to 4 arguments) |
        | too many arguments             | k, v, 12, 'sum', 1  | (WRONG_NUM_ARGS\|requires 2 to 4 arguments)               |

    Scenario Outline: tuple_sketch_agg_double casts lgNomEntries <size> without ANSI mode
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT
          tuple_sketch_estimate_double(tuple_sketch_agg_double(id, 1.0D, <size>))
          = tuple_sketch_estimate_double(tuple_sketch_agg_double(id, 1.0D, 5)) AS result
        FROM range(0, 1000, 1, 1)
        """
      Then query result
        | result |
        | true   |

      Examples:
        | size         |
        | 4294967301   |
        | 4294967301BD |
        | 5.9D         |
        | '5.9'        |
        | ' 5 '        |

    Scenario Outline: tuple_sketch_agg_double rejects lgNomEntries <size> with ANSI mode <ansi>
      Given config spark.sql.ansi.enabled = <ansi>
      When query
        """
        SELECT tuple_sketch_agg_double(id, 1.0D, <size>) FROM range(1)
        """
      Then query error <error>

      Examples:
        | size                  | ansi  | error                                |
        | 'x'                   | false | UNEXPECTED_NULL                      |
        | '4294967301'          | false | UNEXPECTED_NULL                      |
        | 1e10D                 | false | SKETCH_INVALID_LG_NOM_ENTRIES        |
        | CAST('NaN' AS DOUBLE) | false | SKETCH_INVALID_LG_NOM_ENTRIES        |
        | true                  | false | UNEXPECTED_INPUT_TYPE                |
        | 4294967301            | true  | (CAST_OVERFLOW\|[Cc]an't cast)       |
        | '5.9'                 | true  | (CAST_INVALID_INPUT\|[Cc]annot cast) |

  Rule: tuple_sketch_estimate_double, tuple_sketch_theta_double and tuple_sketch_summary_double read sketches

    Scenario Outline: Read: <case>
      When query
        """
        SELECT
          tuple_sketch_estimate_double(s) AS estimate,
          tuple_sketch_theta_double(s) AS theta,
          tuple_sketch_summary_double(s) AS sum,
          tuple_sketch_summary_double(s, 'min') AS min,
          tuple_sketch_summary_double(s, 'MAX') AS max,
          tuple_sketch_summary_double(s, 'alwaysone') AS count
        FROM VALUES (<sketch>) AS tab(s)
        """
      Then query result
        | estimate   | theta   | sum   | min   | max   | count   |
        | <estimate> | <theta> | <sum> | <min> | <max> | <count> |

      Examples:
        | case                  | sketch                                                                                                  | estimate | theta               | sum  | min  | max  | count |
        | a single entry        | X'01030901000ACC9315F97DCBBD86A105000000000000F83F00'                                                   | 1.0      | 1.0                 | 1.5  | 1.5  | 1.5  | 1.0   |
        | an empty sketch       | X'01030901000ECC93'                                                                                     | 0.0      | 1.0                 | 0.0  | 0.0  | 0.0  | 0.0   |
        | theta without entries | X'03030901000ACC9300000000000000009BA3841106DDC91B'                                                     | 0.0      | 0.21709788128194873 | 0.0  | 0.0  | 0.0  | 0.0   |
        | a NaN summary         | X'02030901000ACC93020000000000000015F97DCBBD86A105000000000000F87F00C397FC1281709D1E000000000000004000' | 2.0      | 1.0                 | NaN  | NaN  | NaN  | 2.0   |
        | a null sketch         | CAST(NULL AS BINARY)                                                                                    | NULL     | NULL                | NULL | NULL | NULL | NULL  |

    Scenario: Results are nullable only for nullable sketches
      When query
        """
        SELECT
          tuple_sketch_agg_double(k, v) AS sketch,
          tuple_sketch_estimate_double(tuple_sketch_agg_double(k, v)) AS estimate,
          tuple_sketch_theta_double(tuple_sketch_agg_double(k, v)) AS theta,
          tuple_sketch_summary_double(tuple_sketch_agg_double(k, v)) AS summary,
          tuple_sketch_estimate_double(CAST(NULL AS BINARY)) AS null_estimate
        FROM VALUES (1, 5.0D), (1, 1.0D), (2, 2.0D), (2, 3.0D), (3, 2.2D) AS tab(k, v)
        """
      Then query schema
        """
        root
         |-- sketch: binary (nullable = false)
         |-- estimate: double (nullable = false)
         |-- theta: double (nullable = false)
         |-- summary: double (nullable = false)
         |-- null_estimate: double (nullable = true)
        """

    Scenario Outline: tuple_sketch_agg_double validates <case> without input rows
      When query
        """
        SELECT tuple_sketch_agg_double(<args>)<window>
        FROM VALUES (1, 5.0D, 'sum') AS tab(k, v, m)
        WHERE k > 1
        <group>
        """
      Then query error <error>

      Examples:
        | case                           | args                           | window            | group      | error                         |
        | an unknown mode                | k, v, 12, 'avg'                |                   | GROUP BY k | TUPLE_INVALID_SKETCH_MODE     |
        | an unknown mode in a window    | k, v, 12, 'avg'                | OVER (ORDER BY k) |            | TUPLE_INVALID_SKETCH_MODE     |
        | a foldable unknown mode        | k, v, 12, concat('a', 'vg')    |                   | GROUP BY k | TUPLE_INVALID_SKETCH_MODE     |
        | a null mode                    | k, v, 12, CAST(NULL AS STRING) |                   | GROUP BY k | UNEXPECTED_NULL               |
        | a mode that reads a column     | k, v, 12, if(false, m, 'sum')  |                   | GROUP BY k | NON_FOLDABLE_INPUT            |
        | a mode from a subquery         | k, v, 12, (SELECT 'sum')       |                   | GROUP BY k | NON_FOLDABLE_INPUT            |
        | lgNomEntries above the maximum | k, v, 27                       |                   | GROUP BY k | SKETCH_INVALID_LG_NOM_ENTRIES |
        | lgNomEntries in a window       | k, v, 27                       | OVER (ORDER BY k) |            | SKETCH_INVALID_LG_NOM_ENTRIES |
        | a null lgNomEntries            | k, v, CAST(NULL AS INT)        |                   | GROUP BY k | UNEXPECTED_NULL               |
        | a non-constant lgNomEntries    | k, v, k                        |                   | GROUP BY k | NON_FOLDABLE_INPUT            |

    Scenario Outline: tuple_sketch_summary_double validates <case> without input rows
      When query
        """
        SELECT tuple_sketch_summary_double(s, <mode>)
        FROM VALUES (X'01030901000ECC93', 'sum') AS tab(s, m)
        WHERE m = 'max'
        """
      Then query error <error>

      Examples:
        | case                       | mode                 | error                     |
        | an unknown mode            | 'avg'                | TUPLE_INVALID_SKETCH_MODE |
        | a foldable unknown mode    | concat('a', 'vg')    | TUPLE_INVALID_SKETCH_MODE |
        | a null mode                | NULL                 | UNEXPECTED_NULL           |
        | a typed null mode          | CAST(NULL AS STRING) | UNEXPECTED_NULL           |
        | a non-constant mode        | m                    | NON_FOLDABLE_INPUT        |
        | a mode that reads a column | if(false, m, 'sum')  | NON_FOLDABLE_INPUT        |
        | a mode from a subquery     | (SELECT 'sum')       | NON_FOLDABLE_INPUT        |

    Scenario Outline: The sketch size and mode can depend on the query time: <condition>
      When query
        """
        SELECT
          tuple_sketch_summary_double(s, if(<condition>, 'max', 'avg')) AS max,
          tuple_sketch_summary_double(s, if(<condition>, 'min', 'avg')) AS min
        FROM (
          SELECT tuple_sketch_agg_double(
            k, v, if(<condition>, 12, 99), if(<condition>, 'sum', 'avg')
          ) AS s
          FROM VALUES (1, 1.0D), (1, 2.0D), (2, 5.0D) AS tab(k, v)
        )
        """
      Then query result
        | max | min |
        | 5.0 | 3.0 |

      Examples:
        | condition                                              |
        | current_date() > DATE'2020-01-01'                      |
        | year(current_date()) > 2020                            |
        | now() > TIMESTAMP'2020-01-01 00:00:00'                 |
        | current_timestamp() > TIMESTAMP'2020-01-01 00:00:00'   |
        | localtimestamp() > TIMESTAMP_NTZ'2020-01-01 00:00:00'  |
        | unix_timestamp() > 0                                   |

    Scenario Outline: The sketch size and mode cannot be random: <mode>
      When query
        """
        SELECT tuple_sketch_agg_double(id, 1.0D, 12, <mode>) FROM range(1)
        """
      Then query error <error>

      Examples:
        | mode                                                | error                     |
        | if(rand() >= 0, 'max', 'min')                       | NON_FOLDABLE_INPUT        |
        | if(uuid() IS NULL, 'max', 'min')                    | NON_FOLDABLE_INPUT        |
        | if(current_date() < DATE'2020-01-01', 'max', 'avg') | TUPLE_INVALID_SKETCH_MODE |

    Scenario: The sketch size and mode can be foldable expressions
      When query
        """
        SELECT
          tuple_sketch_summary_double(s, concat('m', 'ax')) AS max,
          tuple_sketch_summary_double(s, lower('MIN')) AS min
        FROM (
          SELECT tuple_sketch_agg_double(k, v, 5 + 5, concat('s', 'um')) AS s
          FROM VALUES (1, 1.0D), (1, 2.0D), (2, 5.0D) AS tab(k, v)
        )
        """
      Then query result
        | max | min |
        | 5.0 | 3.0 |

    Scenario Outline: Invalid call: <call>
      When query
        """
        SELECT <call> FROM range(1)
        """
      Then query error <error>

      Examples:
        | call                                                                                | error                                                        |
        | tuple_sketch_estimate_double(X'')                                                   | TUPLE_INVALID_INPUT_SKETCH_BUFFER\]                          |
        | tuple_sketch_estimate_double(X'01030901000ACC9315F97DCBBD86A1050100000000')         | TUPLE_INVALID_INPUT_SKETCH_BUFFER\]                          |
        | tuple_sketch_estimate_double(X'0104033D011ACC93022D0C35EE5BEFC8AE3EFA70D1DFA7AB80') | TUPLE_INVALID_INPUT_SKETCH_BUFFER_FAMILY\].*received COMPACT |
        | tuple_sketch_estimate_double('abc')                                                 | UNEXPECTED_INPUT_TYPE                                        |
        | tuple_sketch_estimate_double()                                                      | (WRONG_NUM_ARGS\|requires 1)                                 |
        | tuple_sketch_theta_double(X'')                                                      | TUPLE_INVALID_INPUT_SKETCH_BUFFER\]                          |
        | tuple_sketch_theta_double(X'01030901000ACC9315F97DCBBD86A1050100000000')            | TUPLE_INVALID_INPUT_SKETCH_BUFFER\]                          |
        | tuple_sketch_theta_double(X'0104033D011ACC93022D0C35EE5BEFC8AE3EFA70D1DFA7AB80')    | TUPLE_INVALID_INPUT_SKETCH_BUFFER_FAMILY\].*received COMPACT |
        | tuple_sketch_theta_double('abc')                                                    | UNEXPECTED_INPUT_TYPE                                        |
        | tuple_sketch_theta_double()                                                         | (WRONG_NUM_ARGS\|requires 1)                                 |
        | tuple_sketch_summary_double(X'')                                                    | TUPLE_INVALID_INPUT_SKETCH_BUFFER\]                          |
        | tuple_sketch_summary_double(X'01030901000ACC9315F97DCBBD86A1050100000000')          | TUPLE_INVALID_INPUT_SKETCH_BUFFER\]                          |
        | tuple_sketch_summary_double(X'0104033D011ACC93022D0C35EE5BEFC8AE3EFA70D1DFA7AB80')  | TUPLE_INVALID_INPUT_SKETCH_BUFFER_FAMILY\].*received COMPACT |
        | tuple_sketch_summary_double('abc')                                                  | UNEXPECTED_INPUT_TYPE                                        |
        | tuple_sketch_summary_double()                                                       | (WRONG_NUM_ARGS\|requires 1)                                 |
        | tuple_sketch_summary_double(X'01030901000ECC93', 'avg')                             | TUPLE_INVALID_SKETCH_MODE                                    |
        | tuple_sketch_summary_double(CAST(NULL AS BINARY), 'avg')                            | TUPLE_INVALID_SKETCH_MODE                                    |
        | tuple_sketch_summary_double(X'01030901000ECC93', NULL)                              | UNEXPECTED_NULL                                              |
        | tuple_sketch_summary_double(X'01030901000ECC93', 1)                                 | UNEXPECTED_INPUT_TYPE                                        |
        | tuple_sketch_summary_double(X'01030901000ECC93', string(id))                        | NON_FOLDABLE_INPUT                                           |
