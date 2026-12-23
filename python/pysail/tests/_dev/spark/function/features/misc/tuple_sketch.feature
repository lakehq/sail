# SPDX-License-Identifier: Apache-2.0

# The sketches are produced by `tuple_sketch_agg_double` in Spark 4.3.0.
@function(sketch)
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
