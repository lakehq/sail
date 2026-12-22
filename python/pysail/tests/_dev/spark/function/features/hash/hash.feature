# SPDX-License-Identifier: Apache-2.0

Feature: hash() returns murmur3 hash

  Rule: Basic usage

    Scenario Outline: Basic usage: <case>
      When query
        """
        SELECT hash(<args>) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case               | args      | result      |
        | hash integer       | 42        | 29417773    |
        | hash string        | 'hello'   | -1008564952 |
        | hash multiple args | 1, 'a', 2 | -355304976  |

  Rule: Data types

    Scenario Outline: Hash of <type>
      When query
        """
        SELECT hash(<value>) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | type                            | value                                 | result      |
        | a decimal that fits in a long   | 1.5                                   | -18083236   |
        | a negative decimal              | -1.5                                  | 1243247839  |
        | the largest decimal as a long   | CAST(1.5 AS DECIMAL(18, 2))           | -2056712946 |
        | a decimal wider than a long     | CAST(1.5 AS DECIMAL(20, 2))           | -339019914  |
        | a negative wide decimal         | CAST(-1.5 AS DECIMAL(20, 2))          | -690534446  |
        | a wide decimal of zero          | CAST(0 AS DECIMAL(38, 0))             | -783713497  |
        | a wide decimal with a sign byte | CAST(128 AS DECIMAL(20, 0))           | -544401882  |
        | an array                        | array(1, 2)                           | -222940379  |
        | an empty array                  | array()                               | 42          |
        | an array with NULL              | array(1, NULL, 2)                     | -222940379  |
        | an array of strings             | array('a', 'bc')                      | 204370463   |
        | a nested array                  | array(array(1), array(2, 3))          | -912918097  |
        | a struct                        | struct(1, 'a')                        | -936062819  |
        | a struct with NULL              | struct(1, CAST(NULL AS STRING), 2.5)  | 980878072   |
        | an array of structs             | array(struct(1, 'a'), struct(2, 'b')) | -1706464220 |
        | an array followed by NULL       | array(array('a')), NULL               | 1485273170  |
        | an array between other values   | 'Spark', array(123), 2                | -1321691492 |
        | a day-time interval             | INTERVAL '1' DAY                      | 892267096   |
        | a year-month interval           | INTERVAL '1' MONTH                    | -559580957  |

    Scenario: Hash of nested columns
      When query
        """
        SELECT id, hash(a) AS a, hash(s) AS s, hash(a, s) AS a_s
        FROM VALUES
          (1, array(1, 2), struct(1, 'x')),
          (2, NULL, struct(2, 'y')),
          (3, array(3), NULL)
          AS t(id, a, s)
        ORDER BY id
        """
      Then query result ordered
        | id | a           | s           | a_s         |
        | 1  | -222940379  | -1305545736 | -1800337194 |
        | 2  | 42          | 325697133   | 325697133   |
        | 3  | -1823081949 | 42          | -1823081949 |

  Rule: Null handling

    Scenario: hash null input
      When query
        """
        SELECT hash(CAST(NULL AS INT)) AS result
        """
      Then query result
        | result |
        | 42     |

  @function(nullability)
  Rule: Output schema

    Scenario: a non-null literal yields a non-nullable integer
      When query
        """
        SELECT hash('a') AS result
        """
      Then query schema
        """
        root
         |-- result: integer (nullable = false)
        """

    Scenario: a non-null column yields a non-nullable integer
      When query
        """
        SELECT hash(id) AS result FROM range(3)
        """
      Then query schema
        """
        root
         |-- result: integer (nullable = false)
        """

    Scenario: a nullable column: hash is still non-nullable (hash of NULL is defined)
      When query
        """
        SELECT hash(c) AS result FROM VALUES ('a'), (CAST(NULL AS STRING)) AS t(c)
        """
      Then query schema
        """
        root
         |-- result: integer (nullable = false)
        """
