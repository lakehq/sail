# SPDX-License-Identifier: Apache-2.0

Feature: comparison of boolean and string values

  Rule: The string is read as a boolean

    Scenario Outline: Compare a boolean with a string: <condition>
      When query
        """
        SELECT <condition> AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | condition                        | result |
        | true = 'true'                    | true   |
        | 'true' = true                    | true   |
        | true = ' Yes '                   | true   |
        | false = '0'                      | true   |
        | true != 'f'                      | true   |
        | true > 'false'                   | true   |
        | true <=> 'false'                 | false  |
        | true <=> CAST(NULL AS STRING)    | false  |
        | true = CAST(NULL AS STRING)      | NULL   |
        | true BETWEEN 'false' AND 'true'  | true   |
        | true IN ('no', 'yes')            | true   |
        | 'yes' IN (false, true)           | true   |

    Scenario: Compare a boolean column with a string column
      When query
        """
        SELECT a, b, a = b AS result
        FROM VALUES (1, true, 'true'), (2, false, 'yes'), (3, true, NULL), (4, NULL, 'true') AS t(id, a, b)
        ORDER BY id
        """
      Then query result ordered
        | a     | b    | result |
        | true  | true | true   |
        | false | yes  | false  |
        | true  | NULL | NULL   |
        | NULL  | true | NULL   |

    Scenario: Filter a boolean column by a string
      When query
        """
        SELECT id FROM VALUES (1, true), (2, false), (3, NULL) AS t(id, a) WHERE a = 'true'
        """
      Then query result
        | id |
        | 1  |

    Scenario: Join a boolean column with a string column
      When query
        """
        SELECT x, y
        FROM VALUES (true), (false) AS a(x) JOIN VALUES ('t'), ('n') AS b(y) ON x = y
        """
      Then query result
        | x     | y |
        | true  | t |
        | false | n |

  Rule: A string that is not a boolean

    Scenario: Invalid string in ANSI mode is an error
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT true = 'abc' AS result
        """
      Then query error .*

    Scenario: Invalid string without ANSI mode is NULL
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT true = 'abc' AS a, 'abc' <=> true AS b, true BETWEEN 'false' AND 'abc' AS c
        """
      Then query result
        | a    | b     | c    |
        | NULL | false | NULL |
