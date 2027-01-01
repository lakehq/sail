# SPDX-License-Identifier: Apache-2.0

Feature: Names of function aliases and of functions that stand for another expression
  Background:
    Given statement
      """
      CREATE OR REPLACE TEMPORARY VIEW t AS
      SELECT * FROM VALUES (1, 'abc') AS t(k, s)
      """
    Given final statement
      """
      DROP VIEW IF EXISTS t
      """

  Rule: a function that stands for a cast is named after its argument

    Scenario Outline: <function> is named after its argument
      When query
        """
        SELECT <function>(<column>) FROM t
        """
      Then query column types
        | column   | type   |
        | <column> | <type> |

      Examples:
        | function  | column | type          |
        | bigint    | k      | bigint        |
        | BIGINT    | k      | bigint        |
        | binary    | s      | binary        |
        | boolean   | k      | boolean       |
        | date      | s      | date          |
        | decimal   | k      | decimal(10,0) |
        | double    | k      | double        |
        | float     | k      | float         |
        | int       | s      | int           |
        | smallint  | k      | smallint      |
        | string    | k      | string        |
        | timestamp | s      | timestamp     |
        | tinyint   | k      | tinyint       |

    Scenario Outline: <expression> leaves the function out of the name
      When query
        """
        SELECT <expression> FROM t
        """
      Then query column types
        | column | type   |
        | <name> | <type> |

      Examples:
        | expression                | name              | type   |
        | bigint(1)                 | 1                 | bigint |
        | bigint(k + 1)             | (k + 1)           | bigint |
        | bigint(int(k))            | k                 | bigint |
        | abs(bigint(k))            | abs(k)            | bigint |
        | bigint(abs(k))            | abs(k)            | bigint |
        | max(bigint(k))            | max(k)            | bigint |
        | bigint(k) + 1             | (k + 1)           | bigint |
        | count(DISTINCT bigint(k)) | count(DISTINCT k) | bigint |

    Scenario Outline: <expression> keeps the written cast in the name
      When query
        """
        SELECT <expression> FROM t
        """
      Then query column types
        | column | type   |
        | <name> | <type> |

      Examples:
        | expression                     | name                   | type   |
        | abs(CAST(k AS BIGINT))         | abs(CAST(k AS BIGINT)) | bigint |
        | CAST(bigint(k) AS STRING)      | CAST(k AS STRING)      | string |
        | bigint(CAST(k AS STRING))      | CAST(k AS STRING)      | bigint |

    Scenario: the column can be selected by the name of the argument
      When query
        """
        SELECT k FROM (SELECT bigint(k) FROM t)
        """
      Then query column types
        | column | type   |
        | k      | bigint |

    Scenario: an alias takes over from the name of the argument
      When query
        """
        SELECT bigint(k) AS x FROM t
        """
      Then query column types
        | column | type   |
        | x      | bigint |

  Rule: an alias is named after the function it is an alias of

    Scenario Outline: the alias <expression> is named <name>
      When query
        """
        SELECT <expression> FROM t
        """
      Then query column types
        | column | type   |
        | <name> | <type> |

      Examples:
        | expression           | name                      | type       |
        | array_agg(k)         | collect_list(k)           | array<int> |
        | ARRAY_AGG(k)         | collect_list(k)           | array<int> |
        | collect_list(k)      | collect_list(k)           | array<int> |
        | random(0)            | rand(0)                   | double     |
        | RANDOM(0)            | rand(0)                   | double     |
        | rand(0)              | rand(0)                   | double     |
        | curdate()            | current_date()            | date       |
        | current_date()       | current_date()            | date       |
        | to_varchar(k, '999') | to_char(k, 999)           | string     |
        | to_char(k, '999')    | to_char(k, 999)           | string     |
        | abs(hash(curdate())) | abs(hash(current_date())) | int        |

    Scenario Outline: DISTINCT is kept for <function>
      When query
        """
        SELECT <function>(DISTINCT k) FROM t
        """
      Then query column types
        | column                   | type       |
        | collect_list(DISTINCT k) | array<int> |

      Examples:
        | function     |
        | array_agg    |
        | collect_list |

  Rule: a function that stands for an operator is named after the operator

    Scenario Outline: the operator <expression> is named <name>
      When query
        """
        SELECT <expression> FROM t
        """
      Then query column types
        | column | type   |
        | <name> | <type> |

      Examples:
        | expression             | name                 | type    |
        | div(k, 2)              | (k div 2)            | bigint  |
        | DIV(k, 2)              | (k div 2)            | bigint  |
        | k div 2                | (k div 2)            | bigint  |
        | like(s, 'a%')          | s LIKE a%            | boolean |
        | LIKE(s, 'a%')          | s LIKE a%            | boolean |
        | s LIKE 'a%'            | s LIKE a%            | boolean |
        | s NOT LIKE 'a%'        | (NOT s LIKE a%)      | boolean |
        | upper(s) LIKE 'A%'     | upper(s) LIKE A%     | boolean |
        | s LIKE s               | s LIKE s             | boolean |
        | like(s, 'a%', '!')     | s LIKE a% ESCAPE '!' | boolean |
        | s LIKE 'a%' ESCAPE '!' | s LIKE a% ESCAPE '!' | boolean |

    Scenario: the default escape character is left out of the name
      When query
        """
        SELECT s LIKE 'a%' ESCAPE '\\' FROM t
        """
      Then query column types
        | column    | type    |
        | s LIKE a% | boolean |

  Rule: the single output of json_tuple is named like its other outputs

    Scenario: one field is named c0
      When query
        """
        SELECT json_tuple('{"a": 1}', 'a') FROM t
        """
      Then query column types
        | column | type   |
        | c0     | string |

    Scenario: two fields are named c0 and c1
      When query
        """
        SELECT json_tuple('{"a": 1}', 'a', 'b') FROM t
        """
      Then query column types
        | column | type   |
        | c0     | string |
        | c1     | string |

    Scenario: an explicit alias of one field is kept
      When query
        """
        SELECT json_tuple('{"a": 1}', 'a') AS x FROM t
        """
      Then query column types
        | column | type   |
        | x      | string |

    Scenario: the field can be selected by its name
      When query
        """
        SELECT upper(c0) FROM (SELECT json_tuple('{"a": 1}', 'a') FROM t)
        """
      Then query column types
        | column    | type   |
        | upper(c0) | string |
