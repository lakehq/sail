# SPDX-License-Identifier: Apache-2.0

Feature: Named arguments of built-in functions

  Rule: Named arguments are bound to the parameters of the function

    Scenario Outline: named arguments of mask: <args>
      When query
        """
        SELECT mask(<args>) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | args                                               | result      |
        | 'AbCD123-@$#'                                      | XxXXnnn-@$# |
        | 'AbCD123-@$#', lowerChar => 'q'                    | XqXXnnn-@$# |
        | 'AbCD123-@$#', LOWERCHAR => 'q'                    | XqXXnnn-@$# |
        | 'AbCD123-@$#', 'Q', digitChar => 'd'               | QxQQddd-@$# |
        | digitChar => 'd', str => 'AbCD123-@$#'             | XxXXddd-@$# |
        | 'AbCD123-@$#', otherChar => 'o', upperChar => NULL | AxCDnnnoooo |

    Scenario: named arguments default values are part of the column name
      When query
        """
        SELECT mask('Ab1'), mask('Ab1', digitChar => 'd')
        """
      Then query result
        | mask(Ab1, X, x, n, NULL) | mask(Ab1, X, x, d, NULL) |
        | Xxn                      | Xxd                      |

    Scenario Outline: named arguments of count_min_sketch: <over>
      When query
        """
        SELECT
          count_min_sketch(id, seed => 1, confidence => 0.5D, epsilon => 0.5D) <over>
          = count_min_sketch(id, 0.5D, 0.5D, 1) <over> AS result
        FROM range(1)
        """
      Then query result
        | result |
        | true   |

      Examples:
        | over    |
        |         |
        | OVER () |

    @spark-4.2
    Scenario Outline: named arguments of tuple_sketch_agg_double: <args>
      When query
        """
        SELECT tuple_sketch_summary_double(tuple_sketch_agg_double(<args>)) AS result
        FROM VALUES (1, 10.0D), (1, 5.0D), (2, 20.0D) AS t(k, v)
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | args                                                      | result |
        | summary => v, key => k                                    | 35.0   |
        | k, v, mode => 'max'                                       | 30.0   |
        | mode => 'min', lgNomEntries => 10, summary => v, key => k | 25.0   |

    Scenario Outline: named arguments of generator: <query>
      When query
        """
        <query>
        """
      Then query result ordered
        | col |
        | 1   |
        | 2   |

      Examples:
        | query                                                                |
        | SELECT explode(collection => array(1, 2))                            |
        | SELECT explode_outer(COLLECTION => array(1, 2))                      |
        | SELECT * FROM explode(collection => array(1, 2))                     |
        | SELECT col FROM range(1), LATERAL explode(collection => array(1, 2)) |
        | SELECT col1 AS col FROM inline(input => array(struct(1), struct(2))) |

  Rule: Parameter names follow the case sensitivity of the session

    Scenario: named arguments in the exact case with case sensitivity
      Given config spark.sql.caseSensitive = true
      When query
        """
        SELECT MASK('Ab1', lowerChar => 'q') AS result
        """
      Then query result
        | result |
        | Xqn    |

    Scenario Outline: named arguments in another case with case sensitivity: <query>
      Given config spark.sql.caseSensitive = true
      When query
        """
        <query>
        """
      Then query error UNRECOGNIZED_PARAMETER_NAME

      Examples:
        | query                                                                    |
        | SELECT mask('Ab1', LOWERCHAR => 'q')                                     |
        | SELECT mask('Ab1', lowerChar => 'q', LOWERCHAR => 'z')                   |
        | SELECT mask('Ab1', STR => 'x')                                           |
        | SELECT * FROM explode(COLLECTION => array(1))                            |
        | SELECT count_min_sketch(id, 0.5D, 0.5D, SEED => 1) FROM range(1)         |
        | SELECT count_min_sketch(id, 0.5D, 0.5D, SEED => 1) OVER () FROM range(1) |

  Rule: Invalid named arguments are rejected

    Scenario Outline: named arguments error: <query>
      When query
        """
        <query>
        """
      Then query error <error>

      Examples:
        | query                                                         | error                           |
        | SELECT mask('a', other => 'q')                                | UNRECOGNIZED_PARAMETER_NAME     |
        | SELECT mask('a', str => 'x')                                  | BOTH_POSITIONAL_AND_NAMED       |
        | SELECT mask('a', lowerChar => 'q', lowerChar => 'r')          | DOUBLE_NAMED_ARGUMENT_REFERENCE |
        | SELECT mask('a', lowerChar => 'q', LOWERCHAR => 'r')          | DOUBLE_NAMED_ARGUMENT_REFERENCE |
        | SELECT mask('a', lowerChar => 'q', 'r')                       | UNEXPECTED_POSITIONAL_ARGUMENT  |
        | SELECT mask(lowerChar => 'q')                                 | REQUIRED_PARAMETER_NOT_FOUND    |
        | SELECT mask()                                                 | REQUIRED_PARAMETER_NOT_FOUND    |
        | SELECT mask('a', 'Q', 'q', 'd', 'o', 'z')                     | WRONG_NUM_ARGS                  |
        | SELECT count_min_sketch(id, epsilon => 0.5D) FROM range(2)    | REQUIRED_PARAMETER_NOT_FOUND    |
        | SELECT * FROM explode(other => array(1))                      | UNRECOGNIZED_PARAMETER_NAME     |
        | SELECT abs(expr => -1)                                        | NAMED_PARAMETERS_NOT_SUPPORTED  |
        | SELECT count(expr => 1)                                       | NAMED_PARAMETERS_NOT_SUPPORTED  |
        | SELECT sum(expr => id) OVER () FROM range(2)                  | NAMED_PARAMETERS_NOT_SUPPORTED  |
        | SELECT row_number(expr => 1) OVER (ORDER BY id) FROM range(2) | NAMED_PARAMETERS_NOT_SUPPORTED  |
        | SELECT * FROM range(0, end => 2)                              | .*                              |
        | SELECT struct(a => 1)                                         | .*                              |
        | SELECT no_such_function(a => 1)                               | (?i)(unresolved\|unknown)       |
