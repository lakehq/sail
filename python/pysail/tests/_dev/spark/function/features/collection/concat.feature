# SPDX-License-Identifier: Apache-2.0

Feature: concat function

  Rule: Basic concatenation

    Scenario Outline: Basic: <case>
      When query
        """
        SELECT concat(<args>) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                      | args                        | result          |
        | concat two integer arrays | array(1, 2, 3), array(4, 5) | [1, 2, 3, 4, 5] |
        | concat two string arrays  | array('a', 'b'), array('c') | [a, b, c]       |

  Rule: Empty array handling

    Scenario Outline: Empty array: <case>
      When query
        """
        SELECT concat(<args>) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                                | args                    | result    |
        | concat empty array with typed array | array(), array(1, 2, 3) | [1, 2, 3] |
        | concat typed array with empty array | array(1, 2), array()    | [1, 2]    |

  Rule: Null propagation

    Scenario Outline: Array null propagation: <case>
      When query
        """
        SELECT concat(<args>) AS result
        """
      Then query result
        | result |
        | NULL   |

      Examples:
        | case                                | args                                  |
        | concat array with null returns null | array(1, 2), CAST(NULL AS ARRAY<INT>) |
        | concat null with array returns null | CAST(NULL AS ARRAY<INT>), array(1, 2) |

  Rule: String concatenation

    Scenario Outline: String: <case>
      When query
        """
        SELECT concat(<args>) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                               | args                                   | result       |
        | basic string concatenation         | 'Spark', 'SQL'                         | SparkSQL     |
        | three string arguments             | 'Hello', ', ', 'World'                 | Hello, World |
        | single string argument             | 'hello'                                | hello        |
        | empty string with non-empty string | '', 'hello'                            | hello        |
        | many string arguments              | 'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h' | abcdefgh     |

    Scenario Outline: String with empty result: <case>
      When query
        """
        SELECT concat(<args>) AS result
        """
      Then query result
        | result |
        |        |

      Examples:
        | case                                | args       |
        | zero arguments returns empty string |            |
        | empty strings                       | '', ''     |
        | whitespace strings                  | '  ', '  ' |

  Rule: String NULL propagation

    Scenario Outline: String NULL propagation: <case>
      When query
        """
        SELECT concat(<args>) AS result
        """
      Then query result
        | result |
        | NULL   |

      Examples:
        | case                                | args                      |
        | NULL only returns NULL              | NULL                      |
        | NULL with string returns NULL       | NULL, 'b'                 |
        | string with NULL returns NULL       | 'a', NULL                 |
        | NULL and NULL returns NULL          | NULL, NULL                |
        | string NULL string returns NULL     | 'a', NULL, 'b'            |
        | typed NULL string returns NULL      | CAST(NULL AS STRING)      |
        | typed NULL with string returns NULL | CAST(NULL AS STRING), 'b' |

  Rule: Type coercion to string

    Scenario Outline: Type coercion: <case>
      When query
        """
        SELECT concat(<args>) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                                | args                            | result              |
        | TINYINT coerced to string           | CAST(1 AS TINYINT)              | 1                   |
        | INT coerced to string               | 1                               | 1                   |
        | INT and INT concatenated as strings | 1, 2                            | 12                  |
        | DOUBLE coerced to string            | 1.0                             | 1.0                 |
        | DECIMAL coerced to string           | CAST(1.0 AS DECIMAL(10,2))      | 1.00                |
        | BOOLEAN coerced to string           | true                            | true                |
        | DATE coerced to string              | DATE '2024-01-15'               | 2024-01-15          |
        | TIMESTAMP coerced to string         | TIMESTAMP '2024-01-15 12:00:00' | 2024-01-15 12:00:00 |
        | string with INT coercion            | 'hello', 1                      | hello1              |

  Rule: Floating-point coercion to string

    Scenario Outline: Floating point column: <case>
      When query
        """
        SELECT concat('x', v) AS a, v || 'y' AS b
        FROM VALUES (<value>) AS t(v)
        """
      Then query result
        | a   | b   |
        | <a> | <b> |

      Examples:
        | case                         | value                        | a              | b              |
        | DOUBLE in plain notation     | 0.1D                         | x0.1           | 0.1y           |
        | DOUBLE negative zero         | -0.0D                        | x-0.0          | -0.0y          |
        | DOUBLE below 1E7             | 9999999.0D                   | x9999999.0     | 9999999.0y     |
        | DOUBLE at 1E7                | 1E7D                         | x1.0E7         | 1.0E7y         |
        | DOUBLE at 1E-3               | 0.001D                       | x0.001         | 0.001y         |
        | DOUBLE below 1E-3            | -1.5E-5D                     | x-1.5E-5       | -1.5E-5y       |
        | DOUBLE large exponent        | 1E100D                       | x1.0E100       | 1.0E100y       |
        | DOUBLE smallest subnormal    | 4.9E-324D                    | x4.9E-324      | 4.9E-324y      |
        | DOUBLE NaN                   | CAST('NaN' AS DOUBLE)        | xNaN           | NaNy           |
        | DOUBLE negative infinity     | CAST('-Infinity' AS DOUBLE)  | x-Infinity     | -Infinityy     |
        | DOUBLE NULL                  | CAST(NULL AS DOUBLE)         | NULL           | NULL           |
        | FLOAT at 1E7                 | CAST(1E7 AS FLOAT)           | x1.0E7         | 1.0E7y         |
        | FLOAT below 1E-3             | CAST(1E-4 AS FLOAT)          | x1.0E-4        | 1.0E-4y        |
        | FLOAT largest value          | CAST(3.4028235E38 AS FLOAT)  | x3.4028235E38  | 3.4028235E38y  |
        | FLOAT infinity               | CAST('Infinity' AS FLOAT)    | xInfinity      | Infinityy      |
        | FLOAT NULL                   | CAST(NULL AS FLOAT)          | NULL           | NULL           |

    Scenario Outline: Floating point literal: <case>
      When query
        """
        SELECT concat('x', <value>) AS a, <value> || 'y' AS b
        """
      Then query result
        | a   | b   |
        | <a> | <b> |

      Examples:
        | case                 | value                      | a          | b          |
        | DOUBLE at 1E7        | 1E7D                       | x1.0E7     | 1.0E7y     |
        | DOUBLE below 1E-3    | 1E-4D                      | x1.0E-4    | 1.0E-4y    |
        | DOUBLE infinity      | CAST('Infinity' AS DOUBLE) | xInfinity  | Infinityy  |
        | FLOAT at 1E7         | CAST(1E7 AS FLOAT)         | x1.0E7     | 1.0E7y     |
        | FLOAT below 1E-3     | CAST(1E-4 AS FLOAT)        | x1.0E-4    | 1.0E-4y    |

    Scenario: Floating point as the only or the middle argument
      When query
        """
        SELECT concat(v) AS a, concat('x', v, 'y') AS b
        FROM VALUES (1E7D) AS t(v)
        """
      Then query result
        | a     | b       |
        | 1.0E7 | x1.0E7y |

  Rule: Binary concatenation

    Scenario Outline: Binary: <case>
      When query
        """
        SELECT concat(<args>) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                        | args                    | result           |
        | basic binary concatenation  | X'4865', X'6C6C6F'      | [48 65 6C 6C 6F] |
        | arbitrary binary bytes       | X'FF80', X'00'          | [FF 80 00]       |
        | single binary argument      | X'48656C6C6F'           | [48 65 6C 6C 6F] |
        | three binary arguments      | X'48', X'65', X'6C6C6F' | [48 65 6C 6C 6F] |
        | empty binary with binary    | X'', X'4865'            | [48 65]          |
        | binary with string coercion | X'48656C6C6F', 'world'  | Helloworld       |
        | string with binary coercion | 'hello', X'48656C6C6F'  | helloHello       |

  Rule: Binary NULL propagation

    Scenario Outline: Binary NULL propagation: <case>
      When query
        """
        SELECT concat(<args>) AS result
        """
      Then query result
        | result |
        | NULL   |

      Examples:
        | case                                 | args                                       |
        | NULL typed binary returns NULL       | CAST(NULL AS BINARY)                       |
        | NULL binary with binary returns NULL | CAST(NULL AS BINARY), X'48'                |
        | binary with NULL binary returns NULL | X'48', CAST(NULL AS BINARY)                |
        | two NULL binaries returns NULL       | CAST(NULL AS BINARY), CAST(NULL AS BINARY) |

  Rule: Array concatenation

    Scenario Outline: Array: <case>
      When query
        """
        SELECT concat(<args>) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                                                | args                                               | result             |
        | concat two boolean arrays                           | array(true), array(false)                          | [true, false]      |
        | concat nested arrays                                | array(array(1, 2)), array(array(3, 4))             | [[1, 2], [3, 4]]   |
        | concat array with null elements                     | array(1, NULL, 3), array(4)                        | [1, NULL, 3, 4]    |
        | concat three arrays                                 | array(1, 2, 3), array(4, 5), array(6)              | [1, 2, 3, 4, 5, 6] |
        | concat two empty arrays                             | array(), array()                                   | []                 |
        | NULL typed array returns NULL                       | CAST(NULL AS ARRAY<INT>)                           | NULL               |
        | typed NULL array with typed NULL array returns NULL | CAST(NULL AS ARRAY<INT>), CAST(NULL AS ARRAY<INT>) | NULL               |

  Rule: Array element type widening

    Scenario Outline: Array with numeric elements: <case>
      When query
        """
        SELECT concat(<args>) AS result, typeof(concat(<args>)) AS type
        """
      Then query result
        | result   | type   |
        | <result> | <type> |

      Examples:
        | case                     | args                                                  | result          | type                 |
        | INT and DECIMAL          | array(1), array(2.5)                                  | [1.0, 2.5]      | array<decimal(11,1)> |
        | DECIMAL and INT          | array(2.5), array(1)                                  | [2.5, 1.0]      | array<decimal(11,1)> |
        | INT and BIGINT           | array(1), array(CAST(2 AS BIGINT))                    | [1, 2]          | array<bigint>        |
        | INT and DOUBLE           | array(1), array(CAST(2.5 AS DOUBLE))                  | [1.0, 2.5]      | array<double>        |
        | DECIMAL and DOUBLE       | array(1.5), array(CAST(2.25 AS DOUBLE))               | [1.5, 2.25]     | array<double>        |
        | DECIMALs of other scales | array(1.5), array(2.25)                               | [1.50, 2.25]    | array<decimal(3,2)>  |
        | three types              | array(1), array(CAST(2 AS BIGINT)), array(3.5)        | [1.0, 2.0, 3.5] | array<decimal(21,1)> |
        | nested arrays            | array(array(1)), array(array(CAST(2 AS BIGINT)))      | [[1], [2]]      | array<array<bigint>> |
        | nested concat            | concat(array(1), array(CAST(2 AS BIGINT))), array(3)  | [1, 2, 3]       | array<bigint>        |

    Scenario: Array columns with numeric elements of different types
      When query
        """
        SELECT concat(a, b) AS result
        FROM VALUES
          (array(1, NULL), array(CAST(2.5 AS DOUBLE))),
          (NULL, array(CAST(3.5 AS DOUBLE))),
          (array(4), NULL)
          AS t(a, b)
        """
      Then query result ordered
        | result           |
        | [1.0, NULL, 2.5] |
        | NULL             |
        | NULL             |

  Rule: Multi-row behavior

    Scenario Outline: Multi-row: <case>
      When query
        """
        SELECT concat(a, b) AS result
        FROM VALUES <values> AS t(a, b)
        """
      Then query result
        | result  |
        | <first> |
        | NULL    |
        | NULL    |

      Examples:
        | case                                | values                                                                                      | first       |
        | string concat from table with NULLs | ('hello', ' world'), (NULL, 'x'), ('a', NULL)                                         | hello world |
        | array concat from table with NULLs  | (array(1, 2), array(3)), (NULL, array(4)), (array(5), NULL)                           | [1, 2, 3]   |
        | binary concat preserves bytes       | (X'FF80', X'00'), (CAST(NULL AS BINARY), X'01'), (X'02', CAST(NULL AS BINARY))       | [FF 80 00]  |

  Rule: Error cases

    Scenario Outline: Error: <case>
      When query
        """
        SELECT concat(<args>) AS result
        """
      Then query error .*

      Examples:
        | case                                            | args                 |
        | MAP type is rejected                            | map('a', 1)          |
        | STRUCT type is rejected                         | named_struct('a', 1) |
        | untyped NULL mixed with typed array is rejected | NULL, array(1, 2)    |
        | typed array mixed with untyped NULL is rejected | array(1, 2), NULL    |

  Rule: Timestamp coercion to string

    Scenario Outline: Timestamp: <case>
      When query
        """
        SELECT concat(<args>) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                                              | args                                        | result                     |
        | TIMESTAMP coerced to string with microseconds     | TIMESTAMP '2024-01-15 12:00:00.123456'      | 2024-01-15 12:00:00.123456 |
        | TIMESTAMP concatenated with string suffix         | TIMESTAMP '2024-01-15 12:00:00', '_suffix'  | 2024-01-15 12:00:00_suffix |
        | string prefix concatenated with TIMESTAMP         | 'prefix_', TIMESTAMP '2024-01-15 12:00:00'  | prefix_2024-01-15 12:00:00 |
        | TIMESTAMP NULL with string returns NULL           | CAST(NULL AS TIMESTAMP), 'x'                | NULL                       |
        | TIMESTAMP_NTZ coerced to string                   | TIMESTAMP_NTZ '2024-01-15 12:00:00'         | 2024-01-15 12:00:00        |
        | TIMESTAMP_NTZ coerced to string with microseconds | TIMESTAMP_NTZ '2024-01-15 12:00:00.123456'  | 2024-01-15 12:00:00.123456 |
        | TIMESTAMP_NTZ concatenated with string suffix     | TIMESTAMP_NTZ '2024-01-15 12:00:00', '_end' | 2024-01-15 12:00:00_end    |
        | TIMESTAMP_NTZ NULL with string returns NULL       | CAST(NULL AS TIMESTAMP_NTZ), 'x'            | NULL                       |

    Scenario: two TIMESTAMPs cast to string concatenated with separator
      When query
        """
        SELECT concat(
          CAST(TIMESTAMP '2024-01-15 12:00:00' AS STRING),
          '_',
          CAST(TIMESTAMP '2024-01-16 13:14:15' AS STRING)
        ) AS result
        """
      Then query result
        | result                                  |
        | 2024-01-15 12:00:00_2024-01-16 13:14:15 |

  Rule: Nested concat

    Scenario: nested concat with string constants folds to single value
      When query
        """
        SELECT concat(concat('a', 'b'), 'c') AS result
        """
      Then query result
        | result |
        | abc    |

    Scenario: nested concat with column flattens and returns correct result
      When query
        """
        SELECT concat(concat(v, 'b'), 'c') AS result
        FROM VALUES ('a') AS t(v)
        """
      Then query result
        | result |
        | abc    |

  Rule: Single-argument simplify edge cases

    Scenario Outline: Single argument: <case>
      When query
        """
        SELECT concat(<expr>) AS result
        FROM VALUES (<value>) AS t(<col>)
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                                                      | expr               | value                                  | col | result                     |
        | single timestamp column coerced to string                 | ts                 | TIMESTAMP '2024-01-15 12:00:00'        | ts  | 2024-01-15 12:00:00        |
        | single timestamp column with microseconds                 | ts                 | TIMESTAMP '2024-01-15 12:00:00.123456' | ts  | 2024-01-15 12:00:00.123456 |
        | single timestamp column explicit cast matches bare column | CAST(ts AS STRING) | TIMESTAMP '2024-01-15 12:00:00'        | ts  | 2024-01-15 12:00:00        |
        | single INT column coerced to string                       | n                  | 42                                     | n   | 42                         |
        | single DOUBLE column coerced to string                    | d                  | 3.14                                   | d   | 3.14                       |
        | single BOOLEAN column coerced to string                   | b                  | true                                   | b   | true                       |
        | single NULL timestamp column returns NULL                 | ts                 | CAST(NULL AS TIMESTAMP)                | ts  | NULL                       |
        | single TIMESTAMP_NTZ column coerced to string             | ts                 | TIMESTAMP_NTZ '2024-01-15 12:00:00'    | ts  | 2024-01-15 12:00:00        |

  @function(nullability)
  Rule: Output schema

    Scenario: non-null string literals yield a non-nullable string
      When query
        """
        SELECT concat('a', 'b') AS result
        """
      Then query schema
        """
        root
         |-- result: string (nullable = false)
        """

    Scenario: a non-null string column yields a non-nullable string
      When query
        """
        SELECT concat(CAST(id AS STRING), 'x') AS result FROM range(3)
        """
      Then query schema
        """
        root
         |-- result: string (nullable = false)
        """

    Scenario: a nullable string column stays nullable
      When query
        """
        SELECT concat(c, 'x') AS result FROM VALUES ('a'), (CAST(NULL AS STRING)) AS t(c)
        """
      Then query schema
        """
        root
         |-- result: string (nullable = true)
        """
