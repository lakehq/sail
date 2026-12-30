# SPDX-License-Identifier: Apache-2.0

@spark-4
Feature: Variant type functions (parse_json, is_variant_null, variant_get)

  Rule: parse_json + variant_get roundtrip

    Scenario Outline: Roundtrip: <case>
      When query
        """
        SELECT variant_get(parse_json(<json>), <path>, <type>) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                                  | json                   | path      | type      | result |
        | Parse and extract integer             | '42'                   | '$'       | 'int'     | 42     |
        | Parse and extract string              | '"hello"'              | '$'       | 'string'  | hello  |
        | Parse and extract boolean true        | 'true'                 | '$'       | 'boolean' | true   |
        | Parse and extract boolean false       | 'false'                | '$'       | 'boolean' | false  |
        | Parse and extract double              | '3.14'                 | '$'       | 'double'  | 3.14   |
        | Parse and extract nested field        | '{"a":1}'              | '$.a'     | 'int'     | 1      |
        | Parse and extract deeply nested field | '{"a":{"b":{"c":99}}}' | '$.a.b.c' | 'int'     | 99     |

  Rule: parse_json NULL handling

    Scenario: Parse NULL input returns NULL
      When query
        """
        SELECT parse_json(NULL) AS result
        """
      Then query result
        | result |
        | NULL   |

  Rule: is_variant_null

    Scenario Outline: is_variant_null: <case>
      When query
        """
        SELECT is_variant_null(parse_json(<json>)) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                                            | json      | result |
        | JSON null is variant null                       | 'null'    | true   |
        | Integer is not variant null                     | '42'      | false  |
        | String is not variant null                      | '"hello"' | false  |
        | Object is not variant null                      | '{"a":1}' | false  |
        | SQL NULL input to is_variant_null returns false | NULL      | false  |
        | String "null" (quoted) is NOT variant null      | '"null"'  | false  |
        | Boolean false is not variant null               | 'false'   | false  |
        | Empty array is not variant null                 | '[]'      | false  |
        | Empty object is not variant null                | '{}'      | false  |

  Rule: parse_json roundtrip with complex types

    Scenario Outline: Complex type: <case>
      When query
        """
        SELECT variant_get(parse_json(<json>), <path>, <type>) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                                           | json                       | path     | type      | result |
        | Parse object with float field                  | '{"a":1,"b":0.8}'          | '$.b'    | 'double'  | 0.8    |
        | Parse object with boolean and integer          | '{"flag":true,"count":42}' | '$.flag' | 'boolean' | true   |
        | Extract string field from object               | '{"a":null,"b":"spark"}'   | '$.b'    | 'string'  | spark  |
        | Extract null field from object returns NULL    | '{"a":null,"b":"spark"}'   | '$.a'    | 'string'  | NULL   |
        | Extract missing field from object returns NULL | '{"a":null,"b":"spark"}'   | '$.c'    | 'string'  | NULL   |

  Rule: Array access

    Scenario Outline: Array access: <case>
      When query
        """
        SELECT variant_get(parse_json(<json>), <path>, 'int') AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                             | json            | path      | result |
        | Array index 0                    | '[10,20,30]'    | '$[0]'    | 10     |
        | Array index 2                    | '[10,20,30]'    | '$[2]'    | 30     |
        | Array out of bounds returns NULL | '[10,20,30]'    | '$[5]'    | NULL   |
        | Nested array access              | '[[1,2],[3,4]]' | '$[1][0]' | 3      |

  Rule: Edge cases

    Scenario Outline: Edge case: <case>
      When query
        """
        SELECT variant_get(parse_json(<json>), <path>, <type>) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                  | json                               | path          | type     | result |
        | Empty string value    | '""'                               | '$'           | 'string' |        |
        | Negative double       | '-3.14'                            | '$'           | 'double' | -3.14  |
        | Zero integer          | '0'                                | '$'           | 'int'    | 0      |
        | Deep nesting 5 levels | '{"a":{"b":{"c":{"d":{"e":42}}}}}' | '$.a.b.c.d.e' | 'int'    | 42     |
        | Mixed types in array  | '[1, "two", true]'                 | '$[1]'        | 'string' | two    |

    Scenario: try_variant_get returns NULL for wrong type
      When query
        """
        SELECT try_variant_get(parse_json('"hello"'), '$', 'int') AS result
        """
      Then query result
        | result |
        | NULL   |

    Scenario: Multiple rows with variant
      When query
        """
        SELECT variant_get(parse_json(v), '$', 'int') AS result
        FROM VALUES ('1'), ('2'), ('3') AS t(v)
        ORDER BY result
        """
      Then query result ordered
        | result |
        | 1      |
        | 2      |
        | 3      |

  Rule: is_variant_null additional cases from doctest

    Scenario Outline: is_variant_null doctest: <case>
      When query
        """
        SELECT is_variant_null(parse_json(<json>)) AS result
        """
      Then query result
        | result |
        | false  |

      Examples:
        | case                                       | json          |
        | Array containing null is not variant null  | '[null]'      |
        | Object with null field is not variant null | '{"a": null}' |
        | Empty string value is not variant null     | '""'          |
        | Zero is not variant null                   | '0'           |

  Rule: parse_json display and multi-row

    Scenario Outline: parse_json display: <case>
      When query
        """
        SELECT parse_json(<json>) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                                 | json              | result          |
        | Parse JSON object displays correctly | '{"name":"sail"}' | {"name":"sail"} |
        | Parse empty object                   | '{}'              | {}              |
        | Parse empty string value             | '""'              | ""              |

    Scenario: Multi-row parse_json with is_variant_null
      When query
        """
        SELECT is_variant_null(parse_json(col)) AS result
        FROM VALUES ('null'), ('{"a":1}'), (null), ('0') AS t(col)
        """
      Then query result
        | result |
        | true   |
        | false  |
        | false  |
        | false  |

  Rule: Decimal type extraction

    Scenario Outline: Decimal extraction: <case>
      When query
        """
        SELECT variant_get(parse_json(<json>), <path>, <type>) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                                      | json              | path      | type            | result   |
        | Extract as decimal with default precision | '3.14'            | '$'       | 'decimal'       | 3        |
        | Extract as decimal(10,2)                  | '3.14'            | '$'       | 'decimal(10,2)' | 3.14     |
        | Extract negative decimal                  | '-123.456'        | '$'       | 'decimal(10,3)' | -123.456 |
        | Extract nested decimal field              | '{"price":19.99}' | '$.price' | 'decimal(10,2)' | 19.99    |

  Rule: Timestamp type extraction

    Scenario: Extract as timestamp
      When query
        """
        SELECT CAST(variant_get(parse_json('"2024-01-15T10:30:00"'), '$', 'timestamp') AS STRING) AS result
        """
      Then query result
        | result              |
        | 2024-01-15 10:30:00 |

  Rule: Byte and short types

    Scenario Outline: Byte and short: <case>
      When query
        """
        SELECT variant_get(parse_json(<json>), '$', <type>) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case             | json    | type    | result |
        | Extract as byte  | '127'   | 'byte'  | 127    |
        | Extract as short | '32767' | 'short' | 32767  |

  Rule: try_variant_get with wrong types

    Scenario Outline: try_variant_get: <case>
      When query
        """
        SELECT try_variant_get(parse_json(<json>), <path>, <type>) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                                           | json                 | path    | type            | result     |
        | try_variant_get string as decimal returns NULL | '"hello"'            | '$'     | 'decimal(10,2)' | NULL       |
        | try_variant_get object as int returns NULL     | '{"a":1}'            | '$'     | 'int'           | NULL       |
        | try_variant_get missing path returns NULL      | '{"a":1}'            | '$.b'   | 'int'           | NULL       |
        | try_variant_get NULL input returns NULL        | CAST(NULL AS STRING) | '$'     | 'int'           | NULL       |
        | try_variant_get valid int extraction           | '42'                 | '$'     | 'int'           | 42         |
        | try_variant_get valid string extraction        | '"hello"'            | '$'     | 'string'        | hello      |
        | try_variant_get valid boolean extraction       | 'true'               | '$'     | 'boolean'       | true       |
        | try_variant_get array index                    | '[10,20,30]'         | '$[1]'  | 'int'           | 20         |
        | try_variant_get nested field                   | '{"a":{"b":99}}'     | '$.a.b' | 'int'           | 99         |
        | try_variant_get array as int returns NULL      | '[1,2,3]'            | '$'     | 'int'           | NULL       |
        | try_variant_get bool as int returns 1          | 'true'               | '$'     | 'int'           | 1          |
        | try_variant_get false as int returns 0         | 'false'              | '$'     | 'int'           | 0          |
        | try_variant_get bool as bigint                 | 'true'               | '$'     | 'bigint'        | 1          |
        | try_variant_get bool as short                  | 'false'              | '$'     | 'short'         | 0          |
        | try_variant_get null JSON value returns NULL   | '{"a":null}'         | '$.a'   | 'string'        | NULL       |
        | try_variant_get out of bounds returns NULL     | '[1,2]'              | '$[5]'  | 'int'           | NULL       |
        | try_variant_get bigint extraction              | '9999999999'         | '$'     | 'bigint'        | 9999999999 |
        | try_variant_get decimal extraction             | '19.99'              | '$'     | 'decimal(10,2)' | 19.99      |

    Scenario Outline: variant_get bool as int: <case>
      When query
        """
        SELECT variant_get(parse_json(<json>), '$', 'int') AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                               | json    | result |
        | variant_get bool as int returns 1  | 'true'  | 1      |
        | variant_get false as int returns 0 | 'false' | 0      |

    Scenario: try_variant_get multi-row bool as int
      When query
        """
        SELECT try_variant_get(parse_json(v), '$', 'int') AS result
        FROM VALUES ('true'), ('false'), ('null'), ('"text"') AS t(v)
        """
      Then query result
        | result |
        | 1      |
        | 0      |
        | NULL   |
        | NULL   |

    Scenario: try_variant_get multi-row with mixed types
      When query
        """
        SELECT try_variant_get(parse_json(v), '$', 'int') AS result
        FROM VALUES ('1'), ('"text"'), ('null'), ('3') AS t(v)
        """
      Then query result
        | result |
        | 1      |
        | NULL   |
        | NULL   |
        | 3      |

  Rule: Error cases

    Scenario: Invalid JSON raises error
      When query
        """
        SELECT parse_json('not json') AS result
        """
      Then query error (MALFORMED_RECORD_IN_PARSING|JSON format error)

    Scenario: Empty string raises error
      When query
        """
        SELECT parse_json('') AS result
        """
      Then query error (MALFORMED_RECORD_IN_PARSING|JSON format error|empty)

  Rule: variant_to_json with options (ignores options for Variant input)

    Scenario Outline: variant_to_json options: <case>
      When query
        """
        SELECT to_json(parse_json(<json>), map(<options>)) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                                                  | json      | options                         | result  |
        | variant_to_json ignores options for Variant input     | '{"a":1}' | 'timestampFormat', 'yyyy-MM-dd' | {"a":1} |
        | variant_to_json ignores options with different format | '[1,2,3]' | 'pretty', 'true'                | [1,2,3] |

  Rule: Additional type extractions

    Scenario Outline: Additional type: <case>
      When query
        """
        SELECT variant_get(parse_json(<json>), '$', <type>) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                      | json                  | type     | result              |
        | Extract as bigint         | '9999999999'          | 'bigint' | 9999999999          |
        | Extract as long (max i64) | '9223372036854775807' | 'long'   | 9223372036854775807 |
        | Extract as float          | '3.14'                | 'float'  | 3.14                |

  Rule: variant_get error cases (non-try)

    Scenario: Negative array index raises error
      When query
        """
        SELECT variant_get(parse_json('[10,20,30]'), '$[-1]', 'int') AS result
        """
      Then query error (INVALID_VARIANT_GET_PATH|not a valid variant extraction path|path|Invalid token)

    Scenario: Invalid path dollar-dot raises error
      When query
        """
        SELECT variant_get(parse_json('{"a":1}'), '$.', 'int') AS result
        """
      Then query error (INVALID_VARIANT_GET_PATH|not a valid variant extraction path|path)

    Scenario: Invalid path double-dot raises error
      When query
        """
        SELECT variant_get(parse_json('{"a":1}'), '$..a', 'int') AS result
        """
      Then query error (INVALID_VARIANT_GET_PATH|not a valid|Unexpected leading)

  Rule: NULL handling edge cases

    Scenario Outline: NULL scalar: <case>
      When query
        """
        SELECT <expr> AS result
        """
      Then query result
        | result |
        | NULL   |

      Examples:
        | case                                         | expr                                      |
        | parse_json of NULL scalar returns NULL       | parse_json(CAST(NULL AS STRING))          |
        | variant_to_json of NULL variant returns NULL | to_json(parse_json(CAST(NULL AS STRING))) |

    Scenario Outline: NULL column: <case>
      When query
        """
        SELECT <expr> AS result FROM VALUES (CAST(NULL AS STRING)) AS t(x)
        """
      Then query result
        | result |
        | NULL   |

      Examples:
        | case                                     | expr                   |
        | parse_json NULL column returns NULL      | parse_json(x)          |
        | variant_to_json NULL column returns NULL | to_json(parse_json(x)) |

    Scenario: mixed NULL and non-NULL variant_to_json
      When query
        """
        SELECT to_json(parse_json(x)) AS result FROM VALUES ('42'), (CAST(NULL AS STRING)), ('{"a":1}') AS t(x)
        """
      Then query result
        | result  |
        | 42      |
        | NULL    |
        | {"a":1} |

  Rule: Variant storage detection

    Scenario: ordinary struct with Variant-shaped field names is not treated as Variant
      When query
        """
        SELECT CAST(named_struct('metadata', X'01', 'value', X'02') AS STRING) IS NOT NULL AS result
        """
      Then query result
        | result |
        | true   |

  Rule: CAST to VARIANT

    Scenario Outline: CAST to VARIANT: <case>
      When query
        """
        SELECT CAST(<value> AS VARIANT) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                    | value                        | result  |
        | CAST string to variant  | 'hello'                      | "hello" |
        | CAST integer to variant | 42                           | 42      |
        | CAST null to variant    | NULL                         | NULL    |
        | CAST boolean to variant | true                         | true    |
        | CAST decimal to variant | CAST(99.99 AS DECIMAL(10,2)) | 99.99   |
        | CAST array to variant   | array(1,2,3)                 | [1,2,3] |

  Rule: Variant NULL handling

    Scenario Outline: Variant NULL: <case>
      When query
        """
        SELECT <expr> AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                                              | expr                                   | result |
        | parse_json NULL returns SQL NULL                  | parse_json(NULL)                       | NULL   |
        | parse_json null string returns variant null       | parse_json('null')                     | null   |
        | CAST NULL AS VARIANT returns SQL NULL             | CAST(NULL AS VARIANT)                  | NULL   |
        | is_variant_null on SQL NULL variant returns false | is_variant_null(CAST(NULL AS VARIANT)) | false  |
        | is_variant_null on json null returns true         | is_variant_null(parse_json('null'))    | true   |
        | to_json on SQL NULL variant returns NULL          | to_json(CAST(NULL AS VARIANT))         | NULL   |
        | to_json on json null returns null string          | to_json(parse_json('null'))            | null   |

  Rule: Spark variant path compatibility

    Scenario Outline: Path compatibility: <case>
      When query
        """
        SELECT variant_get(parse_json(<json>), <path>, 'int') AS result
        """
      Then query result
        | result |
        | 42     |

      Examples:
        | case                                                     | json                      | path        |
        | Extract array element under field path                   | '{"a":[42]}'              | '$.a[0]'    |
        | Extract field after array index path                     | '{"a":[{"b":42}]}'        | '$.a[0].b'  |
        | Quoted field containing dot is treated as one field      | '{"a.b":42,"a":{"b":99}}' | '$["a.b"]'  |
        | Quoted field containing brackets is treated as one field | '{"a[0]":42,"a":[99]}'    | '$["a[0]"]' |

  # SPDX-SnippetBegin
  # SPDX-License-Identifier: Apache-2.0
  # SPDX-SnippetComment: Credit: https://github.com/apache/spark/blob/32f7299601108917fb01920a54e084595b7b3bf8/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/expressions/variant/VariantExpressionSuite.scala#L693-L728
  Rule: Variant string casts differ from JSON serialization

    Scenario Outline: Variant string cast: <input>
      When query
        """
        SELECT CAST(parse_json(<input>) AS STRING) AS cast_value,
               TRY_CAST(parse_json(<input>) AS STRING) AS try_value,
               variant_get(parse_json(<input>), '$', 'string') AS get_value,
               to_json(parse_json(<input>)) AS json_value
        """
      Then query result
        | cast_value | try_value | get_value | json_value |
        | <text>     | <text>    | <text>    | <json>     |

      Examples:
        | input                 | text      | json      |
        | 'null'                | NULL      | null      |
        | '"hello"'             | hello     | "hello"   |
        | '42'                  | 42        | 42        |
        | 'true'                | true      | true      |
        | '{"x":2}'             | {"x":2}   | {"x":2}   |
        | '[1,null]'            | [1,null]  | [1,null]  |
        | CAST(NULL AS STRING)  | NULL      | NULL      |
        | '"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789abcdefghij"' | abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789abcdefghij | "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789abcdefghij" |
  # SPDX-SnippetEnd

  Rule: Scalar Variant values cast to Spark strings

    Scenario: Scalar Variant string conversions use the SQL type and session time zone
      Given config spark.sql.session.timeZone = America/Los_Angeles
      When query
        """
        WITH variants AS (
          SELECT id, CASE id
            WHEN 0 THEN CAST(X'48656C6C6F' AS VARIANT)
            WHEN 1 THEN CAST(DATE '1970-01-01' AS VARIANT)
            WHEN 2 THEN CAST(timestamp_micros(120000) AS VARIANT)
            WHEN 3 THEN CAST(TIMESTAMP_NTZ '1970-01-01 00:00:00.120000' AS VARIANT)
            WHEN 4 THEN CAST(CAST('Infinity' AS DOUBLE) AS VARIANT)
            WHEN 5 THEN CAST(CAST(0.0001 AS FLOAT) AS VARIANT)
            WHEN 6 THEN CAST(CAST(-0.0100 AS DECIMAL(10,4)) AS VARIANT)
            WHEN 7 THEN parse_json('{"v":[1]}')
            ELSE parse_json('null')
          END AS v FROM range(9)
        )
        SELECT variant_get(v, '$', 'string') AS extracted,
               try_variant_get(v, '$', 'string') AS try_extracted,
               CAST(v AS STRING) AS cast_value, TRY_CAST(v AS STRING) AS try_cast_value
        FROM variants ORDER BY id
        """
      Then query result ordered
        | extracted              | try_extracted          | cast_value             | try_cast_value         |
        | Hello                  | Hello                  | Hello                  | Hello                  |
        | 1970-01-01             | 1970-01-01             | 1970-01-01             | 1970-01-01             |
        | 1969-12-31 16:00:00.12 | 1969-12-31 16:00:00.12 | 1969-12-31 16:00:00.12 | 1969-12-31 16:00:00.12 |
        | 1970-01-01 00:00:00.12 | 1970-01-01 00:00:00.12 | 1970-01-01 00:00:00.12 | 1970-01-01 00:00:00.12 |
        | Infinity               | Infinity               | Infinity               | Infinity               |
        | 1.0E-4                 | 1.0E-4                 | 1.0E-4                 | 1.0E-4                 |
        | -0.01                  | -0.01                  | -0.01                  | -0.01                  |
        | {"v":[1]}              | {"v":[1]}              | {"v":[1]}              | {"v":[1]}              |
        | NULL                   | NULL                   | NULL                   | NULL                   |

    # Arrow strings require valid UTF-8. Sail handles invalid bytes like an ordinary binary cast.
    @sail-only
    Scenario Outline: Strict Variant string conversions reject invalid UTF-8
      When query
        """
        SELECT <conversion> FROM (SELECT CAST(X'80' AS VARIANT) AS v)
        """
      Then query error invalid utf-8 sequence

      Examples:
        | conversion                    |
        | variant_get(v, '$', 'string') |
        | CAST(v AS STRING)             |

    @sail-only
    Scenario: Tolerant Variant string conversions return NULL only for invalid UTF-8
      When query
        """
        SELECT try_variant_get(CAST(b AS VARIANT), '$', 'string') AS extracted,
               TRY_CAST(CAST(b AS VARIANT) AS STRING) AS cast_value
        FROM VALUES (1, X'80'), (2, X'C3A9') AS t(id, b) ORDER BY id
        """
      Then query result collected ordered
        | extracted | cast_value |
        | NULL      | NULL       |
        | é         | é          |

    Scenario Outline: Nested Variant timestamps retain their JSON offset in <zone>
      Given config spark.sql.session.timeZone = <zone>
      When query
        """
        WITH variants AS (
          SELECT to_variant_object(named_struct(
            'times', array(timestamp_micros(us), CAST(NULL AS TIMESTAMP)),
            'ntz', TIMESTAMP_NTZ '1970-01-01 00:00:00.120000'
          )) AS v FROM VALUES (<micros>L) AS times(us)
        )
        SELECT CAST(v AS STRING) AS object_json,
               try_variant_get(v, '$.times', 'string') AS array_json,
               variant_get(v, '$.times[0]', 'string') AS scalar_text
        FROM variants
        """
      Then query result
        | object_json                                               | array_json             | scalar_text |
        | {"ntz":"1970-01-01 00:00:00.12","times":["<ts><z>",null]} | ["<ts><z>",null]       | <ts>        |

      Examples:
        | zone                | micros           | ts                     | z      |
        | America/Los_Angeles | 0                | 1969-12-31 16:00:00    | -08:00 |
        | America/Los_Angeles | 1561939200120000 | 2019-06-30 17:00:00.12 | -07:00 |
        | UTC                 | 0                | 1970-01-01 00:00:00    | +00:00 |
        | +05:30              | 0                | 1970-01-01 05:30:00    | +05:30 |

  Rule: Variant casts use the type of each value

    Scenario: Overflow stays null even when every value overflows
      When query
        """
        SELECT try_cast(parse_json('128') AS TINYINT) AS positive,
               try_variant_get(parse_json('-129'), '$', 'tinyint') AS negative,
               try_cast(parse_json('9223372036854775808') AS BIGINT) AS too_large
        """
      Then query result
        | positive | negative | too_large |
        | NULL     | NULL     | NULL      |

    Scenario: Booleans, numeric strings and integers in the same column
      When query
        """
        SELECT id, try_cast(parse_json(s) AS TINYINT) AS converted,
               try_variant_get(parse_json(s), '$', 'tinyint') AS extracted
        FROM VALUES (1, 'true'), (2, '2'), (3, 'false'), (4, '"123"'),
                    (5, '128'), (6, 'null'), (7, '"bad"') AS t(id, s)
        ORDER BY id
        """
      Then query result ordered
        | id | converted | extracted |
        | 1  | 1         | 1         |
        | 2  | 2         | 2         |
        | 3  | 0         | 0         |
        | 4  | 123       | 123       |
        | 5  | NULL      | NULL      |
        | 6  | NULL      | NULL      |
        | 7  | NULL      | NULL      |

    Scenario Outline: Strict conversions reject <case>
      When query
        """
        SELECT <expr> AS result
        """
      Then query error INVALID_VARIANT_CAST

      Examples:
        | case              | expr                                                       |
        | overflow          | cast(parse_json('128') AS TINYINT)                         |
        | malformed string  | variant_get(parse_json('{"n":"bad"}'), '$.n', 'int')       |
        | incompatible type | cast(parse_json('12') AS DATE)                             |

    Scenario: Decimal extraction preserves all significant digits
      When query
        """
        SELECT cast(parse_json('9007199254740993') AS DECIMAL(38,0)) AS integral,
               variant_get(parse_json('{"v":12345678901234567890.123456789012345678}'),
                           '$.v', 'decimal(38,18)') AS precise,
               cast(parse_json('1.005') AS DECIMAL(5,2)) AS positive,
               try_cast(parse_json('-1.005') AS DECIMAL(5,2)) AS negative
        """
      Then query result
        | integral         | precise                                 | positive | negative |
        | 9007199254740993 | 12345678901234567890.123456789012345678 | 1.01     | -1.01    |

    Scenario: Timestamp conversion uses seconds and checks microsecond overflow
      When query
        """
        SELECT unix_micros(cast(parse_json('12') AS TIMESTAMP)) AS seconds,
               unix_micros(variant_get(parse_json('-0.1234567'), '$', 'timestamp')) AS fractional,
               try_cast(parse_json('9223372036855') AS TIMESTAMP) AS overflowed,
               try_cast(parse_json('9223372036855E0') AS TIMESTAMP) AS double_overflow,
               try_cast(parse_json('12') AS TIMESTAMP_NTZ) AS local_time
        """
      Then query result
        | seconds  | fractional | overflowed | double_overflow | local_time |
        | 12000000 | -123456    | NULL       | NULL            | NULL       |

    Scenario: Variant retains its logical type across casts and extraction
      When query
        """
        SELECT typeof(cast(1 AS VARIANT)) AS type_name,
               typeof(variant_get(parse_json('{"a":1}'), '$.a', 'variant')) AS extracted,
               to_json(cast(parse_json('12') AS VARIANT)) AS recast
        """
      Then query result
        | type_name | extracted | recast |
        | variant   | variant   | 12     |

    Scenario: Nested conversions keep valid siblings and field names
      When query
        """
        SELECT to_json(try_cast(parse_json('[1,true,128,"23",null]') AS ARRAY<TINYINT>)) AS items,
               to_json(cast(parse_json('{"b":3,"a":"5"}') AS STRUCT<a:INT,b:INT>)) AS fields,
               to_json(try_variant_get(parse_json('{"n":1.005}'), '$',
                                       'map<string,decimal(5,2)>')) AS amounts,
               try_cast(parse_json('true') AS ARRAY<INT>) AS incompatible
        """
      Then query result
        | items              | fields        | amounts    | incompatible |
        | [1,1,null,23,null] | {"a":5,"b":3} | {"n":1.01} | NULL         |

    Scenario: Nested Variant fields retain their JSON values
      When query
        """
        SELECT to_json(cast(parse_json('{"a":9007199254740993,"b":null}')
                            AS STRUCT<a:VARIANT,b:VARIANT>)) AS encoded,
               cast(parse_json('"1.25f"') AS FLOAT) AS single_value,
               cast(parse_json('"1.25d"') AS DOUBLE) AS double_value
        """
      Then query result
        | encoded                         | single_value | double_value |
        | {"a":9007199254740993,"b":null} | 1.25         | 1.25         |

    Scenario: Time extraction uses the session time zone only for timestamps with a zone
      Given config spark.sql.timeType.enabled = true
      And config spark.sql.session.timeZone = America/Los_Angeles
      When query
        """
        SELECT cast(cast(cast(timestamp_micros(123456) AS VARIANT) AS TIME(6)) AS STRING) AS clock,
               cast(variant_get(parse_json('"12:23:33.456789"'), '$', 'time(0)') AS STRING) AS text,
               try_cast(parse_json('12') AS TIME(6)) AS invalid,
               try_cast(TIME '12:23:45' AS VARIANT) IS NULL AS unsupported
        """
      Then query result
        | clock           | text     | invalid | unsupported |
        | 16:00:00.123456 | 12:23:33 | NULL    | true        |

    Scenario: TIME is not a supported Variant source type
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT cast(TIME '12:34:56.123456' AS VARIANT) AS result
        """
      Then query error (DATATYPE_MISMATCH|INTERNAL_ERROR)

    Scenario Outline: Spatial types cannot be converted to or from Variant with <expr>
      When query
        """
        SELECT <expr> AS result
        """
      Then query error DATATYPE_MISMATCH

      Examples:
        | expr                                                                           |
        | cast(parse_json('12') AS GEOMETRY(4326))                                       |
        | try_cast(parse_json('12') AS GEOGRAPHY(4326))                                  |
        | cast(st_geogfromwkb(X'0101000000000000000000F03F0000000000000040') AS VARIANT) |
