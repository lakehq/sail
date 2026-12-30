# SPDX-License-Identifier: Apache-2.0

@spark-4.0
Feature: from_avro decodes binary Avro datums into Spark SQL values

  Rule: Primitive and binary types
    Scenario Outline: from_avro primitive: <case>
      When query
        """
        SELECT from_avro(<binary>, '<schema>') AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                    | binary              | schema                          | result     |
        | null                    | X''                 | "null"                          | NULL       |
        | boolean false           | X'00'               | "boolean"                       | false      |
        | boolean true            | X'01'               | "boolean"                       | true       |
        | int positive            | X'54'               | "int"                           | 42         |
        | int negative            | X'0d'               | "int"                           | -7         |
        | int object form         | X'54'               | {"type":"int","name":"id"}      | 42         |
        | non-string logical type | X'54'               | {"type":"int","logicalType":12} | 42         |
        | long                    | X'80f882ad16'       | "long"                          | 3000000000 |
        | float                   | X'0000c03f'         | "float"                         | 1.5        |
        | double                  | X'0000000000000240' | "double"                        | 2.25       |
        | string                  | X'0a68656c6c6f'     | "string"                        | hello      |
        | string object form      | X'0a68656c6c6f'     | {"type":"string","name":"str"}  | hello      |

    Scenario: from_avro decodes bytes and fixed as binary
      When query
        """
        SELECT
          hex(from_avro(X'04cafe', '"bytes"')) AS b,
          hex(from_avro(X'02', '{"type":"fixed","name":"F1","size":1}')) AS one_byte,
          hex(from_avro(X'deadbeef', '{"type":"fixed","name":"F4","size":4}')) AS f
        """
      Then query result
        | b    | one_byte | f        |
        | CAFE | 02       | DEADBEEF |

  Rule: Complex types and nullable fields
    Scenario: from_avro preserves zero-byte values and their siblings
      When query
        """
        SELECT k, v.id, v.n, length(v.f) AS size, length(v.again) AS reused,
               v.items, v.attrs, v IS NULL AS missing
        FROM (
          SELECT k, from_avro(payload, '{"type":"record","name":"R","fields":[
            {"name":"id","type":"int"},
            {"name":"n","type":"null"},
            {"name":"f","type":{"type":"fixed","name":"Zero","size":0}},
            {"name":"again","type":"Zero"},
            {"name":"items","type":{"type":"array","items":"null"}},
            {"name":"attrs","type":{"type":"map","values":{"type":"null"}}}
          ]}') AS v
          FROM VALUES (1, X'02040002026b00'), (2, X'040000'), (3, CAST(NULL AS BINARY)) AS t(k, payload)
        ) ORDER BY k
        """
      Then query result ordered
        | k | id   | n    | size | reused | items        | attrs       | missing |
        | 1 | 1    | NULL | 0    | 0      | [NULL, NULL] | {k -> NULL} | false   |
        | 2 | 2    | NULL | 0    | 0      | []           | {}          | false   |
        | 3 | NULL | NULL | NULL | NULL   | NULL         | NULL        | true    |

    Scenario: from_avro keeps writer types whose name matches the internal null record
      When query
        """
        SELECT hex(v.fixed) AS fixed, v.missing, hex(v.reused) AS reused, v.symbol, v.number FROM (
          SELECT from_avro(X'AA020004', '{"type":"record","name":"R","namespace":"com.example","fields":[
            {"name":"fixed","type":{"type":"fixed","name":"__sail_avro_null","size":1}},
            {"name":"missing","type":"null"},
            {"name":"reused","type":"com.example.__sail_avro_null"},
            {"name":"symbol","type":{"type":"enum","name":"E","symbols":["__sail_avro_null_"]}},
            {"name":"number","type":"int"}
          ]}') AS v
        )
        """
      Then query result
        | fixed | missing | reused | symbol            | number |
        | AA    | NULL    | 02     | __sail_avro_null_ | 2      |

    Scenario: from_avro decodes record, empty record, nullable fields, array, map, enum, and named type reuse
      When query
        """
        SELECT
          from_avro(
            X'02046f6b00000a68656c6c6f0206',
            '{"type":"record","name":"Item","fields":[
              {"name":"id","type":"int","default":"ignored"},
              {"name":"name","type":"string"},
              {"name":"opt_null","type":["null","string"]},
              {"name":"opt_val","type":["string","null"]},
              {"name":"obj_null","type":[{"type":"null"},"int"]}
            ]}'
          ) AS rec,
          from_avro(X'', '{"type":"record","name":"Empty","fields":[]}') AS empty_rec,
          from_avro(X'0602040600', '{"type":"array","items":"int"}') AS arr,
          from_avro(X'0402610202620400', '{"type":"map","values":"int"}') AS mp,
          from_avro(X'02', '{"type":"enum","name":"Color","symbols":["RED","GREEN","BLUE"]}') AS col,
          from_avro(
            X'0204',
            '{"type":"record","name":"Pair","fields":[{"name":"a","type":{"type":"record","name":"Num","fields":[{"name":"v","type":"int"}]}},{"name":"b","type":"Num"}]}'
          ) AS reused
        """
      Then query result
        | rec                        | empty_rec | arr       | mp               | col   | reused     |
        | {1, ok, NULL, hello, 3}    | {}        | [1, 2, 3] | {a -> 1, b -> 2} | GREEN | {{1}, {2}} |

    Scenario: from_avro projects required fields through nullable parents
      When query
        """
        SELECT k, v IS NULL AS missing, v.amount, v.color, v.items
        FROM (
          SELECT k, from_avro(payload, '{"type":"record","name":"R","fields":[
            {"name":"amount","type":{"type":"bytes","logicalType":"decimal","precision":5,"scale":2}},
            {"name":"color","type":{"type":"enum","name":"Color","symbols":["RED"]}},
            {"name":"items","type":[{"type":"array","items":[{"type":"record","name":"Item","fields":[
              {"name":"y","type":"int"},{"name":"z","type":["null","int"]}
            ]},"null"]},"null"]}
          ]}') AS v
          FROM VALUES (1, X'027b0000040012020a0200'), (2, X'027b0002'), (3, CAST(NULL AS BINARY)) AS t(k, payload)
        ) ORDER BY k
        """
      Then query result ordered
        | k | missing | amount | color | items          |
        | 1 | false   | 1.23   | RED   | [{9, 5}, NULL] |
        | 2 | false   | 1.23   | RED   | NULL           |
        | 3 | true    | NULL   | NULL  | NULL           |

  Rule: Logical types
    Scenario: from_avro decodes date, time-millis, timestamps, decimals, uuid, duration, and fallbacks
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT
          from_avro(X'b2b402', '{"type":"int","logicalType":"date"}') AS d,
          from_avro(X'54', '{"type":"int","logicalType":"time-millis"}') AS tm,
          from_avro(X'86c6d2d1a163', '{"type":"long","logicalType":"timestamp-millis"}') AS ts_ms,
          from_avro(X'80a6f3ece5be8706', '{"type":"long","logicalType":"timestamp-micros"}') AS ts_us,
          from_avro(X'86c6d2d1a163', '{"type":"long","logicalType":"local-timestamp-millis"}') AS lts_ms,
          from_avro(X'80a6f3ece5be8706', '{"type":"long","logicalType":"local-timestamp-micros"}') AS lts_us,
          from_avro(X'043039', '{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}') AS dec_pos,
          from_avro(X'04cfc7', '{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}') AS dec_neg,
          from_avro(X'220000000000000000000000000000000001', '{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}') AS dec_wide,
          from_avro(X'00003039', '{"type":"fixed","name":"Dec4","size":4,"logicalType":"decimal","precision":8,"scale":2}') AS dec_fixed,
          from_avro(concat(X'48', CAST('123E4567-E89B-12D3-A456-426614174000' AS BINARY)), '{"type":"string","logicalType":"uuid"}') AS uid,
          hex(from_avro(X'010000000200000003000000', '{"type":"fixed","name":"Dur","size":12,"logicalType":"duration"}')) AS dur,
          hex(from_avro(X'04cafe', '{"type":"bytes","logicalType":"big-decimal"}')) AS big_dec,
          hex(from_avro(X'04cafe', '{"type":"bytes","logicalType":"decimal","precision":2,"scale":5}')) AS bad_scale,
          hex(from_avro(X'1234', '{"type":"fixed","name":"SmallFix","size":2,"logicalType":"decimal","precision":10,"scale":2}')) AS too_small
        """
      Then query result
        | d          | tm | ts_ms                   | ts_us                      | lts_ms                  | lts_us                     | dec_pos | dec_neg | dec_wide | dec_fixed | uid                                  | dur                      | big_dec | bad_scale | too_small |
        | 2024-01-15 | 42 | 2024-01-15 12:30:45.123 | 2024-01-15 12:30:45.123456 | 2024-01-15 12:30:45.123 | 2024-01-15 12:30:45.123456 | 123.45  | -123.45 | 0.01     | 123.45    | 123E4567-E89B-12D3-A456-426614174000 | 010000000200000003000000 | CAFE    | CAFE      | 1234      |

    Scenario Outline: from_avro ignores a logical type next to the Java property <property>
      When query
        """
        SELECT typeof(v) AS type, v.id, hex(v.amount) AS amount, v.day, v.price FROM (
          SELECT from_avro(X'02027F020201', '{"type":"record","name":"R","fields":[
            {"name":"id","type":"int"},
            {"name":"amount","type":{"type":"bytes","logicalType":"decimal","precision":2,"scale":1,"<property>":"x"}},
            {"name":"day","type":{"type":"int","logicalType":"date","<property>":"x"}},
            {"name":"price","type":{"type":"bytes","logicalType":"decimal","precision":2,"scale":1,"<property>":1}}
          ]}', map('mode', 'PERMISSIVE')) AS v
        )
        """
      Then query result
        | type                                                    | id | amount | day | price |
        | struct<id:int,amount:binary,day:int,price:decimal(2,1)> | 1  | 7F     | 1   | 0.1   |

      Examples:
        | property           |
        | java-class         |
        | java-key-class     |
        | java-element-class |
        | avro.java.string   |

    Scenario: from_avro timestamps support arithmetic with a session offset that includes seconds
      Given config spark.sql.session.timeZone = +05:30:45
      When query
        """
        SELECT CAST(from_avro(X'00', '{"type":"long","logicalType":"timestamp-micros"}') + INTERVAL 1 DAY AS STRING) AS next_day
        """
      Then query result
        | next_day            |
        | 1970-01-02 05:30:45 |

    # Matches JVM Spark 3.5.9, 4.0.5 and 4.2.1, which return bigint 42. Spark 4.3.0 returns
    # timestamp_ltz(9) and timestamp_ntz(9), which Sail does not support yet.
    @sail-only
    Scenario: from_avro reads nanosecond timestamps as long
      When query
        """
        SELECT
          from_avro(X'54', '{"type":"long","logicalType":"timestamp-nanos"}') AS nanos,
          from_avro(X'54', '{"type":"long","logicalType":"local-timestamp-nanos"}') AS local_nanos
        """
      Then query result
        | nanos | local_nanos |
        | 42    | 42          |

    @spark-4.2
    Scenario: from_avro reads time-micros as a time of day
      When query
        """
        SELECT CAST(from_avro(X'00', '{"type":"long","logicalType":"time-micros"}') AS STRING) AS time_value
        """
      Then query result
        | time_value |
        | 00:00:00   |

    @spark-4.2
    Scenario: from_avro rejects an invalid time of day when casting to string
      When query
        """
        SELECT CAST(from_avro(X'01', '{"type":"long","logicalType":"time-micros"}',
          map('mode', 'PERMISSIVE')) AS STRING)
        """
      Then query error (?i)(invalid value for NanoOfDay|invalid time value)

  Rule: Parse modes, options, and error isolation
    Scenario: from_avro PERMISSIVE rejects only rows with invalid nullable union tags
      When query
        """
        SELECT k, from_avro(payload, '{"type":"record","name":"R","fields":[
          {"name":"id","type":"int"},
          {"name":"v","type":["null","int"]},
          {"name":"items","type":{"type":"array","items":["int","null"]}}
        ]}', map('mode','PERMISSIVE')) AS v
        FROM VALUES
          (1, X'02025402000600'),
          (2, X'04045400'),
          (3, X'0600020200'),
          (4, X'0800020400'),
          (5, CAST(NULL AS BINARY))
        AS t(k, payload) ORDER BY k
        """
      Then query result ordered
        | k | v                  |
        | 1 | {1, 42, [3]}       |
        | 2 | {NULL, NULL, NULL} |
        | 3 | {3, NULL, [NULL]}  |
        | 4 | {NULL, NULL, NULL} |
        | 5 | NULL               |

    Scenario: from_avro PERMISSIVE mode isolates decode, flush, and conversion errors while preserving NULL input
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT k, from_avro(payload, '{"type":"record","name":"Checked","fields":[
          {"name":"id","type":"int"},
          {"name":"amount","type":{"type":"bytes","logicalType":"decimal","precision":5,"scale":2}},
          {"name":"time","type":{"type":"long","logicalType":"timestamp-millis"}},
          {"name":"color","type":{"type":"enum","name":"Color","symbols":["RED","BLUE"]}}
        ]}', map('MODE', 'PERMISSIVE')) AS v
        FROM VALUES
          (1, X'020430390000'),
          (2, X'04'),
          (3, CAST(NULL AS BINARY)),
          (4, X'08043039000a'),
          (5, X'0a060186a00000'),
          (6, X'0c043039feffffffffffffffff0100'),
          (7, X'0e04cfc70002')
        AS t(k, payload)
        ORDER BY k
        """
      Then query result ordered
        | k | v                                      |
        | 1 | {1, 123.45, 1970-01-01 00:00:00, RED}  |
        | 2 | {NULL, NULL, NULL, NULL}               |
        | 3 | NULL                                   |
        | 4 | {NULL, NULL, NULL, NULL}               |
        | 5 | {NULL, NULL, NULL, NULL}               |
        | 6 | {NULL, NULL, NULL, NULL}               |
        | 7 | {7, -123.45, 1970-01-01 00:00:00, BLUE} |

    Scenario: from_avro treats an unknown parse mode as PERMISSIVE
      When query
        """
        SELECT
          from_avro(X'', '"int"', map('mode', 'BOGUS')) AS scalar_value,
          from_avro(X'', '{"type":"record","name":"R","fields":[{"name":"a","type":"int"}]}', map('mode', 'BOGUS')) AS record_value
        """
      Then query result
        | scalar_value | record_value |
        | NULL         | {NULL}       |

    Scenario Outline: from_avro default FAILFAST mode rejects <case>
      When query
        """
        SELECT from_avro(X'<datum>', '<schema>')
        """
      Then query error FAILFAST

      Examples:
        | case               | datum                | schema                                                                                      |
        | truncated record   | 041478               | {"type":"record","name":"Item","fields":[{"name":"id","type":"int"},{"name":"name","type":"string"}]} |
        | invalid enum index | 02                   | {"type":"enum","name":"E","symbols":["A"]}                                                  |
        | invalid union tag  | 0454                 | {"type":"record","name":"R","fields":[{"name":"v","type":["null","int"]}]}                 |
        | negative union tag | 01                   | {"type":"record","name":"R","fields":[{"name":"v","type":["int","null"]}]}                 |
        | decimal overflow   | 060186a0             | {"type":"bytes","logicalType":"decimal","precision":5,"scale":2}                            |
        | timestamp overflow | feffffffffffffffff01 | {"type":"long","logicalType":"timestamp-millis"}                                            |

    Scenario: from_avro options argument accepts foldable schema, empty map, NULL, and validated options
      When query
        """
        SELECT
          from_avro(X'54', concat('"', 'int', '"')) AS folded_schema,
          from_avro(X'54', '"int"', map()) AS empty_map,
          from_avro(X'54', '"int"', NULL) AS null_opts,
          from_avro(X'54', '"int"', CAST(NULL AS MAP<STRING, STRING>)) AS typed_null_opts,
          from_avro(
            X'54',
            '"int"',
            map(
              'positionalFieldMatching', 'true',
              'recursiveFieldMaxDepth', '15',
              'enableStableIdentifiersForUnionType', 'true',
              'stableIdentifierPrefixForUnionType', 'u_'
            )
          ) AS shared_opts
        """
      Then query result
        | folded_schema | empty_map | null_opts | typed_null_opts | shared_opts |
        | 42            | 42        | 42        | 42              | 42          |

  Rule: Output display name and schema nullability
    Scenario: from_avro unaliased column name and FAILFAST nullability
      When query
        """
        SELECT from_avro(
          data,
          '{"type":"record","name":"R","fields":[{"name":"a","type":"int"},{"name":"b","type":["null","string"]},{"name":"c","type":{"type":"array","items":"int"}},{"name":"d","type":{"type":"map","values":"int"}}]}'
        )
        FROM VALUES (CAST(NULL AS BINARY)) AS t(data)
        """
      Then query schema
        """
        root
         |-- from_avro(data, {"type":"record","name":"R","fields":[{"name":"a","type":"int"},{"name":"b","type":["null","string"]},{"name":"c","type":{"type":"array","items":"int"}},{"name":"d","type":{"type":"map","values":"int"}}]}, NULL): struct (nullable = true)
         |    |-- a: integer (nullable = false)
         |    |-- b: string (nullable = true)
         |    |-- c: array (nullable = false)
         |    |    |-- element: integer (containsNull = false)
         |    |-- d: map (nullable = false)
         |    |    |-- key: string
         |    |    |-- value: integer (valueContainsNull = false)
        """

    Scenario: from_avro PERMISSIVE mode forces nested fields and collection values nullable
      When query
        """
        SELECT from_avro(
          data,
          '{"type":"record","name":"R","fields":[{"name":"a","type":"int"},{"name":"c","type":{"type":"array","items":"int"}},{"name":"d","type":{"type":"map","values":"int"}}]}',
          map('mode', 'PERMISSIVE')
        ) AS res
        FROM VALUES (CAST(NULL AS BINARY)) AS t(data)
        """
      Then query schema
        """
        root
         |-- res: struct (nullable = true)
         |    |-- a: integer (nullable = true)
         |    |-- c: array (nullable = true)
         |    |    |-- element: integer (containsNull = true)
         |    |-- d: map (nullable = true)
         |    |    |-- key: string
         |    |    |-- value: integer (valueContainsNull = true)
        """

  Rule: Explicit errors for invalid and unsupported inputs
    Scenario Outline: from_avro validates the shared boolean option <option>
      When query
        """
        SELECT from_avro(X'02', '"int"', map('<option>', 'bad'))
        """
      Then query error bad

      Examples:
        | option             |
        | ignoreExtension    |
        | IgnoreCorruptFiles |
        | ignoreMissingFiles |

    Scenario Outline: from_avro rejects invalid schemas in PERMISSIVE mode: <case>
      When query
        """
        SELECT from_avro(X'0204', '<schema>', map('mode', 'PERMISSIVE'))
        """
      Then query error <error>

      Examples:
        | case             | schema                                                                                       | error                                          |
        | record name      | {"type":"record","name":"1bad","fields":[]}                                                  | Illegal initial character\|Invalid schema name |
        | field name       | {"type":"record","name":"R","fields":[{"name":"1bad","type":"int"}]}                         | Illegal initial character\|Invalid field name  |
        | duplicate field  | {"type":"record","name":"R","fields":[{"name":"a","type":"int"},{"name":"a","type":"int"}]} | Duplicate field                                |
        | duplicate symbol | {"type":"enum","name":"Color","symbols":["RED","RED"]}                                       | Duplicate enum symbol                          |

    Scenario Outline: from_avro rejects a volatile <argument>
      When query
        """
        SELECT from_avro(X'02', <arguments>)
        """
      Then query error <error>

      Examples:
        | argument | arguments                              | error                                        |
        | schema   | IF(uuid() < '8', '"int"', '"boolean"') | must be a constant string                    |
        | option   | '"int"', map('mode', uuid())           | must be a constant map of strings to strings |

    @sail-only
    Scenario Outline: from_avro rejects invalid or unsupported input: <case>
      When query
        """
        <sql>
        """
      Then query error <error>

      Examples:
        | case                              | sql                                                                                                                                                                     | error                  |
        | avroSchema unsupported            | SELECT from_avro(X'00', '"int"', map('avroSchema', '"long"'))                                                                                                           | avroSchema             |
        | top-level union unsupported       | SELECT from_avro(X'00', '["null","int"]')                                                                                                                               | top-level Avro unions  |
        | multi-branch union unsupported    | SELECT from_avro(X'00', '{"type":"record","name":"R","fields":[{"name":"u","type":["int","string"]}]}')                                                                 | nullable unions        |
        | single-branch union unsupported   | SELECT from_avro(X'00', '{"type":"record","name":"R","fields":[{"name":"u","type":["int"]}]}')                                                                          | nullable unions        |
        | non-binary input                  | SELECT from_avro(123, '"int"')                                                                                                                                          | binary                 |
        | non-string schema                 | SELECT from_avro(X'00', 42)                                                                                                                                             | constant string        |
        | null schema                       | SELECT from_avro(X'00', NULL)                                                                                                                                           | must not be null       |
        | non-map options                   | SELECT from_avro(X'00', '"int"', 42)                                                                                                                                    | constant map           |
        | non-string map options            | SELECT from_avro(X'00', '"int"', map(1, 2))                                                                                                                             | constant map           |
        | null option value                 | SELECT from_avro(X'00', '"int"', map('mode', CAST(NULL AS STRING)))                                                                                                     | null values            |
        | DROPMALFORMED mode                | SELECT from_avro(X'00', '"int"', map('mode', 'DROPMALFORMED'))                                                                                                          | DROPMALFORMED          |
        | invalid stable-id boolean         | SELECT from_avro(X'00', '"int"', map('enableStableIdentifiersForUnionType', 'maybe'))                                                                                   | expected boolean       |
        | avroSchemaUrl unsupported         | SELECT from_avro(X'00', '"int"', map('avroSchemaUrl', 'file:///tmp/a.avsc'))                                                                                            | avroSchemaUrl          |
        | datetimeRebaseMode LEGACY         | SELECT from_avro(X'00', '"int"', map('datetimeRebaseMode', 'LEGACY'))                                                                                                   | datetimeRebaseMode     |
        | recursiveFieldMaxDepth over 15    | SELECT from_avro(X'00', '"int"', map('recursiveFieldMaxDepth', '16'))                                                                                                   | recursiveFieldMaxDepth |
        | recursive Avro schema             | SELECT from_avro(X'00', '{"type":"record","name":"Node","fields":[{"name":"id","type":"int"},{"name":"next","type":["null","Node"]}]}', map('recursiveFieldMaxDepth', '2')) | recursive              |
        | decimal precision over 38         | SELECT from_avro(X'00', '{"type":"bytes","logicalType":"decimal","precision":39,"scale":2}')                                                                            | precision              |
        | spark catalyst type prop          | SELECT from_avro(X'00', '{"type":"int","spark.sql.catalyst.type":"smallint"}')                                                                                          | spark.sql.catalyst.type |
