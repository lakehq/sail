# SPDX-License-Identifier: Apache-2.0

Feature: Avro functions

  Rule: schema_of_avro maps an Avro schema to a Spark DDL type

    Scenario Outline: schema_of_avro: <case>
      When query
        """
        SELECT schema_of_avro('<schema>') AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case              | schema                                                                                                  | result                                   |
        | int               | "int"                                                                                                   | INT                                      |
        | long              | "long"                                                                                                  | BIGINT                                   |
        | string            | "string"                                                                                                | STRING                                   |
        | bytes             | "bytes"                                                                                                 | BINARY                                   |
        | float             | "float"                                                                                                 | FLOAT                                    |
        | double            | "double"                                                                                                | DOUBLE                                   |
        | boolean           | "boolean"                                                                                               | BOOLEAN                                  |
        | array             | {"type":"array","items":"int"}                                                                          | ARRAY<INT>                               |
        | map               | {"type":"map","values":"long"}                                                                          | MAP<STRING, BIGINT>                      |
        | enum              | {"type":"enum","name":"e","symbols":["A","B"]}                                                          | STRING                                   |
        | fixed             | {"type":"fixed","name":"f","size":4}                                                                    | BINARY                                   |
        | decimal           | {"type":"bytes","logicalType":"decimal","precision":10,"scale":2}                                       | DECIMAL(10,2)                            |
        | date              | {"type":"int","logicalType":"date"}                                                                     | DATE                                     |
        | timestamp micros  | {"type":"long","logicalType":"timestamp-micros"}                                                        | TIMESTAMP                                |
        | local timestamp   | {"type":"long","logicalType":"local-timestamp-micros"}                                                  | TIMESTAMP_NTZ                            |
        | record            | {"type":"record","name":"s","fields":[{"name":"a","type":"int"},{"name":"b","type":"string"}]}          | STRUCT<a: INT NOT NULL, b: STRING NOT NULL> |
        | nullable union    | {"type":"record","name":"s","fields":[{"name":"u","type":["null","int"]}]}                              | STRUCT<u: INT>                           |
        | int long union    | ["int","long"]                                                                                          | BIGINT                                   |

  Rule: to_avro encodes values to Avro binary

    Scenario Outline: to_avro: <case>
      When query
        """
        SELECT hex(to_avro(<expr>)) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case    | expr                  | result           |
        | int     | 5                     | 0A               |
        | long    | CAST(-1 AS BIGINT)    | 01               |
        | string  | 'ab'                  | 046162           |
        | double  | CAST(1.5 AS DOUBLE)   | 000000000000F83F |
        | boolean | true                  | 01               |
        | binary  | X'0102'               | 040102           |

  Rule: from_avro decodes Avro binary

    Scenario Outline: from_avro: <case>
      When query
        """
        SELECT from_avro(unhex('<input>'), '<schema>') AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case   | input            | schema    | result |
        | int    | 0A               | "int"     | 5      |
        | long   | 01               | "long"    | -1     |
        | string | 046162           | "string"  | ab     |
        | double | 000000000000F83F | "double"  | 1.5    |

  Rule: to_avro and from_avro round trip

    Scenario: round trip of a string
      When query
        """
        SELECT from_avro(to_avro('hello'), '"string"') AS result
        """
      Then query result
        | result |
        | hello  |
