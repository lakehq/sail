# SPDX-License-Identifier: Apache-2.0

@spark-4
Feature: DataFrame.toArrow() datatype coverage

  Rule: Primitive and numeric types

    Scenario: Boolean and signed integer types with boundary values and nulls
      When query
        """
        SELECT
          id,
          CAST(b AS BOOLEAN) AS c_bool,
          CAST(i8 AS TINYINT) AS c_tinyint,
          CAST(i16 AS SMALLINT) AS c_smallint,
          CAST(i32 AS INT) AS c_int,
          CAST(i64 AS BIGINT) AS c_bigint
        FROM VALUES
          (1, true, -128, -32768, -2147483648, -9223372036854775808),
          (2, false, 0, 0, 0, 0),
          (3, true, 127, 32767, 2147483647, 9223372036854775807),
          (4, NULL, NULL, NULL, NULL, NULL)
        AS t(id, b, i8, i16, i32, i64)
        ORDER BY id
        """
      Then query arrow column types
        | column     | type  |
        | id         | int32 |
        | c_bool     | bool  |
        | c_tinyint  | int8  |
        | c_smallint | int16 |
        | c_int      | int32 |
        | c_bigint   | int64 |
      Then query arrow result ordered
        | id | c_bool | c_tinyint | c_smallint | c_int       | c_bigint             |
        | 1  | true   | -128      | -32768     | -2147483648 | -9223372036854775808 |
        | 2  | false  | 0         | 0          | 0           | 0                    |
        | 3  | true   | 127       | 32767      | 2147483647  | 9223372036854775807  |
        | 4  | NULL   | NULL      | NULL       | NULL        | NULL                 |

    Scenario: Floating-point types including special IEEE 754 values and nulls
      When query
        """
        SELECT
          id,
          CAST(f AS FLOAT) AS c_float,
          CAST(d AS DOUBLE) AS c_double
        FROM VALUES
          (1, '1.5', '2.25'),
          (2, '-0.5', '-123.5'),
          (3, '-0.0', '-0.0'),
          (4, 'NaN', 'NaN'),
          (5, 'Infinity', 'Infinity'),
          (6, '-Infinity', '-Infinity'),
          (7, NULL, NULL)
        AS t(id, f, d)
        ORDER BY id
        """
      Then query arrow column types
        | column   | type   |
        | id       | int32  |
        | c_float  | float  |
        | c_double | double |
      Then query arrow result ordered
        | id | c_float | c_double |
        | 1  | 1.5     | 2.25     |
        | 2  | -0.5    | -123.5   |
        | 3  | -0.0    | -0.0     |
        | 4  | nan     | nan      |
        | 5  | inf     | inf      |
        | 6  | -inf    | -inf     |
        | 7  | NULL    | NULL     |

    Scenario: String, character, binary, and void types
      When query
        """
        SELECT
          id,
          s AS c_string,
          CAST(ch AS CHAR(5)) AS c_char,
          CAST(vc AS VARCHAR(10)) AS c_varchar,
          b AS c_binary,
          CAST(NULL AS VOID) AS c_void
        FROM VALUES
          (1, 'hello', 'hi', 'world', X'deadbeef'),
          (2, '你好👋', '', 'abc', X''),
          (3, CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS BINARY))
        AS t(id, s, ch, vc, b)
        ORDER BY id
        """
      Then query arrow column types
        | column    | type   |
        | id        | int32  |
        | c_string  | string |
        | c_char    | string |
        | c_varchar | string |
        | c_binary  | binary |
        | c_void    | null   |
      Then query arrow result ordered
        | id | c_string | c_char | c_varchar | c_binary   | c_void |
        | 1  | hello    | hi     | world     | 0xdeadbeef | NULL   |
        | 2  | 你好👋   |        | abc       | 0x         | NULL   |
        | 3  | NULL     | NULL   | NULL      | NULL       | NULL   |

  Rule: Decimal precision and scale boundaries

    Scenario: Decimal types across precision and scale boundaries
      When query
        """
        SELECT
          id,
          CAST(d1 AS DECIMAL(1, 0)) AS d_1_0,
          CAST(d7 AS DECIMAL(7, 2)) AS d_7_2,
          CAST(d18 AS DECIMAL(18, 4)) AS d_18_4,
          CAST(d38_0 AS DECIMAL(38, 0)) AS d_38_0,
          CAST(d38_2 AS DECIMAL(38, 2)) AS d_38_2,
          CAST(d38_38 AS DECIMAL(38, 38)) AS d_38_38
        FROM VALUES
          (
            1,
            '9',
            '12345.67',
            '12345678901234.5678',
            '99999999999999999999999999999999999999',
            '123456789012345678901234567890123456.78',
            '0.12345678901234567890123456789012345678'
          ),
          (
            2,
            '-9',
            '-12345.67',
            '-12345678901234.5678',
            '-99999999999999999999999999999999999999',
            '-123456789012345678901234567890123456.78',
            '-0.12345678901234567890123456789012345678'
          ),
          (
            3,
            '0',
            '0.00',
            '0.0000',
            '0',
            '0.00',
            '0.00000000000000000000000000000000000000'
          ),
          (4, NULL, NULL, NULL, NULL, NULL, NULL)
        AS t(id, d1, d7, d18, d38_0, d38_2, d38_38)
        ORDER BY id
        """
      Then query arrow column types
        | column  | type               |
        | id      | int32              |
        | d_1_0   | decimal128(1, 0)   |
        | d_7_2   | decimal128(7, 2)   |
        | d_18_4  | decimal128(18, 4)  |
        | d_38_0  | decimal128(38, 0)  |
        | d_38_2  | decimal128(38, 2)  |
        | d_38_38 | decimal128(38, 38) |
      Then query arrow result ordered
        | id | d_1_0 | d_7_2     | d_18_4               | d_38_0                                  | d_38_2                                   | d_38_38                                   |
        | 1  | 9     | 12345.67  | 12345678901234.5678  | 99999999999999999999999999999999999999  | 123456789012345678901234567890123456.78  | 0.12345678901234567890123456789012345678  |
        | 2  | -9    | -12345.67 | -12345678901234.5678 | -99999999999999999999999999999999999999 | -123456789012345678901234567890123456.78 | -0.12345678901234567890123456789012345678 |
        | 3  | 0     | 0.00      | 0.0000               | 0                                       | 0.00                                     | 0.00000000000000000000000000000000000000  |
        | 4  | NULL  | NULL      | NULL                 | NULL                                    | NULL                                     | NULL                                      |

    Scenario Outline: avg and mean on high-precision decimals stay bounded to decimal128(38, s) (<label>)
      When query
        """
        SELECT avg(v) AS a, mean(v) AS m
        FROM VALUES
          (CAST(<v1> AS DECIMAL(<p>, <s>))),
          (CAST(<v2> AS DECIMAL(<p>, <s>)))
        AS t(v)
        """
      Then query arrow column types
        | column | type                 |
        | a      | decimal128(38, <rs>) |
        | m      | decimal128(38, <rs>) |
      Then query arrow result ordered
        | a        | m        |
        | <result> | <result> |

      Examples:
        | label | p  | s  | v1   | v2   | rs | result                                   |
        | 35_2  | 35 | 2  | 1.00 | 2.00 | 6  | 1.500000                                 |
        | 38_2  | 38 | 2  | 1.00 | 2.00 | 6  | 1.500000                                 |
        | 38_35 | 38 | 35 | 0.10 | 0.20 | 38 | 0.15000000000000000000000000000000000000 |
        | 38_38 | 38 | 38 | 0.10 | 0.20 | 38 | 0.15000000000000000000000000000000000000 |

    Scenario: avg DISTINCT on DECIMAL(38, 2) converts cleanly to decimal128(38, 6)
      When query
        """
        SELECT avg(DISTINCT v) AS c
        FROM VALUES
          (CAST(1.00 AS DECIMAL(38, 2))),
          (CAST(2.00 AS DECIMAL(38, 2))),
          (CAST(2.00 AS DECIMAL(38, 2))),
          (CAST(NULL AS DECIMAL(38, 2)))
        AS t(v)
        """
      Then query arrow column types
        | column | type              |
        | c      | decimal128(38, 6) |
      Then query arrow result ordered
        | c        |
        | 1.500000 |

    Scenario: CASE WHEN with scalar avg subqueries on DECIMAL(38, 2) converts cleanly to decimal128(38, 6)
      When query
        """
        SELECT
          CASE
            WHEN (SELECT count(*) FROM VALUES (1), (2) AS c(x)) > 1
              THEN (SELECT avg(v) FROM VALUES (CAST(1.00 AS DECIMAL(38, 2))), (CAST(3.00 AS DECIMAL(38, 2))) AS t1(v))
            ELSE (SELECT avg(v) FROM VALUES (CAST(10.00 AS DECIMAL(38, 2))), (CAST(20.00 AS DECIMAL(38, 2))) AS t2(v))
          END AS c
        """
      Then query arrow column types
        | column | type              |
        | c      | decimal128(38, 6) |
      Then query arrow result ordered
        | c        |
        | 2.000000 |

    Scenario Outline: Window avg over sum of high-precision decimals converts cleanly to decimal128(38, 6) (DECIMAL(<p>, 2))
      When query
        """
        SELECT
          k,
          avg(sum_v) OVER (PARTITION BY p) AS avg_sum
        FROM (
          SELECT p, k, sum(v) AS sum_v
          FROM VALUES
            ('p1', 'k1', CAST(1.00 AS DECIMAL(<p>, 2))),
            ('p1', 'k1', CAST(2.00 AS DECIMAL(<p>, 2))),
            ('p1', 'k2', CAST(5.00 AS DECIMAL(<p>, 2)))
          AS t(p, k, v)
          GROUP BY p, k
        ) s
        ORDER BY k
        """
      Then query arrow column types
        | column  | type              |
        | k       | string            |
        | avg_sum | decimal128(38, 6) |
      Then query arrow result ordered
        | k  | avg_sum  |
        | k1 | 4.000000 |
        | k2 | 4.000000 |

      Examples:
        | p  |
        | 28 |
        | 38 |

  Rule: Temporal and interval types

    Scenario: Date, timestamp, and timestamp_ntz values including pre-epoch and nulls
      When query
        """
        SELECT
          id,
          d AS c_date,
          ts AS c_timestamp,
          ts_ntz AS c_timestamp_ntz
        FROM VALUES
          (1, DATE '2024-01-15', TIMESTAMP '2024-01-15 10:30:45.123456', TIMESTAMP_NTZ '2024-01-15 10:30:45.123456'),
          (2, DATE '1970-01-01', TIMESTAMP '1969-12-31 23:59:59.500000', TIMESTAMP_NTZ '1969-12-31 23:59:59.500000'),
          (3, DATE '1900-01-01', TIMESTAMP '1900-01-01 00:00:00', TIMESTAMP_NTZ '1900-01-01 00:00:00'),
          (4, CAST(NULL AS DATE), CAST(NULL AS TIMESTAMP), CAST(NULL AS TIMESTAMP_NTZ))
        AS t(id, d, ts, ts_ntz)
        ORDER BY id
        """
      Then query arrow column types
        | column          | type                  |
        | id              | int32                 |
        | c_date          | date32[day]           |
        | c_timestamp     | timestamp[us, tz=UTC] |
        | c_timestamp_ntz | timestamp[us]         |
      Then query arrow result ordered
        | id | c_date     | c_timestamp                      | c_timestamp_ntz            |
        | 1  | 2024-01-15 | 2024-01-15 10:30:45.123456+00:00 | 2024-01-15 10:30:45.123456 |
        | 2  | 1970-01-01 | 1969-12-31 23:59:59.500000+00:00 | 1969-12-31 23:59:59.500000 |
        | 3  | 1900-01-01 | 1900-01-01 00:00:00+00:00        | 1900-01-01 00:00:00        |
        | 4  | NULL       | NULL                             | NULL                       |

    Scenario: Timestamp keeps UTC Arrow timezone under non-UTC session timezone while timestamp_ntz stays naive
      Given config spark.sql.session.timeZone = America/Los_Angeles
      When query
        """
        SELECT
          TIMESTAMP '2024-01-15 10:30:45.123456' AS c_timestamp,
          TIMESTAMP_NTZ '2024-01-15 10:30:45.123456' AS c_timestamp_ntz
        """
      Then query arrow column types
        | column          | type                  |
        | c_timestamp     | timestamp[us, tz=UTC] |
        | c_timestamp_ntz | timestamp[us]         |
      Then query arrow result ordered
        | c_timestamp                      | c_timestamp_ntz            |
        | 2024-01-15 18:30:45.123456+00:00 | 2024-01-15 10:30:45.123456 |

    @spark-4.1
    Scenario: Time types across supported precisions materialize as time64[ns]
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          id,
          t_default,
          CAST(t0 AS TIME(0)) AS t_0,
          CAST(t3 AS TIME(3)) AS t_3,
          CAST(t6 AS TIME(6)) AS t_6
        FROM VALUES
          (1, TIME '10:30:45.123456', TIME '10:30:45', TIME '10:30:45.123', TIME '10:30:45.123456'),
          (2, TIME '00:00:00', TIME '00:00:00', TIME '00:00:00', TIME '00:00:00'),
          (3, TIME '23:59:59.999999', TIME '23:59:59', TIME '23:59:59.999', TIME '23:59:59.999999'),
          (4, CAST(NULL AS TIME), CAST(NULL AS TIME), CAST(NULL AS TIME), CAST(NULL AS TIME))
        AS t(id, t_default, t0, t3, t6)
        ORDER BY id
        """
      Then query arrow column types
        | column    | type       |
        | id        | int32      |
        | t_default | time64[ns] |
        | t_0       | time64[ns] |
        | t_3       | time64[ns] |
        | t_6       | time64[ns] |
      Then query arrow result ordered
        | id | t_default       | t_0      | t_3             | t_6             |
        | 1  | 10:30:45.123456 | 10:30:45 | 10:30:45.123000 | 10:30:45.123456 |
        | 2  | 00:00:00        | 00:00:00 | 00:00:00        | 00:00:00        |
        | 3  | 23:59:59.999999 | 23:59:59 | 23:59:59.999000 | 23:59:59.999999 |
        | 4  | NULL            | NULL     | NULL            | NULL            |

    Scenario: Day-time interval variants materialize as duration[us]
      When query
        """
        SELECT
          id,
          d_s,
          d_only,
          h_only,
          m_only,
          s_only,
          d_h,
          d_m,
          h_m,
          h_s,
          m_s
        FROM VALUES
          (
            1,
            INTERVAL '1 02:03:04.567890' DAY TO SECOND,
            INTERVAL '5' DAY,
            INTERVAL '3' HOUR,
            INTERVAL '45' MINUTE,
            INTERVAL '12.5' SECOND,
            INTERVAL '1 02' DAY TO HOUR,
            INTERVAL '1 02:03' DAY TO MINUTE,
            INTERVAL '02:03' HOUR TO MINUTE,
            INTERVAL '02:03:04' HOUR TO SECOND,
            INTERVAL '03:04.5' MINUTE TO SECOND
          ),
          (
            2,
            INTERVAL '-1 00:00:00' DAY TO SECOND,
            INTERVAL '0' DAY,
            INTERVAL '-2' HOUR,
            INTERVAL '-15' MINUTE,
            INTERVAL '-0.25' SECOND,
            INTERVAL '-1 00' DAY TO HOUR,
            INTERVAL '0 00:00' DAY TO MINUTE,
            INTERVAL '00:00' HOUR TO MINUTE,
            INTERVAL '00:00:00' HOUR TO SECOND,
            INTERVAL '00:00' MINUTE TO SECOND
          ),
          (
            3,
            CAST(NULL AS INTERVAL DAY TO SECOND),
            CAST(NULL AS INTERVAL DAY),
            CAST(NULL AS INTERVAL HOUR),
            CAST(NULL AS INTERVAL MINUTE),
            CAST(NULL AS INTERVAL SECOND),
            CAST(NULL AS INTERVAL DAY TO HOUR),
            CAST(NULL AS INTERVAL DAY TO MINUTE),
            CAST(NULL AS INTERVAL HOUR TO MINUTE),
            CAST(NULL AS INTERVAL HOUR TO SECOND),
            CAST(NULL AS INTERVAL MINUTE TO SECOND)
          )
        AS t(id, d_s, d_only, h_only, m_only, s_only, d_h, d_m, h_m, h_s, m_s)
        ORDER BY id
        """
      Then query arrow column types
        | column | type         |
        | id     | int32        |
        | d_s    | duration[us] |
        | d_only | duration[us] |
        | h_only | duration[us] |
        | m_only | duration[us] |
        | s_only | duration[us] |
        | d_h    | duration[us] |
        | d_m    | duration[us] |
        | h_m    | duration[us] |
        | h_s    | duration[us] |
        | m_s    | duration[us] |
      Then query arrow result ordered
        | id | d_s                    | d_only         | h_only          | m_only          | s_only          | d_h            | d_m            | h_m     | h_s     | m_s             |
        | 1  | 1 day, 2:03:04.567890  | 5 days, 0:00:00 | 3:00:00         | 0:45:00         | 0:00:12.500000  | 1 day, 2:00:00 | 1 day, 2:03:00 | 2:03:00 | 2:03:04 | 0:03:04.500000  |
        | 2  | -1 day, 0:00:00        | 0:00:00        | -1 day, 22:00:00 | -1 day, 23:45:00 | -1 day, 23:59:59.750000 | -1 day, 0:00:00 | 0:00:00 | 0:00:00 | 0:00:00 | 0:00:00 |
        | 3  | NULL                   | NULL           | NULL            | NULL            | NULL            | NULL           | NULL           | NULL    | NULL    | NULL            |

    Scenario Outline: Unsupported interval types are rejected by toArrow (<label>)
      When query
        """
        SELECT <expr> AS c
        """
      Then query arrow error UNSUPPORTED_DATA_TYPE_FOR_ARROW_CONVERSION

      Examples:
        | label             | expr                               |
        | year to month     | INTERVAL '1-2' YEAR TO MONTH       |
        | year              | INTERVAL '3' YEAR                  |
        | month             | INTERVAL '6' MONTH                 |
        | calendar interval | INTERVAL 1 YEAR 2 DAYS             |

  Rule: Variant and user-defined types

    Scenario: Variant column from parse_json with non-null and null rows
      When query
        """
        SELECT id, parse_json(v) AS c_variant
        FROM VALUES
          (1, '{"a": 1}'),
          (2, CAST(NULL AS STRING))
        AS t(id, v)
        ORDER BY id
        """
      Then query column types
        | column    | type    |
        | id        | int     |
        | c_variant | variant |
      Then query arrow column types
        | column    | type                                                                |
        | id        | int32                                                               |
        | c_variant | struct<value: binary not null, metadata: binary not null> [variant] |
      Then query arrow result ordered
        | id | c_variant |
        | 1  | {"a":1}   |
        | 2  | NULL      |

    Scenario: Empty variant DataFrame preserves Arrow variant struct schema
      When query
        """
        SELECT parse_json('{"a": 1}') AS c_variant WHERE false
        """
      Then query arrow column types
        | column    | type                                                                |
        | c_variant | struct<value: binary not null, metadata: binary not null> [variant] |
      Then query arrow result ordered
        | c_variant |

    Scenario: User-defined type materializes as its underlying Arrow SQL type
      When dataframe with python UDT
      Then dataframe arrow column types
        | column | type                           |
        | id     | int32                          |
        | point  | list<element: double not null> |
      Then dataframe arrow result ordered
        | id | point      |
        | 1  | [3.0, 4.0] |
        | 2  | NULL       |

  Rule: Complex and nested types

    Scenario: Arrays with non-null elements, null elements, empty arrays, and nulls
      When query
        """
        SELECT
          id,
          c_array
        FROM VALUES
          (1, array(1, 2)),
          (2, array(1, CAST(NULL AS INT), 3)),
          (3, CAST(array() AS ARRAY<INT>)),
          (4, CAST(NULL AS ARRAY<INT>))
        AS t(id, c_array)
        ORDER BY id
        """
      Then query arrow column types
        | column  | type                 |
        | id      | int32                |
        | c_array | list<element: int32> |
      Then query arrow result ordered
        | id | c_array      |
        | 1  | [1, 2]       |
        | 2  | [1, NULL, 3] |
        | 3  | []           |
        | 4  | NULL         |

    Scenario: Non-nullable array elements retain not-null Arrow element type
      When query
        """
        SELECT array(1, 2) AS arr_nonnull
        """
      Then query arrow column types
        | column      | type                          |
        | arr_nonnull | list<element: int32 not null> |
      Then query arrow result ordered
        | arr_nonnull |
        | [1, 2]      |

    Scenario: Maps with non-null entries, null values, empty maps, and nulls
      When query
        """
        SELECT
          id,
          m AS c_map
        FROM VALUES
          (1, map('a', 1, 'b', CAST(NULL AS INT))),
          (2, CAST(map() AS MAP<STRING, INT>)),
          (3, CAST(NULL AS MAP<STRING, INT>))
        AS t(id, m)
        ORDER BY id
        """
      Then query arrow column types
        | column | type               |
        | id     | int32              |
        | c_map  | map<string, int32> |
      Then query arrow result ordered
        | id | c_map                |
        | 1  | [(a, 1), (b, NULL)]  |
        | 2  | []                   |
        | 3  | NULL                 |

    Scenario: Structs with non-null fields, null fields, and null structs
      When query
        """
        SELECT
          id,
          s AS c_struct
        FROM VALUES
          (1, CAST(named_struct('a', 1, 'b', 'x') AS STRUCT<a: INT, b: STRING>)),
          (2, CAST(named_struct('a', NULL, 'b', 'y') AS STRUCT<a: INT, b: STRING>)),
          (3, CAST(NULL AS STRUCT<a: INT, b: STRING>))
        AS t(id, s)
        ORDER BY id
        """
      Then query arrow column types
        | column   | type                        |
        | id       | int32                       |
        | c_struct | struct<a: int32, b: string> |
      Then query arrow result ordered
        | id | c_struct         |
        | 1  | {a: 1, b: x}     |
        | 2  | {a: NULL, b: y}  |
        | 3  | NULL             |

    Scenario: Nested arrays of structs and maps of decimal arrays
      When query
        """
        SELECT
          id,
          arr_s,
          map_arr_d
        FROM VALUES
          (
            1,
            CAST(
              array(
                named_struct('k', 'a', 'v', CAST(1.25 AS DECIMAL(10, 2))),
                named_struct('k', CAST(NULL AS STRING), 'v', CAST(NULL AS DECIMAL(10, 2))),
                CAST(NULL AS STRUCT<k: STRING, v: DECIMAL(10, 2)>)
              ) AS ARRAY<STRUCT<k: STRING, v: DECIMAL(10, 2)>>
            ),
            map(
              'k',
              array(CAST(12.34 AS DECIMAL(38, 2)), CAST(NULL AS DECIMAL(38, 2))),
              'empty',
              CAST(array() AS ARRAY<DECIMAL(38, 2)>),
              'null_arr',
              CAST(NULL AS ARRAY<DECIMAL(38, 2)>)
            )
          ),
          (
            2,
            CAST(array() AS ARRAY<STRUCT<k: STRING, v: DECIMAL(10, 2)>>),
            CAST(map() AS MAP<STRING, ARRAY<DECIMAL(38, 2)>>)
          ),
          (
            3,
            CAST(NULL AS ARRAY<STRUCT<k: STRING, v: DECIMAL(10, 2)>>),
            CAST(NULL AS MAP<STRING, ARRAY<DECIMAL(38, 2)>>)
          )
        AS t(id, arr_s, map_arr_d)
        ORDER BY id
        """
      Then query arrow column types
        | column    | type                                                        |
        | id        | int32                                                       |
        | arr_s     | list<element: struct<k: string, v: decimal128(10, 2)>>      |
        | map_arr_d | map<string, list<element: decimal128(38, 2)>>               |
      Then query arrow result ordered
        | id | arr_s                                            | map_arr_d                                                 |
        | 1  | [{k: a, v: 1.25}, {k: NULL, v: NULL}, NULL]      | [(k, [12.34, NULL]), (empty, []), (null_arr, NULL)]       |
        | 2  | []                                               | []                                                        |
        | 3  | NULL                                             | NULL                                                      |

    Scenario: Nested timestamps inside structs, arrays, and maps preserve UTC timezone
      Given config spark.sql.session.timeZone = America/Los_Angeles
      When query
        """
        SELECT
          CAST(
            named_struct(
              'ts', TIMESTAMP '2024-01-15 10:30:45',
              'ts_ntz', TIMESTAMP_NTZ '2024-01-15 10:30:45'
            ) AS STRUCT<ts: TIMESTAMP, ts_ntz: TIMESTAMP_NTZ>
          ) AS s_ts,
          array(TIMESTAMP '2024-01-15 10:30:45', CAST(NULL AS TIMESTAMP)) AS arr_ts,
          map('k', TIMESTAMP_NTZ '2024-01-15 10:30:45') AS map_ts_ntz
        """
      Then query arrow column types
        | column     | type                                                         |
        | s_ts       | struct<ts: timestamp[us, tz=UTC], ts_ntz: timestamp[us]>     |
        | arr_ts     | list<element: timestamp[us, tz=UTC]>                         |
        | map_ts_ntz | map<string, timestamp[us]>                                   |
      Then query arrow result ordered
        | s_ts                                                                  | arr_ts                              | map_ts_ntz                       |
        | {ts: 2024-01-15 18:30:45+00:00, ts_ntz: 2024-01-15 10:30:45}          | [2024-01-15 18:30:45+00:00, NULL]   | [(k, 2024-01-15 10:30:45)]       |

    Scenario: Duplicate field names in a struct are rejected by toArrow
      When query
        """
        SELECT struct(1 AS a, 2 AS a) AS s
        """
      Then query arrow error DUPLICATED_FIELD_NAME_IN_ARROW_STRUCT

  Rule: Empty DataFrames and all-null columns

    Scenario: Empty DataFrame preserves Arrow schema across all core datatypes
      When query
        """
        SELECT
          CAST(NULL AS BOOLEAN) AS c_bool,
          CAST(NULL AS TINYINT) AS c_tinyint,
          CAST(NULL AS SMALLINT) AS c_smallint,
          CAST(NULL AS INT) AS c_int,
          CAST(NULL AS BIGINT) AS c_bigint,
          CAST(NULL AS FLOAT) AS c_float,
          CAST(NULL AS DOUBLE) AS c_double,
          CAST(NULL AS DECIMAL(1, 0)) AS c_dec_1_0,
          CAST(NULL AS DECIMAL(7, 2)) AS c_dec_7_2,
          CAST(NULL AS DECIMAL(18, 4)) AS c_dec_18_4,
          CAST(NULL AS DECIMAL(38, 0)) AS c_dec_38_0,
          CAST(NULL AS DECIMAL(38, 2)) AS c_dec_38_2,
          CAST(NULL AS DECIMAL(38, 38)) AS c_dec_38_38,
          CAST(NULL AS STRING) AS c_string,
          CAST(NULL AS BINARY) AS c_binary,
          CAST(NULL AS VOID) AS c_void,
          CAST(NULL AS DATE) AS c_date,
          CAST(NULL AS TIMESTAMP) AS c_timestamp,
          CAST(NULL AS TIMESTAMP_NTZ) AS c_timestamp_ntz,
          CAST(NULL AS INTERVAL DAY TO SECOND) AS c_interval,
          CAST(NULL AS ARRAY<INT>) AS c_array,
          CAST(NULL AS MAP<STRING, INT>) AS c_map,
          CAST(NULL AS STRUCT<a: INT, b: STRING>) AS c_struct
        WHERE false
        """
      Then query arrow column types
        | column          | type                        |
        | c_bool          | bool                        |
        | c_tinyint       | int8                        |
        | c_smallint      | int16                       |
        | c_int           | int32                       |
        | c_bigint        | int64                       |
        | c_float         | float                       |
        | c_double        | double                      |
        | c_dec_1_0       | decimal128(1, 0)            |
        | c_dec_7_2       | decimal128(7, 2)            |
        | c_dec_18_4      | decimal128(18, 4)           |
        | c_dec_38_0      | decimal128(38, 0)           |
        | c_dec_38_2      | decimal128(38, 2)           |
        | c_dec_38_38     | decimal128(38, 38)          |
        | c_string        | string                      |
        | c_binary        | binary                      |
        | c_void          | null                        |
        | c_date          | date32[day]                 |
        | c_timestamp     | timestamp[us, tz=UTC]       |
        | c_timestamp_ntz | timestamp[us]               |
        | c_interval      | duration[us]                |
        | c_array         | list<element: int32>        |
        | c_map           | map<string, int32>          |
        | c_struct        | struct<a: int32, b: string> |
      Then query arrow result ordered
        | c_bool | c_tinyint | c_smallint | c_int | c_bigint | c_float | c_double | c_dec_1_0 | c_dec_7_2 | c_dec_18_4 | c_dec_38_0 | c_dec_38_2 | c_dec_38_38 | c_string | c_binary | c_void | c_date | c_timestamp | c_timestamp_ntz | c_interval | c_array | c_map | c_struct |

    @spark-4.1
    Scenario: Empty DataFrame preserves Arrow schema for TIME precisions
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          CAST(NULL AS TIME(0)) AS c_time_0,
          CAST(NULL AS TIME(3)) AS c_time_3,
          CAST(NULL AS TIME(6)) AS c_time_6
        WHERE false
        """
      Then query arrow column types
        | column   | type       |
        | c_time_0 | time64[ns] |
        | c_time_3 | time64[ns] |
        | c_time_6 | time64[ns] |
      Then query arrow result ordered
        | c_time_0 | c_time_3 | c_time_6 |

    Scenario: All-null multi-row DataFrame preserves Arrow types and null rows
      When query
        """
        SELECT
          CAST(NULL AS BOOLEAN) AS c_bool,
          CAST(NULL AS TINYINT) AS c_tinyint,
          CAST(NULL AS SMALLINT) AS c_smallint,
          CAST(NULL AS INT) AS c_int,
          CAST(NULL AS BIGINT) AS c_bigint,
          CAST(NULL AS FLOAT) AS c_float,
          CAST(NULL AS DOUBLE) AS c_double,
          CAST(NULL AS DECIMAL(38, 2)) AS c_dec,
          CAST(NULL AS STRING) AS c_string,
          CAST(NULL AS BINARY) AS c_binary,
          CAST(NULL AS VOID) AS c_void,
          CAST(NULL AS DATE) AS c_date,
          CAST(NULL AS TIMESTAMP) AS c_timestamp,
          CAST(NULL AS TIMESTAMP_NTZ) AS c_timestamp_ntz,
          CAST(NULL AS INTERVAL DAY TO SECOND) AS c_interval,
          CAST(NULL AS ARRAY<INT>) AS c_array,
          CAST(NULL AS MAP<STRING, INT>) AS c_map,
          CAST(NULL AS STRUCT<a: INT, b: STRING>) AS c_struct
        FROM VALUES (1), (2) AS t(id)
        """
      Then query arrow column types
        | column          | type                        |
        | c_bool          | bool                        |
        | c_tinyint       | int8                        |
        | c_smallint      | int16                       |
        | c_int           | int32                       |
        | c_bigint        | int64                       |
        | c_float         | float                       |
        | c_double        | double                      |
        | c_dec           | decimal128(38, 2)           |
        | c_string        | string                      |
        | c_binary        | binary                      |
        | c_void          | null                        |
        | c_date          | date32[day]                 |
        | c_timestamp     | timestamp[us, tz=UTC]       |
        | c_timestamp_ntz | timestamp[us]               |
        | c_interval      | duration[us]                |
        | c_array         | list<element: int32>        |
        | c_map           | map<string, int32>          |
        | c_struct        | struct<a: int32, b: string> |
      Then query arrow result ordered
        | c_bool | c_tinyint | c_smallint | c_int | c_bigint | c_float | c_double | c_dec | c_string | c_binary | c_void | c_date | c_timestamp | c_timestamp_ntz | c_interval | c_array | c_map | c_struct |
        | NULL   | NULL      | NULL       | NULL  | NULL     | NULL    | NULL     | NULL  | NULL     | NULL     | NULL   | NULL   | NULL        | NULL            | NULL       | NULL    | NULL  | NULL     |
        | NULL   | NULL      | NULL       | NULL  | NULL     | NULL    | NULL     | NULL  | NULL     | NULL     | NULL   | NULL   | NULL        | NULL            | NULL       | NULL    | NULL  | NULL     |

    Scenario: Zero-column DataFrame converts to an empty Arrow table
      When dataframe for empty columns
      Then dataframe arrow is empty
