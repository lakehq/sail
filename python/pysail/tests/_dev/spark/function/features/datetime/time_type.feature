# SPDX-License-Identifier: Apache-2.0

Feature: TIME data type support

  Rule: TIME literal syntax

    Scenario Outline: Literal: <case>
      When query
        """
        SELECT TIME <lit> AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                            | lit               | result          |
        | basic time literal              | '10:30:45'        | 10:30:45        |
        | time with microseconds          | '14:25:36.123456' | 14:25:36.123456 |
        | midnight                        | '00:00:00'        | 00:00:00        |
        | one microsecond before midnight | '23:59:59.999999' | 23:59:59.999999 |

  Rule: TIME in table operations

    Scenario: select from table with TIME column
      When query
        """
        SELECT * FROM VALUES
          (TIME '09:00:00'),
          (TIME '12:30:00'),
          (TIME '18:45:00')
        AS t(time_col)
        ORDER BY time_col
        """
      Then query result ordered
        | time_col |
        | 09:00:00 |
        | 12:30:00 |
        | 18:45:00 |

    Scenario: filter by TIME value
      When query
        """
        SELECT time_col FROM VALUES
          (TIME '08:00:00'),
          (TIME '12:00:00'),
          (TIME '16:00:00')
        AS t(time_col)
        WHERE time_col > TIME '10:00:00'
        ORDER BY time_col
        """
      Then query result ordered
        | time_col |
        | 12:00:00 |
        | 16:00:00 |

  Rule: NULL handling

    Scenario: TIME column with NULLs
      When query
        """
        SELECT time_col FROM VALUES
          (TIME '10:00:00'),
          (NULL),
          (TIME '14:00:00')
        AS t(time_col)
        WHERE time_col IS NOT NULL
        ORDER BY time_col
        """
      Then query result ordered
        | time_col |
        | 10:00:00 |
        | 14:00:00 |

  Rule: Precision levels

    Scenario Outline: Precision: <case>
      When query
        """
        SELECT TIME <lit> AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                  | lit               | result          |
        | second precision      | '12:34:56'        | 12:34:56        |
        | millisecond precision | '12:34:56.123'    | 12:34:56.123    |
        | microsecond precision | '12:34:56.123456' | 12:34:56.123456 |

    @spark-4.1
    Scenario: TIME literal precisions 7 to 9 and >9 rejection
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          typeof(TIME '12:34:56') AS t_def,
          typeof(TIME '12:34:56.12') AS t_sub6,
          typeof(TIME '12:34:56.1234567') AS t7,
          typeof(TIME '12:34:56.12345678') AS t8,
          typeof(TIME '12:34:56.123456789') AS t9
        """
      Then query result
        | t_def   | t_sub6  | t7      | t8      | t9      |
        | time(6) | time(6) | time(7) | time(8) | time(9) |
      Then query schema
        """
        root
         |-- t_def: string (nullable = false)
         |-- t_sub6: string (nullable = false)
         |-- t7: string (nullable = false)
         |-- t8: string (nullable = false)
         |-- t9: string (nullable = false)
        """

    @spark-4.1
    Scenario: TIME literal with more than 9 fractional digits is rejected
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT TIME '12:34:56.1234567890'
        """
      Then query error INVALID_TIME_LITERAL_PRECISION

  Rule: TIME(0..9) DDL and WITHOUT TIME ZONE grammar

    @spark-4.1
    Scenario: CREATE TABLE supports TIME(0..9) and WITHOUT TIME ZONE
      Given config spark.sql.timeType.enabled = true
      Given final statement
        """
        DROP TABLE IF EXISTS time_all_precisions
        """
      Given statement
        """
        CREATE TABLE time_all_precisions (
          t_def TIME,
          t_ntz TIME WITHOUT TIME ZONE,
          t0 TIME(0),
          t1 TIME(1) WITHOUT TIME ZONE,
          t2 TIME(2),
          t3 TIME(3),
          t4 TIME(4),
          t5 TIME(5) WITHOUT TIME ZONE,
          t6 TIME(6) WITHOUT TIME ZONE,
          t7 TIME(7),
          t8 TIME(8) WITHOUT TIME ZONE,
          t9 TIME(9) WITHOUT TIME ZONE
        ) USING parquet
        """
      When query
        """
        SELECT * FROM time_all_precisions
        """
      Then query schema
        """
        root
         |-- t_def: time(6) (nullable = true)
         |-- t_ntz: time(6) (nullable = true)
         |-- t0: time(0) (nullable = true)
         |-- t1: time(1) (nullable = true)
         |-- t2: time(2) (nullable = true)
         |-- t3: time(3) (nullable = true)
         |-- t4: time(4) (nullable = true)
         |-- t5: time(5) (nullable = true)
         |-- t6: time(6) (nullable = true)
         |-- t7: time(7) (nullable = true)
         |-- t8: time(8) (nullable = true)
         |-- t9: time(9) (nullable = true)
        """
      When query
        """
        DESCRIBE TABLE time_all_precisions
        """
      Then query result
        | col_name | data_type | comment |
        | t_def    | time(6)   | NULL    |
        | t_ntz    | time(6)   | NULL    |
        | t0       | time(0)   | NULL    |
        | t1       | time(1)   | NULL    |
        | t2       | time(2)   | NULL    |
        | t3       | time(3)   | NULL    |
        | t4       | time(4)   | NULL    |
        | t5       | time(5)   | NULL    |
        | t6       | time(6)   | NULL    |
        | t7       | time(7)   | NULL    |
        | t8       | time(8)   | NULL    |
        | t9       | time(9)   | NULL    |

    @spark-4.1
    Scenario Outline: Invalid TIME DDL type <bad_type> is rejected
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT CAST(NULL AS <bad_type>)
        """
      Then query error <err>

      Examples:
        | bad_type            | err                        |
        | TIME(10)            | UNSUPPORTED_TIME_PRECISION |
        | TIME WITH TIME ZONE | (?i)(parse\|syntax\|WITH)  |

    @spark-4.1
    Scenario: CAST(NULL AS TIME(p)) preserves precision in typeof and schema
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          typeof(CAST(NULL AS TIME(0))) AS t0,
          typeof(CAST(NULL AS TIME(2) WITHOUT TIME ZONE)) AS t2,
          typeof(CAST(NULL AS TIME(6))) AS t6,
          typeof(CAST(NULL AS TIME(7))) AS t7,
          typeof(CAST(NULL AS TIME(8) WITHOUT TIME ZONE)) AS t8,
          typeof(CAST(NULL AS TIME(9))) AS t9
        """
      Then query result
        | t0      | t2      | t6      | t7      | t8      | t9      |
        | time(0) | time(2) | time(6) | time(7) | time(8) | time(9) |
      When query
        """
        SELECT CAST(NULL AS TIME(0)), CAST(NULL AS TIME(8))
        """
      Then query schema
        """
        root
         |-- CAST(NULL AS TIME(0)): time(0) (nullable = true)
         |-- CAST(NULL AS TIME(8)): time(8) (nullable = true)
        """

    @spark-4.1
    Scenario: Multi-row VALUES and UNION ALL widen TIME(p) precision cleanly
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT typeof(c) AS t FROM VALUES (CAST(TIME '01:02:03' AS TIME(3))), (NULL) AS v(c)
        """
      Then query result
        | t       |
        | time(3) |
        | time(3) |
      When query
        """
        SELECT typeof(c) AS t FROM VALUES (CAST(TIME '01:02:03' AS TIME(3))), (TIME '01:02:03.123456') AS v(c)
        """
      Then query result
        | t       |
        | time(6) |
        | time(6) |

  Rule: TIME interval addition and subtraction

    @spark-4.1
    Scenario: TIME +/- DayTimeInterval widens precision, returns NULL in try_add/try_subtract on overflow, and subtracts in nanoseconds
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          TIME '10:00:00' + INTERVAL '02:30' HOUR TO MINUTE AS t_add,
          TIME '10:00:00.123456789' - INTERVAL '1' SECOND AS t9_sub,
          try_add(TIME '23:00:00', INTERVAL '2' HOUR) AS try_ovf,
          try_subtract(TIME '01:00:00', INTERVAL '2' HOUR) AS try_und,
          TIME '00:00:01.000000400' - TIME '00:00:00.000000900' AS sub_ns_trunc,
          '14:30:00.123456789' - TIME '14:30:00.000000000' AS str_sub_t6
        """
      Then query result
        | t_add    | t9_sub             | try_ovf | try_und | sub_ns_trunc                              | str_sub_t6                                |
        | 12:30:00 | 09:59:59.123456789 | NULL    | NULL    | INTERVAL '00:00:00.999999' HOUR TO SECOND | INTERVAL '00:00:00.123456' HOUR TO SECOND |

    @spark-4.1
    Scenario: TIME + DayTimeInterval outside [00:00:00, 24:00:00) raises DATETIME_OVERFLOW even when ANSI is false
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT TIME '23:00:00' + INTERVAL '2' HOUR
        """
      Then query error (?i)DATETIME_OVERFLOW
      When query
        """
        SELECT typeof(c) AS t FROM VALUES (CAST(TIME '01:02:03' AS TIME(3))), (TIME '01:02:03.1234567') AS v(c)
        """
      Then query result
        | t       |
        | time(7) |
        | time(7) |
      When query
        """
        SELECT typeof(c) AS t FROM (
          SELECT CAST(TIME '01:02:03' AS TIME(3)) AS c
          UNION ALL
          SELECT TIME '01:02:03.123456' AS c
        )
        """
      Then query result
        | t       |
        | time(6) |
        | time(6) |

  Rule: TIME interval addition and subtraction

    @spark-4.1
    Scenario: TIME +/- DayTimeInterval widens precision, returns NULL in try_add/try_subtract on overflow, and subtracts in nanoseconds
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          TIME '10:00:00' + INTERVAL '02:30' HOUR TO MINUTE AS t_add,
          TIME '10:00:00.123456789' - INTERVAL '1' SECOND AS t9_sub,
          try_add(TIME '23:00:00', INTERVAL '2' HOUR) AS try_ovf,
          try_subtract(TIME '01:00:00', INTERVAL '2' HOUR) AS try_und,
          TIME '00:00:01.000000400' - TIME '00:00:00.000000900' AS sub_ns_trunc,
          '14:30:00.123456789' - TIME '14:30:00.000000000' AS str_sub_t6
        """
      Then query result
        | t_add    | t9_sub             | try_ovf | try_und | sub_ns_trunc                              | str_sub_t6                                |
        | 12:30:00 | 09:59:59.123456789 | NULL    | NULL    | INTERVAL '00:00:00.999999' HOUR TO SECOND | INTERVAL '00:00:00.123456' HOUR TO SECOND |

    @spark-4.1
    Scenario: TIME + DayTimeInterval outside [00:00:00, 24:00:00) raises DATETIME_OVERFLOW even when ANSI is false
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT TIME '23:00:00' + INTERVAL '2' HOUR
        """
      Then query error (?i)DATETIME_OVERFLOW
