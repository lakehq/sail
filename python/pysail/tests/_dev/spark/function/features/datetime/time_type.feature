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
