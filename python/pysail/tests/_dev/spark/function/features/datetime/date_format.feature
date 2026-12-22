# SPDX-License-Identifier: Apache-2.0

Feature: date_format with an argument coming from a column
  # A behaviour-governing argument given as a literal is constant-folded, so the literal
  # scenarios never exercise the columnar kernel. These scenarios pass the same argument
  # through a column. All expected values were captured on Spark JVM 4.x.

  Rule: date_format — the argument is resolved per row, not taken from the first row

    @function(columnargs)
    Scenario: date_format with the argument as a literal
      When query
        """
        SELECT date_format('2016-04-08', 'y') AS result
        """
      Then query result ordered
        | result |
        | 2016   |

    @function(columnargs)
    Scenario: date_format takes argument 2 from a column containing NULL
      When query
        """
        SELECT date_format('2016-04-08', c) AS result FROM VALUES (1, 'y'), (2, NULL) AS t(i, c) ORDER BY i
        """
      Then query result ordered
        | result |
        | 2016   |
        | NULL   |

    @function(columnargs)
    Scenario: date_format takes argument 2 from a column holding two different values
      When query
        """
        SELECT date_format(TIMESTAMP '2026-02-02 10:20:30', c) AS result FROM VALUES (1, 'y'), (2, 'MM') AS t(i, c) ORDER BY i
        """
      Then query result ordered
        | result |
        | 2026   |
        | 02     |

  @function(nullability)
  Rule: Output schema

    Scenario: a non-null timestamp literal yields a string
      When query
        """
        SELECT date_format(TIMESTAMP '2024-01-15 10:00:00', 'yyyy-MM') AS result
        """
      Then query schema
        """
        root
         |-- result: string (nullable = false)
        """

    Scenario: a non-null timestamp column yields a string
      When query
        """
        SELECT date_format(CAST(id AS TIMESTAMP), 'yyyy') AS result FROM range(3)
        """
      Then query schema
        """
        root
         |-- result: string (nullable = false)
        """

    Scenario: a nullable timestamp column stays nullable
      When query
        """
        SELECT date_format(c, 'yyyy') AS result FROM VALUES (TIMESTAMP '2024-01-15 10:00:00'), (CAST(NULL AS TIMESTAMP)) AS t(c)
        """
      Then query schema
        """
        root
         |-- result: string (nullable = true)
        """

  Rule: date_format(TIME), to_char, and to_varchar on DATE, TIMESTAMP, and TIME

    @spark-4.1
    Scenario: date_format, to_char, and to_varchar format TIME, DATE, and TIMESTAMP in session timezone
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.session.timeZone = Asia/Tokyo
      When query
        """
        SELECT
          date_format(TIME '14:05:09.123456', 'HH:mm:ss.SSSSSS hh:mm a KK') AS df_t6,
          date_format(CAST('00:05:09.123456789' AS TIME(9)), 'HH:mm:ss.SSSSSSSSS a') AS df_t9,
          to_char(DATE '2024-02-29', 'yyyy/MM/dd') AS tc_d,
          to_char(timestamp_micros(0), 'yyyy-MM-dd HH:mm:ss XXX') AS tc_ts,
          to_varchar(TIME '23:59:59.5', 'HH:mm:ss.SSS') AS tvc_t
        """
      Then query result
        | df_t6                       | df_t9                 | tc_d       | tc_ts                      | tvc_t        |
        | 14:05:09.123456 02:05 PM 02 | 00:05:09.123456789 AM | 2024/02/29 | 1970-01-01 09:00:00 +09:00 | 23:59:59.500 |

    @spark-4.1
    Scenario: date_format on TIME rejects date tokens with INVALID_PARAMETER_VALUE.PATTERN
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT date_format(TIME '14:05:09', 'yyyy-MM-dd HH:mm:ss')
        """
      Then query error (?i)INVALID_PARAMETER_VALUE
