# SPDX-License-Identifier: Apache-2.0

Feature: extract output schema

  @function(nullability)
  Rule: Output schema

    Scenario: a non-null literal input to extract yields the schema Spark declares
      When query
        """
        SELECT extract(YEAR FROM TIMESTAMP '2019-08-12 01:00:00.123456') AS result
        """
      Then query schema
        """
        root
         |-- result: integer (nullable = false)
        """

  Rule: EXTRACT and date_part return types across DATE, TIME(p), intervals, and NULL field

    @spark-4.1
    Scenario: EXTRACT return types match Spark across DATE midnight DST, TIME(p), intervals, and NULL field
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.session.timeZone = America/Sao_Paulo
      When query
        """
        SELECT
          EXTRACT(YEAROFWEEK FROM DATE '2021-01-01') AS yow,
          EXTRACT(HOUR FROM DATE '2018-11-04') AS midnight_dst_hour,
          EXTRACT(SECOND FROM CAST(TIME '14:30:45' AS TIME(0))) AS sec_t0,
          EXTRACT(SECOND FROM CAST(TIME '14:30:45.123' AS TIME(3))) AS sec_t3,
          EXTRACT(SECOND FROM TIME '14:30:45.123456') AS sec_t6,
          EXTRACT(SECOND FROM TIME '14:30:45.123456789') AS sec_t9,
          second(TIME '14:30:45.123456789') AS fn_sec_int,
          EXTRACT(MONTH FROM INTERVAL '2-05' YEAR TO MONTH) AS iv_month_i8,
          EXTRACT(HOUR FROM INTERVAL '12 03:04:05.678901' DAY TO SECOND) AS iv_hour_i8,
          date_part(CAST(NULL AS STRING), TIMESTAMP '2024-01-15 10:20:30') AS null_field
        """
      Then query column types
        | column            | type          |
        | yow               | int           |
        | midnight_dst_hour | int           |
        | sec_t0            | decimal(2,0)  |
        | sec_t3            | decimal(5,3)  |
        | sec_t6            | decimal(8,6)  |
        | sec_t9            | decimal(11,9) |
        | fn_sec_int        | int           |
        | iv_month_i8       | tinyint       |
        | iv_hour_i8        | tinyint       |
        | null_field        | double        |
      And query result
        | yow  | midnight_dst_hour | sec_t0 | sec_t3 | sec_t6    | sec_t9       | fn_sec_int | iv_month_i8 | iv_hour_i8 | null_field |
        | 2020 | 1                 | 45     | 45.123 | 45.123456 | 45.123456789 | 45         | 5           | 3          | NULL       |
