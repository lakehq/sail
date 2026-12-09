# SPDX-License-Identifier: Apache-2.0

Feature: date_part / extract output schema

  @function(nullability)
  Rule: Output schema

    @sail-bug
    Scenario: date_part second of a non-null timestamp yields a non-nullable decimal
      When query
        """
        SELECT date_part('second', TIMESTAMP '2024-01-01 00:00:05') AS result
        """
      Then query schema
        """
        root
         |-- result: decimal(8,6) (nullable = false)
        """

    @sail-bug
    Scenario: extract second of a non-null timestamp yields a non-nullable decimal
      When query
        """
        SELECT extract(SECOND FROM TIMESTAMP '2024-01-01 00:00:05') AS result
        """
      Then query schema
        """
        root
         |-- result: decimal(8,6) (nullable = false)
        """

    Scenario: date_part second of a nullable timestamp stays nullable
      When query
        """
        SELECT date_part('second', c) AS result FROM VALUES (TIMESTAMP '2024-01-01 00:00:05'), (CAST(NULL AS TIMESTAMP)) AS t(c)
        """
      Then query schema
        """
        root
         |-- result: decimal(8,6) (nullable = true)
        """

  Rule: Day of week

    Scenario: Sunday starts the week for datepart and extract
      When query
        """
        SELECT datepart('DOW', d) AS dow, extract(DAYOFWEEK FROM d) AS day_of_week,
               date_part('dow_iso', d) AS iso_dow, extract(DAYOFWEEK_ISO FROM d) AS iso_day_of_week
        FROM VALUES (DATE '2024-03-10'), (DATE '2024-03-16') AS t(d) ORDER BY d
        """
      Then query result collected
        | dow | day_of_week | iso_dow | iso_day_of_week |
        | 1   | 1           | 7       | 7               |
        | 7   | 7           | 6       | 6               |
