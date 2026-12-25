# SPDX-License-Identifier: Apache-2.0

Feature: months_between output schema

  @function(nullability)
  Rule: Output schema

    Scenario: a non-null literal input to months_between yields the schema Spark declares
      When query
        """
        SELECT months_between('1997-02-28 10:30:00', '1996-10-30') AS result
        """
      Then query schema
        """
        root
         |-- result: double (nullable = true)
        """

    Scenario: a non-null column input to months_between yields the schema Spark declares
      When query
        """
        SELECT months_between(CAST(id AS STRING), '1996-10-30') AS result FROM range(3)
        """
      Then query schema
        """
        root
         |-- result: double (nullable = true)
        """

    Scenario: a nullable column input to months_between stays nullable
      When query
        """
        SELECT months_between(c, '1996-10-30') AS result FROM VALUES ('1997-02-28 10:30:00'), (CAST(NULL AS STRING)) AS t(c)
        """
      Then query schema
        """
        root
         |-- result: double (nullable = true)
        """

  Rule: Rounding, NULL roundOff, and temporary view ANSI/timezone pinning

    Scenario: months_between handles explicit roundOff and NULL roundOff in sub-minute timezone
      Given config spark.sql.session.timeZone = +05:30:45
      When query
        """
        SELECT
          months_between(timestamp_seconds(1710484155), timestamp_seconds(1704047355), true) AS mb_round,
          months_between(timestamp_seconds(1710484155), timestamp_seconds(1704047355), CAST(NULL AS BOOLEAN)) AS mb_null
        """
      Then query result
        | mb_round   | mb_null |
        | 2.46774194 | NULL    |

    Scenario: Temporary view pins view-creation ANSI mode and timezone for months_between (legacy view under ANSI outer)
      Given config spark.sql.ansi.enabled = false
      Given config spark.sql.session.timeZone = America/Los_Angeles
      Given final statement
        """
        DROP VIEW IF EXISTS v_mb_legacy
        """
      Given statement
        """
        CREATE OR REPLACE TEMP VIEW v_mb_legacy AS
        SELECT id, months_between(ts1, ts2) AS mb
        FROM VALUES
          (1, '2024-03-01', 'not-a-date'),
          (2, '2024-03-31 01:00:00', '2024-02-29 01:00:00')
        AS t(id, ts1, ts2)
        """
      Given statement
        """
        SET spark.sql.ansi.enabled = true
        """
      Given statement
        """
        SET TIME ZONE 'UTC'
        """
      When query
        """
        SELECT id, mb FROM v_mb_legacy ORDER BY id
        """
      Then query result ordered
        | id | mb   |
        | 1  | NULL |
        | 2  | 1.0  |

    Scenario: Temporary view pins view-creation ANSI mode for months_between (ANSI view under legacy outer)
      Given config spark.sql.ansi.enabled = true
      Given config spark.sql.session.timeZone = America/Los_Angeles
      Given final statement
        """
        DROP VIEW IF EXISTS v_mb_ansi
        """
      Given statement
        """
        CREATE OR REPLACE TEMP VIEW v_mb_ansi AS
        SELECT id, months_between(ts1, ts2) AS mb
        FROM VALUES
          (1, '2024-03-01', 'not-a-date')
        AS t(id, ts1, ts2)
        """
      Given statement
        """
        SET spark.sql.ansi.enabled = false
        """
      When query
        """
        SELECT id, mb FROM v_mb_ansi
        """
      Then query error (?i)(CAST_INVALID_INPUT|CANNOT_PARSE_TIMESTAMP|invalid timestamp)
