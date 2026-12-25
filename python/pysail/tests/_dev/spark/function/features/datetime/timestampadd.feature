# SPDX-License-Identifier: Apache-2.0

Feature: timestampadd function

    Scenario Outline: timestampadd: <case>
      When query
        """
        SELECT timestampadd(<unit>, <n>, timestamp<ts>) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case             | unit        | n  | ts                           | result                     |
        | add years        | YEAR        | 2  | '2016-03-11 09:00:07'        | 2018-03-11 09:00:07        |
        | add weeks        | WEEK        | 5  | '2016-03-11 09:00:07'        | 2016-04-15 09:00:07        |
        | subtract days    | day         | -5 | '2016-03-11 09:00:07'        | 2016-03-06 09:00:07        |
        | add microseconds | MICROSECOND | 2  | '2016-03-11 09:00:07.000001' | 2016-03-11 09:00:07.000003 |

  @function(nullability)
  Rule: Output schema

    Scenario: a non-null timestamp literal yields a timestamp
      When query
        """
        SELECT timestampadd(HOUR, 1, TIMESTAMP '2024-01-15 10:00:00') AS result
        """
      Then query schema
        """
        root
         |-- result: timestamp (nullable = false)
        """

    Scenario: a non-null timestamp column yields a timestamp
      When query
        """
        SELECT timestampadd(HOUR, 1, CAST(id AS TIMESTAMP)) AS result FROM range(3)
        """
      Then query schema
        """
        root
         |-- result: timestamp (nullable = false)
        """

    Scenario: a nullable timestamp column stays nullable
      When query
        """
        SELECT timestampadd(HOUR, 1, c) AS result FROM VALUES (TIMESTAMP '2024-01-15 10:00:00'), (CAST(NULL AS TIMESTAMP)) AS t(c)
        """
      Then query schema
        """
        root
         |-- result: timestamp (nullable = true)
        """

  Rule: Physical hours vs calendar days across DST and TIMESTAMP_NTZ preservation

    Scenario: timestampadd distinguishes physical 24 HOURS from 1 calendar DAY across DST and preserves NTZ
      Given config spark.sql.session.timeZone = America/Los_Angeles
      Given config spark.sql.timestampType = TIMESTAMP_NTZ
      When query
        """
        SELECT
          unix_seconds(timestampadd(HOUR, 24, TIMESTAMP_LTZ '2024-03-09 12:00:00')) - unix_seconds(TIMESTAMP_LTZ '2024-03-09 12:00:00') AS elapsed_24h_s,
          unix_seconds(timestampadd(DAY, 1, TIMESTAMP_LTZ '2024-03-09 12:00:00')) - unix_seconds(TIMESTAMP_LTZ '2024-03-09 12:00:00') AS cal_1d_s,
          typeof(timestampadd(HOUR, 2, TIMESTAMP_NTZ '2024-03-10 01:00:00')) AS ntz_type,
          typeof(timestampadd(HOUR, 2, DATE '2024-03-10')) AS date_to_ltz_type
        """
      Then query result
        | elapsed_24h_s | cal_1d_s | ntz_type      | date_to_ltz_type |
        | 86400         | 82800    | timestamp_ntz | timestamp        |
