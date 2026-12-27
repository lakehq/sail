# SPDX-License-Identifier: Apache-2.0

# Moved from features/timestampdiff.feature by the datetime/ layout reorganisation.
Feature: timestampdiff calendar units

  Rule: timestampdiff uses calendar-aware month, quarter, and year units

    Scenario Outline: Calendar unit: <case>
      When query
        """
        SELECT timestampdiff(<unit>, TIMESTAMP '<start>', TIMESTAMP '<end>') AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                                                                          | unit    | start               | end                 | result |
        | timestampdiff MONTH counts a leap February calendar month                     | MONTH   | 2024-02-01 00:00:00 | 2024-03-01 00:00:00 | 1      |
        | timestampdiff MONTH truncates incomplete trailing months                      | MONTH   | 2024-01-31 10:00:00 | 2024-02-29 09:59:59 | 0      |
        | timestampdiff MONTH includes complete trailing month at matching day and time | MONTH   | 2024-02-29 10:00:00 | 2024-03-29 10:00:00 | 1      |
        | timestampdiff QUARTER counts calendar quarters                                | QUARTER | 2024-01-01 00:00:00 | 2024-04-01 00:00:00 | 1      |
        | timestampdiff YEAR counts completed calendar years                            | YEAR    | 2020-02-29 12:00:00 | 2021-02-28 11:59:59 | 0      |
        | timestampdiff MONTH truncates negative intervals toward zero                  | MONTH   | 2024-03-01 00:00:00 | 2024-02-01 00:00:01 | 0      |

    Scenario: date_diff and datediff use the same calendar month behavior
      When query
        """
        SELECT
          date_diff(MONTH, TIMESTAMP '2024-02-01 00:00:00', TIMESTAMP '2024-03-01 00:00:00') AS date_diff_result,
          datediff(MONTH, TIMESTAMP '2024-02-01 00:00:00', TIMESTAMP '2024-03-01 00:00:00') AS datediff_result
        """
      Then query result
        | date_diff_result | datediff_result |
        | 1                | 1               |

    Scenario: timestampdiff handles month-end clamping, wide years, datediff Int32, add_months string, and sub-minute sequence
      Given config spark.sql.session.timeZone = +05:30:45
      When query
        """
        SELECT
          timestampdiff(MONTH, timestamp_seconds(1706682555), timestamp_seconds(1709188155)) AS tdiff_jan31_feb29,
          timestampdiff(MONTH, timestamp_seconds(1706509755), timestamp_seconds(1709188155)) AS tdiff_jan29_feb29,
          timestampdiff(YEAR, timestamp_seconds(-3217862439045), timestamp_seconds(3093527960955)) AS tdiff_wide_y,
          typeof(datediff(DATE '2024-03-15', DATE '2024-03-10')) AS ddiff_type,
          add_months(DATE '2024-01-31', '1') AS add_m_str,
          size(sequence(timestamp_seconds(1704047355), timestamp_seconds(1704220155), INTERVAL 1 DAY)) AS seq_len
        """
      Then query result
        | tdiff_jan31_feb29 | tdiff_jan29_feb29 | tdiff_wide_y | ddiff_type | add_m_str  | seq_len |
        | 0                 | 1                 | 200000       | int        | 2024-02-29 | 3       |
