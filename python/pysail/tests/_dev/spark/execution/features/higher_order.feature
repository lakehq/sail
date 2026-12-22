# SPDX-License-Identifier: Apache-2.0

Feature: Higher-order functions in distributed execution

  Scenario: Distributed zip_with resolves the deferred right array
    When query
      """
      SELECT id, zip_with(
        array(id, id + 1),
        array(CAST(id AS STRING)),
        (left_value, right_value) -> concat(CAST(left_value AS STRING), ':', coalesce(right_value, 'missing'))
      ) AS result
      FROM range(0, 2, 1, 2)
      ORDER BY id
      """
    Then query result collected ordered
      | id | result                  |
      | 0  | ['0:0', '1:missing']    |
      | 1  | ['1:1', '2:missing']    |

  Scenario: Distributed map_zip_with resolves the deferred right map
    When query
      """
      SELECT id, map_zip_with(
        map(id, id + 1),
        map(id, CAST(id AS STRING), id + 1, CAST(id + 10 AS STRING)),
        (key, left_value, right_value) -> concat(
          CAST(key AS STRING), ':', coalesce(CAST(left_value AS STRING), '-'), ':', coalesce(right_value, '-')
        )
      ) AS result
      FROM range(0, 2, 1, 2)
      ORDER BY id
      """
    Then query result collected ordered
      | id | result                          |
      | 0  | {0: '0:1:0', 1: '1:-:10'}      |
      | 1  | {1: '1:2:1', 2: '2:-:11'}      |

  Scenario: Distributed map_zip_with handles duplicate temporal keys under LAST_WIN
    Given config spark.sql.mapKeyDedupPolicy = LAST_WIN
    Given config spark.sql.session.timeZone = UTC
    When query
      """
      SELECT
        id,
        CAST(
          map_zip_with(
            map(DATE '2024-01-01', 1, DATE '2024-01-01', 2),
            map(DATE '2024-01-01', 10),
            (k, l, r) -> l + r
          ) AS STRING
        ) AS d_map,
        CAST(
          map_zip_with(
            map(TIMESTAMP '2024-01-01 00:00:00', 1, TIMESTAMP '2024-01-01 00:00:00', 3),
            map(TIMESTAMP '2024-01-01 00:00:00', 20),
            (k, l, r) -> l + r
          ) AS STRING
        ) AS ts_map
      FROM range(0, 2, 1, 2)
      ORDER BY id
      """
    Then query result ordered
      | id | d_map             | ts_map                      |
      | 0  | {2024-01-01 -> 12} | {2024-01-01 00:00:00 -> 23} |
      | 1  | {2024-01-01 -> 12} | {2024-01-01 00:00:00 -> 23} |