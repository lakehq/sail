# SPDX-License-Identifier: Apache-2.0

Feature: now output schema

  @function(nullability)
  Rule: Output schema

    @sail-bug
    Scenario: a non-null literal input to now yields the schema Spark declares
      When query
        """
        SELECT now() AS result
        """
      Then query schema
        """
        root
         |-- result: timestamp (nullable = false)
        """

  Rule: Explicit microsecond precision

    Scenario: Timestamp functions accept a foldable precision and use the query start time
      When query
        """
        SELECT typeof(current_timestamp(3 + 3)), typeof(localtimestamp(6)), now(6) = current_timestamp AS same_instant
        """
      Then query result
        | typeof(current_timestamp()) | typeof(localtimestamp()) | same_instant |
        | timestamp                   | timestamp_ntz            | true         |
