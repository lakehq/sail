# SPDX-License-Identifier: Apache-2.0

Feature: Common types of conditional values, arrays and extrema
  Background:
    Given config spark.sql.ansi.enabled = true
    Given config spark.sql.caseSensitive = false

  Scenario Outline: Values are widened before selection and array construction
    When query
      """
      SELECT <expression> AS v
      """
    Then query column types
      | column | type   |
      | v      | <type> |
    Then query result collected
      | v       |
      | <value> |

    Examples:
      | expression                                                               | type             | value                          |
      | IF(true, '01', 1)                                                        | bigint           | 1                              |
      | IF(false, 'oops', 1)                                                     | bigint           | 1                              |
      | coalesce('t', true)                                                      | boolean          | true                           |
      | array('01', 1)                                                           | array<bigint>    | [1, 1]                         |
      | coalesce(0.1F, 0.1)                                                      | double           | 0.10000000149011612            |
      | greatest(0.1F, 0.1)                                                      | double           | 0.10000000149011612            |
      | coalesce(0.005, CAST('0.01' AS DECIMAL(38,2)))                           | decimal(38,2)    | 0.01                           |
      | CASE WHEN true THEN array(16777217) ELSE array(16777216F) END            | array<double>    | [16777217.0]                   |
      | coalesce(array(16777217), array(16777216F))                              | array<double>    | [16777217.0]                   |
      | greatest(array(16777217), array(16777216F))                              | array<double>    | [16777217.0]                   |
      | CASE WHEN false THEN named_struct('v', 1) ELSE named_struct('V', 2L) END | struct<v:bigint> | Row(v=2)                       |
      | concat(array(16777217), array(16777216F))                                | array<double>    | [16777217.0, 16777216.0]       |
      | array_sort(map_keys(map(16777217, 1, 16777216F, 2)))                     | array<double>    | [16777216.0, 16777217.0]       |
      | map(1, 16777217, 2, 16777216F)                                           | map<int,double>  | {1: 16777217.0, 2: 16777216.0} |
      | map_concat(map(1, 16777217), map(2, 16777216F))                          | map<int,double>  | {1: 16777217.0, 2: 16777216.0} |

  Scenario: ANSI IF rejects a malformed string in the selected branch
    When query
      """
      SELECT IF(true, 'oops', 1) AS v
      """
    Then query error (?i)(cast|invalid|malformed)

  Scenario Outline: Extrema disallow implicit string promotion
    Given config spark.sql.ansi.enabled = <ansi>
    When query
      """
      SELECT <expression> AS v
      """
    Then query error (?i)(compatible types|type mismatch)

    Examples:
      | ansi  | expression                  |
      | true  | greatest('1', 1)            |
      | false | least(array('1'), array(1)) |

  Scenario: Legacy coalesce keeps the original string
    Given config spark.sql.ansi.enabled = false
    When query
      """
      SELECT coalesce('01', 1) AS v
      """
    Then query column types
      | column | type   |
      | v      | string |
    Then query result collected
      | v  |
      | 01 |

  Scenario: Extrema disallow map ordering
    When query
      """
      SELECT greatest(map('A', 1), map('A', 2)) AS v
      """
    Then query error (?i)(orderable|ordering)

  Scenario: Legacy arrays disallow implicit boolean and string promotion
    Given config spark.sql.ansi.enabled = false
    When query
      """
      SELECT array('t', true) AS v
      """
    Then query error (?i)(compatible types|type mismatch)

  Scenario: Implicit ANSI string casts preserve scalar and array element nullability
    When query
      """
      SELECT IF(true, '01', 1) AS scalar_value,
             IF(false, '1D', 1D) AS unselected,
             array('01', 1) AS elements,
             IF(true, array('01'), array(1)) AS nested
      """
    Then query schema
      """
      root
       |-- scalar_value: long (nullable = true)
       |-- unselected: double (nullable = true)
       |-- elements: array (nullable = false)
       |    |-- element: long (containsNull = true)
       |-- nested: array (nullable = false)
       |    |-- element: long (containsNull = true)
      """
