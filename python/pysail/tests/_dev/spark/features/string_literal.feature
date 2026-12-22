# SPDX-License-Identifier: Apache-2.0

Feature: Quotes in string literals

  Rule: A repeated quote is an escaped quote

    Scenario: Repeated quotes in string literals
      When query
        """
        SELECT
          'it''s' AS single,
          "a""b" AS double,
          '''' AS quote,
          'a''''b' AS two_quotes,
          '' AS empty,
          'a''b' 'c''d' AS adjacent,
          'a' 'b' AS joined,
          "it's" AS mixed,
          'it\'s' AS backslash
        """
      Then query result
        | single | double | quote | two_quotes | empty | adjacent | joined | mixed | backslash |
        | it's   | a"b    | '     | a''b       |       | a'bc'd   | ab     | it's  | it's      |

    Scenario: Filter by a string with a repeated quote
      When query
        """
        SELECT name FROM VALUES ("it's"), ('its') AS t(name) WHERE name = 'it''s'
        """
      Then query result
        | name |
        | it's |
