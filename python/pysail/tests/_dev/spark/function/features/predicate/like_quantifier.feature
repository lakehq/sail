# SPDX-License-Identifier: Apache-2.0

Feature: LIKE and ILIKE with ANY, SOME, and ALL

  Rule: Match a value with several patterns

    Scenario Outline: Quantified pattern: <condition>
      When query
        """
        SELECT <condition> AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | condition                           | result |
        | 'abc' LIKE ANY ('x%', '%c')         | true   |
        | 'abc' LIKE ANY ('x%', 'y%')         | false  |
        | 'abc' LIKE SOME ('x%', '%c')        | true   |
        | 'abc' LIKE ALL ('a%', '%c')         | true   |
        | 'abc' LIKE ALL ('a%', 'x%')         | false  |
        | 'abc' ILIKE ANY ('X%', 'A%')        | true   |
        | 'abc' ILIKE ALL ('X%', 'A%')        | false  |
        | 'abc' LIKE ANY ('a%')               | true   |
        | 'abc' LIKE ALL ('x%')               | false  |

    Scenario Outline: NOT applies to each pattern: <condition>
      When query
        """
        SELECT <condition> AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | condition                           | result |
        | 'abc' NOT LIKE ANY ('a%', 'x%')     | true   |
        | 'abc' NOT LIKE ANY ('a%', '%c')     | false  |
        | 'abc' NOT LIKE ALL ('x%', 'y%')     | true   |
        | 'abc' NOT LIKE ALL ('a%', 'x%')     | false  |
        | 'abc' NOT ILIKE ALL ('A%', 'x%')    | false  |
        | NOT 'abc' LIKE ANY ('a%', 'x%')     | false  |

    Scenario Outline: NULL value or pattern: <condition>
      When query
        """
        SELECT <condition> AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | condition                           | result |
        | 'abc' LIKE ANY ('a%', NULL)         | true   |
        | 'abc' LIKE ANY ('x%', NULL)         | NULL   |
        | 'abc' LIKE ALL ('a%', NULL)         | NULL   |
        | 'abc' LIKE ALL ('x%', NULL)         | false  |
        | NULL LIKE ANY ('a%', 'b%')          | NULL   |

    Scenario: Filter by several patterns
      When query
        """
        SELECT s FROM VALUES ('ab'), ('cd'), ('ef'), (NULL) AS t(s) WHERE s LIKE ANY ('a%', '%d')
        """
      Then query result
        | s  |
        | ab |
        | cd |

    Scenario: Patterns from columns
      When query
        """
        SELECT s, s LIKE ANY (p, concat('c', '%')) AS result
        FROM VALUES ('ab', 'a%'), ('cd', 'z'), ('ef', NULL) AS t(s, p)
        """
      Then query result
        | s  | result |
        | ab | true   |
        | cd | true   |
        | ef | NULL   |

    Scenario: ESCAPE is not allowed with a quantifier
      When query
        """
        SELECT 'a_c' LIKE ANY ('a/_%', 'x') ESCAPE '/' AS result
        """
      Then query error .*
