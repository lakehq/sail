# SPDX-License-Identifier: Apache-2.0

Feature: Function names in column names
  Background:
    Given statement
      """
      CREATE OR REPLACE TEMPORARY VIEW t AS
      SELECT * FROM VALUES (1), (2) AS t(k)
      """
    Given final statement
      """
      DROP VIEW IF EXISTS t
      """

  Rule: a function is named as the function reports itself, not as the query writes it

    Scenario: an aggregate written in upper case is named in lower case
      When query
        """
        SELECT MAX(k) FROM t
        """
      Then query column types
        | column | type |
        | max(k) | int  |

    Scenario: an aggregate written in mixed case is named in lower case
      When query
        """
        SELECT Max(k) FROM t
        """
      Then query column types
        | column | type |
        | max(k) | int  |

    Scenario: an aggregate written in lower case keeps its name
      When query
        """
        SELECT max(k) FROM t
        """
      Then query column types
        | column | type |
        | max(k) | int  |

    Scenario: a scalar function written in mixed case is named in lower case
      When query
        """
        SELECT To_Date('2024-01-02') FROM t
        """
      Then query column types
        | column              | type |
        | to_date(2024-01-02) | date |

    Scenario: a nested function is named in lower case at every level
      When query
        """
        SELECT ABS(MAX(k)) FROM t
        """
      Then query column types
        | column      | type |
        | abs(max(k)) | int  |

    Scenario: a count of all rows is named in lower case
      When query
        """
        SELECT COUNT(*) FROM t
        """
      Then query column types
        | column   | type   |
        | count(1) | bigint |

  Rule: the names Spark reports in upper case do not follow the query either

    Scenario: a function named in upper case written in lower case keeps the upper case
      When query
        """
        SELECT cos(k) FROM t
        """
      Then query column types
        | column | type   |
        | COS(k) | double |

    Scenario: a function named in upper case written in mixed case keeps the upper case
      When query
        """
        SELECT Power(k, 2) FROM t
        """
      Then query column types
        | column      | type   |
        | POWER(k, 2) | double |
