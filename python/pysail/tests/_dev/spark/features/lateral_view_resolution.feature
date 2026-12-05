# SPDX-License-Identifier: Apache-2.0

Feature: Lateral view columns in the WHERE clause

  Scenario: WHERE filters on a column of a lateral view
    When query
      """
      SELECT v FROM VALUES (array(1, 2)) t(arr) LATERAL VIEW explode(arr) x AS v WHERE v > 1
      """
    Then query result
      | v |
      | 2 |

  Scenario: WHERE filters on a qualified column of a lateral view
    When query
      """
      SELECT v FROM VALUES (array(1, 2)) t(arr) LATERAL VIEW explode(arr) x AS v WHERE x.v > 1
      """
    Then query result
      | v |
      | 2 |

  Scenario: WHERE filters on a struct field of a lateral view column
    When query
      """
      SELECT id, e.a
      FROM VALUES (1, array(named_struct('a', 10, 'b', 'x'), named_struct('a', 20, 'b', 'y'))) t(id, arr)
      LATERAL VIEW explode(arr) x AS e
      WHERE e.b = 'y' AND id = 1
      """
    Then query result
      | id | a  |
      | 1  | 20 |

  Scenario: WHERE filters on columns of posexplode and inline
    When query
      """
      SELECT p, b
      FROM VALUES (array(named_struct('a', 1, 'b', 'x'), named_struct('a', 2, 'b', 'y'))) t(arr)
      LATERAL VIEW posexplode(arr) x AS p, e
      LATERAL VIEW inline(array(e)) y AS a, b
      WHERE p > 0 AND b = 'y'
      """
    Then query result
      | p | b |
      | 1 | y |

  Scenario: WHERE filters on a null column of an outer lateral view
    When query
      """
      SELECT id, v
      FROM VALUES (1, array(10)), (2, CAST(array() AS array<int>)) t(id, arr)
      LATERAL VIEW OUTER explode(arr) x AS v
      WHERE v IS NULL
      """
    Then query result
      | id | v    |
      | 2  | NULL |

  Scenario: WHERE filters on a table column only with an outer lateral view
    When query
      """
      SELECT id, v
      FROM VALUES (1, array(10, 20)), (2, CAST(array() AS array<int>)) t(id, arr)
      LATERAL VIEW OUTER explode(arr) x AS v
      WHERE id = 2
      """
    Then query result
      | id | v    |
      | 2  | NULL |

  Scenario: WHERE filters on a column of a later lateral view
    When query
      """
      SELECT v, w
      FROM VALUES (array(1, 2)) t(arr)
      LATERAL VIEW explode(arr) x AS v
      LATERAL VIEW explode(array(v * 10)) y AS w
      WHERE w > 10
      """
    Then query result
      | v | w  |
      | 2 | 20 |

  Scenario: WHERE is ambiguous when a lateral view column has the name of a table column
    When query
      """
      SELECT t.id FROM VALUES (1, array(5)) t(id, arr) LATERAL VIEW explode(arr) x AS id WHERE id > 4
      """
    Then query error (?i)ambiguous
