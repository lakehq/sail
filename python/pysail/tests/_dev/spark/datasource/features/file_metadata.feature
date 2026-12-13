# SPDX-License-Identifier: Apache-2.0

Feature: Hidden _metadata column of file sources

  Rule: The hidden column is resolved explicitly

    Background:
      Given variable location for temporary directory file_metadata_a
      Given final statement
        """
        DROP TABLE IF EXISTS file_metadata_a
        """
      Given statement template
        """
        CREATE TABLE file_metadata_a (id INT, v STRING) USING PARQUET LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO file_metadata_a VALUES (1, 'x'), (2, 'y')
        """

    Scenario: The hidden column is not part of the wildcard
      When query
        """
        SELECT * FROM file_metadata_a ORDER BY id
        """
      Then query result ordered
        | id | v |
        | 1  | x |
        | 2  | y |

    Scenario: The hidden column is not part of a qualified wildcard
      When query
        """
        SELECT t.* FROM file_metadata_a AS t ORDER BY id
        """
      Then query result ordered
        | id | v |
        | 1  | x |
        | 2  | y |

    Scenario Outline: The hidden column is resolved by its qualified and unqualified names
      When query
        """
        SELECT id, <expression> AS result FROM <source> ORDER BY id
        """
      Then query result ordered
        | id | result |
        | 1  | true   |
        | 2  | true   |

      Examples:
        | expression                                           | source                                           |
        | _metadata.file_name LIKE '%.parquet'                 | file_metadata_a                                  |
        | file_metadata_a._metadata.file_name LIKE '%.parquet' | file_metadata_a                                  |
        | t._metadata.file_name LIKE '%.parquet'               | file_metadata_a AS t                             |
        | t._metadata.file_name LIKE '%.parquet'               | file_metadata_a t                                |
        | t._metadata.file_name LIKE '%.parquet'               | (SELECT * FROM file_metadata_a) t                |
        | _metadata.file_name LIKE '%.parquet'                 | (SELECT id, v FROM file_metadata_a)              |
        | _metadata.file_size > 0                              | file_metadata_a                                  |
        | _metadata.file_block_start = 0                       | file_metadata_a                                  |
        | _metadata.file_modification_time IS NOT NULL         | (SELECT DISTINCT id, v FROM file_metadata_a) t   |
        | typeof(_metadata) LIKE 'struct<file_path:string,%'   | file_metadata_a                                  |

    Scenario: The hidden column can be used in WHERE, ORDER BY, GROUP BY and HAVING
      When query
        """
        SELECT _metadata.file_name LIKE '%.parquet' AS is_parquet, count(*) AS n
        FROM file_metadata_a
        WHERE _metadata.file_size > 0
        GROUP BY _metadata.file_name LIKE '%.parquet'
        HAVING max(_metadata.file_size) > 0
        """
      Then query result
        | is_parquet | n |
        | true       | 2 |

    Scenario: The hidden column is available in window functions
      When query
        """
        SELECT id, row_number() OVER (ORDER BY id) AS rn
        FROM file_metadata_a
        WHERE _metadata.file_name LIKE '%.parquet'
        ORDER BY id
        """
      Then query result ordered
        | id | rn |
        | 1  | 1  |
        | 2  | 2  |

    Scenario Outline: Sort keys above SELECT DISTINCT do not resolve columns outside the select list
      When query
        """
        SELECT DISTINCT <columns> FROM file_metadata_a AS t ORDER BY <keys>
        """
      Then query error (?i)(UNRESOLVED_COLUMN|cannot resolve attribute)

      Examples:
        | columns | keys |
        | id      | v    |
        | id      | t.v  |
        | id AS x | t.id |

    Scenario Outline: Sort keys above SELECT DISTINCT resolve columns in the select list
      When query
        """
        SELECT DISTINCT <columns> FROM file_metadata_a AS t ORDER BY <keys>
        """
      Then query result ordered
        | id | v |
        | 2  | y |
        | 1  | x |

      Examples:
        | columns  | keys          |
        | id, v    | id DESC       |
        | t.id, t.v | t.id DESC    |
        | id, v    | t.v DESC      |

    Scenario: The hidden column is not available after an aggregate
      When query
        """
        SELECT _metadata.file_name FROM (SELECT id, count(*) AS c FROM file_metadata_a GROUP BY id)
        """
      Then query error _metadata

    Scenario: The hidden column is not available through a temporary view
      Given statement
        """
        CREATE OR REPLACE TEMPORARY VIEW file_metadata_view AS SELECT * FROM file_metadata_a
        """
      Given final statement
        """
        DROP VIEW IF EXISTS file_metadata_view
        """
      When query
        """
        SELECT _metadata.file_name FROM file_metadata_view
        """
      Then query error _metadata

    Scenario: The hidden column is not available through a common table expression
      When query
        """
        WITH c AS (SELECT * FROM file_metadata_a) SELECT _metadata.file_name FROM c
        """
      Then query error _metadata

    Scenario: The hidden column is not available after UNION ALL
      When query
        """
        SELECT _metadata.file_name FROM (
          SELECT * FROM file_metadata_a UNION ALL SELECT * FROM file_metadata_a
        )
        """
      Then query error _metadata

    Scenario: The hidden column is not available after a USING join
      When query
        """
        SELECT _metadata.file_name FROM file_metadata_a a JOIN file_metadata_a b USING (id)
        """
      Then query error _metadata

    Scenario: The hidden column of an unknown field is an error
      When query
        """
        SELECT _metadata.unknown FROM file_metadata_a
        """
      Then query error unknown

  Rule: The hidden columns of joined tables are kept separately

    Background:
      Given variable location_left for temporary directory file_metadata_left
      Given variable location_right for temporary directory file_metadata_right
      Given final statement
        """
        DROP TABLE IF EXISTS file_metadata_left
        """
      Given final statement
        """
        DROP TABLE IF EXISTS file_metadata_right
        """
      Given statement template
        """
        CREATE TABLE file_metadata_left (id INT) USING PARQUET LOCATION {{ location_left.sql }}
        """
      Given statement template
        """
        CREATE TABLE file_metadata_right (id INT) USING PARQUET LOCATION {{ location_right.sql }}
        """
      Given statement
        """
        INSERT INTO file_metadata_left VALUES (1), (2)
        """
      Given statement
        """
        INSERT INTO file_metadata_right VALUES (2), (3)
        """

    Scenario: Each side of an ON join has its own hidden column
      When query
        """
        SELECT l.id,
               l._metadata.file_size = (SELECT max(_metadata.file_size) FROM file_metadata_left) AS left_ok,
               r._metadata.file_name LIKE '%.parquet' AS right_ok
        FROM file_metadata_left l JOIN file_metadata_right r ON l.id = r.id
        """
      Then query result
        | id | left_ok | right_ok |
        | 2  | true    | true     |

    Scenario: An unqualified hidden column is ambiguous after an ON join
      When query
        """
        SELECT _metadata.file_name FROM file_metadata_left l JOIN file_metadata_right r ON l.id = r.id
        """
      Then query error (?i)ambiguous

    Scenario: An unqualified hidden column is ambiguous after a cross join
      When query
        """
        SELECT _metadata.file_name FROM file_metadata_left CROSS JOIN file_metadata_right
        """
      Then query error (?i)ambiguous

    Scenario: A LEFT SEMI join keeps only the hidden column of the left side
      When query
        """
        SELECT id, _metadata.file_name LIKE '%.parquet' AS ok
        FROM file_metadata_left l LEFT SEMI JOIN file_metadata_right r ON l.id = r.id
        """
      Then query result
        | id | ok   |
        | 2  | true |

    Scenario: The right side of a LEFT SEMI join is not accessible
      When query
        """
        SELECT r._metadata.file_name
        FROM file_metadata_left l LEFT SEMI JOIN file_metadata_right r ON l.id = r.id
        """
      Then query error _metadata

    Scenario: The unmatched rows of an outer join have a null hidden column
      When query
        """
        SELECT l.id, r._metadata.file_name IS NULL AS no_match
        FROM file_metadata_left l LEFT JOIN file_metadata_right r ON l.id = r.id
        ORDER BY l.id
        """
      Then query result ordered
        | id | no_match |
        | 1  | true     |
        | 2  | false    |
