# SPDX-License-Identifier: Apache-2.0

Feature: Delta Lake Delete

  Rule: Row-level target boundaries

    Scenario: DELETE without a predicate removes every row
      Given variable location for temporary directory delta_delete_all
      Given final statement
        """
        DROP TABLE IF EXISTS delta_delete_all
        """
      Given statement template
        """
        CREATE TABLE delta_delete_all (id INT, value STRING)
        USING DELTA LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_delete_all VALUES (1, 'one'), (2, 'two')
        """
      Given statement
        """
        DELETE FROM delta_delete_all
        """
      When query
        """
        SELECT * FROM delta_delete_all
        """
      Then query result
        | id | value |

    Scenario: DELETE resolves a target alias
      Given variable location for temporary directory delta_delete_alias
      Given final statement
        """
        DROP TABLE IF EXISTS delta_delete_alias
        """
      Given statement template
        """
        CREATE TABLE delta_delete_alias (id INT, value STRING)
        USING DELTA LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_delete_alias VALUES (1, 'delete'), (2, 'keep')
        """
      Given statement
        """
        DELETE FROM delta_delete_alias AS target WHERE target.id = 1
        """
      When query
        """
        SELECT id, value FROM delta_delete_alias ORDER BY id
        """
      Then query result ordered
        | id | value |
        | 2  | keep  |

    Scenario: DELETE accepts a delta path target
      Given variable location for temporary directory delta_delete_path
      Given final statement
        """
        DROP TABLE IF EXISTS delta_delete_path
        """
      Given statement template
        """
        CREATE TABLE delta_delete_path (id INT, value STRING)
        USING DELTA LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_delete_path VALUES (1, 'delete'), (2, 'keep')
        """
      Given statement template
        """
        DELETE FROM delta.`{{ location.string }}` WHERE id = 1
        """
      When query
        """
        SELECT id, value FROM delta_delete_path ORDER BY id
        """
      Then query result ordered
        | id | value |
        | 2  | keep  |
      When query template
        """
        DELETE FROM delta.`{{ location.string }}` AS target WHERE target.id = 2
        """
      Then query result collected
        | num_affected_rows |
        | 1                 |
      Then delta log latest commit info contains
        | path                            | value    |
        | operation                       | "DELETE" |
        | operationMetrics.numDeletedRows | 1        |
      When query template
        """
        SELECT id, value FROM delta.`{{ location.string }}`
        """
      Then query result collected
        | id | value |
      When query template
        """
        DELETE FROM delta.`{{ location.string }}` WHERE id = 2
        """
      Then query result collected
        | num_affected_rows |
        | 0                 |

    Scenario: DELETE preserves rows for which the predicate is unknown
      Given variable location for temporary directory delta_delete_unknown
      Given final statement
        """
        DROP TABLE IF EXISTS delta_delete_unknown
        """
      Given statement template
        """
        CREATE TABLE delta_delete_unknown (id INT, value INT)
        USING DELTA LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_delete_unknown VALUES (1, NULL), (2, 10), (3, 20)
        """
      Given statement
        """
        DELETE FROM delta_delete_unknown WHERE value > 10
        """
      When query
        """
        SELECT id, value FROM delta_delete_unknown ORDER BY id
        """
      Then query result ordered
        | id | value |
        | 1  | NULL  |
        | 2  | 10    |

    Scenario: DELETE rejects a non-deterministic predicate before writing
      Given variable location for temporary directory delta_delete_nondeterministic
      Given final statement
        """
        DROP TABLE IF EXISTS delta_delete_nondeterministic
        """
      Given statement template
        """
        CREATE TABLE delta_delete_nondeterministic (id INT, value STRING)
        USING DELTA LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_delete_nondeterministic VALUES (1, 'one'), (2, 'two')
        """
      When query
        """
        DELETE FROM delta_delete_nondeterministic WHERE rand() > 0.5
        """
      Then query error Non-deterministic expressions are not allowed in DELETE conditions
      When query
        """
        SELECT id, value FROM delta_delete_nondeterministic ORDER BY id
        """
      Then query result ordered
        | id | value |
        | 1  | one   |
        | 2  | two   |

    Scenario: DELETE rejects target columns that collide with row-level metadata
      Given variable location for temporary directory delta_delete_internal_column
      Given final statement
        """
        DROP TABLE IF EXISTS delta_delete_internal_column
        """
      Given statement template
        """
        CREATE TABLE delta_delete_internal_column (
          id INT,
          `__sail_file_path` STRING
        )
        USING DELTA LOCATION {{ location.sql }}
        """
      When query
        """
        DELETE FROM delta_delete_internal_column WHERE id = 1
        """
      Then query error reserved internal column name

  Rule: Basic operations
    Background:
      Given variable location for temporary directory x
      Given final statement
        """
        DROP TABLE IF EXISTS delta_delete_basic
        """
      Given statement template
        """
        CREATE TABLE delta_delete_basic (
          id INT,
          name STRING,
          age INT,
          department STRING,
          salary INT,
          active BOOLEAN
        )
        USING DELTA LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_delete_basic
        SELECT * FROM VALUES
          (1, 'Alice', 25, 'Engineering', 75000, true),
          (2, 'Bob', 30, 'Marketing', 65000, true),
          (3, 'Charlie', 35, 'Engineering', 85000, false),
          (4, 'Diana', 28, 'Sales', 55000, true),
          (5, 'Eve', 32, 'Marketing', 70000, true),
          (6, 'Frank', 40, 'Engineering', 95000, false),
          (7, 'Grace', 27, 'Sales', 50000, true),
          (8, 'Henry', 33, 'HR', 60000, true)
        """

    Scenario: Simple condition
      When query
        """
        SELECT COUNT(*) as count FROM delta_delete_basic
        """
      Then query result
        | count |
        | 8     |
      Given statement
        """
        DELETE FROM delta_delete_basic WHERE department = 'Engineering'
        """
      Then delta log latest commit info matches snapshot
      Then delta log latest commit info contains
        | path                        | value                    |
        | operation                   | "DELETE"                 |
        | operationParameters.predicate | "department = 'Engineering' " |
      When query
        """
        SELECT * FROM delta_delete_basic
        """
      Then query result
        | id | name  | age | department | salary | active |
        | 2  | Bob   | 30  | Marketing  | 65000  | true   |
        | 4  | Diana | 28  | Sales      | 55000  | true   |
        | 5  | Eve   | 32  | Marketing  | 70000  | true   |
        | 7  | Grace | 27  | Sales      | 50000  | true   |
        | 8  | Henry | 33  | HR         | 60000  | true   |

    Scenario: Multiple conditions
      Given statement
        """
        DELETE FROM delta_delete_basic
        WHERE (department = 'Marketing' AND age > 30)
          OR (department = 'Sales' AND salary < 60000)
        """
      When query
        """
        SELECT * FROM delta_delete_basic ORDER BY id
        """
      Then query result ordered
        | id | name    | age | department  | salary | active |
        | 1  | Alice   | 25  | Engineering | 75000  | true   |
        | 2  | Bob     | 30  | Marketing   | 65000  | true   |
        | 3  | Charlie | 35  | Engineering | 85000  | false  |
        | 6  | Frank   | 40  | Engineering | 95000  | false  |
        | 8  | Henry   | 33  | HR          | 60000  | true   |

    Scenario: Condition that matches no rows
      Given statement
        """
        DELETE FROM delta_delete_basic WHERE age > 100
        """
      When query
        """
        SELECT COUNT(*) as count FROM delta_delete_basic
        """
      Then query result
        | count |
        | 8     |

    Scenario: Condition that matches all rows
      Given statement
        """
        DELETE FROM delta_delete_basic WHERE age > 0
        """
      When query
        """
        SELECT COUNT(*) as count FROM delta_delete_basic
        """
      Then query result
        | count |
        | 0     |

    Scenario: Complex conditions
      Given statement
      """
      DELETE FROM delta_delete_basic WHERE salary > 69375
      """
      When query
      """
      SELECT * FROM delta_delete_basic ORDER BY salary
      """
      Then query result
        | id | name  | age | department | salary | active |
        | 7  | Grace | 27  | Sales      | 50000  | true   |
        | 4  | Diana | 28  | Sales      | 55000  | true   |
        | 8  | Henry | 33  | HR         | 60000  | true   |
        | 2  | Bob   | 30  | Marketing  | 65000  | true   |

  Rule: Partition-only deletes compare logical values
    Scenario: Numeric partition comparisons delete only matching files
      Given variable location for temporary directory delta_delete_numeric_partitions
      Given final statement
        """
        DROP TABLE IF EXISTS delta_delete_numeric_partitions
        """
      Given statement template
        """
        CREATE TABLE delta_delete_numeric_partitions (p INT, q INT, v INT)
        USING DELTA PARTITIONED BY (p, q) LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_delete_numeric_partitions VALUES
          (10, 2, 100), (2, 10, 200), (3, 2, 300), (NULL, 2, 400)
        """
      When query
        """
        EXPLAIN DELETE FROM delta_delete_numeric_partitions WHERE p > q
        """
      Then query plan matches snapshot
      Given statement
        """
        DELETE FROM delta_delete_numeric_partitions WHERE p > q
        """
      When query
        """
        SELECT p, q, v FROM delta_delete_numeric_partitions ORDER BY v
        """
      Then query result collected ordered
        | p    | q  | v   |
        | 2    | 10 | 200 |
        | NULL | 2  | 400 |

  Rule: Operations on partitioned tables
    Background:
      Given variable location for temporary directory x
      Given final statement
        """
        DROP TABLE IF EXISTS delta_delete_partitioned
        """
      Given statement template
        """
        CREATE TABLE delta_delete_partitioned (
          id INT,
          name STRING,
          year INT,
          month INT,
          value INT
        )
        USING DELTA LOCATION {{ location.sql }}
        PARTITIONED BY (year, month)
        """
      Given statement
        """
        INSERT INTO delta_delete_partitioned
        SELECT * FROM VALUES
          (1, 'Alice', 2023, 1, 100),
          (2, 'Bob', 2023, 1, 200),
          (3, 'Charlie', 2023, 2, 300),
          (4, 'Diana', 2023, 2, 400),
          (5, 'Eve', 2024, 1, 500),
          (6, 'Frank', 2024, 1, 600),
          (7, 'Grace', 2024, 2, 700),
          (8, 'Henry', 2024, 2, 800)
        """

    Scenario: Partition column condition
      Given statement
        """
        DELETE FROM delta_delete_partitioned WHERE year = 2023
        """
      When query
        """
        SELECT id, name, year, month, value
        FROM delta_delete_partitioned ORDER BY id
        """
      Then query result
        | id | name  | year | month | value |
        | 5  | Eve   | 2024 | 1     | 500   |
        | 6  | Frank | 2024 | 1     | 600   |
        | 7  | Grace | 2024 | 2     | 700   |
        | 8  | Henry | 2024 | 2     | 800   |

    Scenario: EXPLAIN shows partition filter pushdown for mixed predicates
      When query
        """
        EXPLAIN
        DELETE FROM delta_delete_partitioned
        WHERE year = 2024
          AND value > 650
        """
      Then query plan matches snapshot

    Scenario: EXPLAIN shares DELETE candidates after an append
      Given statement
        """
        INSERT INTO delta_delete_partitioned
        SELECT * FROM VALUES
          (9, 'Ivy', 2024, 2, 900)
        """
      When query
        """
        EXPLAIN
        DELETE FROM delta_delete_partitioned
        WHERE year = 2024
          AND value > 650
        """
      Then query plan matches snapshot

    Scenario: EXPLAIN shares DELETE candidates after multiple appends
      Given statement
        """
        INSERT INTO delta_delete_partitioned
        SELECT * FROM VALUES
          (9, 'Ivy', 2024, 2, 900)
        """
      Given statement
        """
        INSERT INTO delta_delete_partitioned
        SELECT * FROM VALUES
          (10, 'Jack', 2024, 2, 901)
        """
      When query
        """
        EXPLAIN
        DELETE FROM delta_delete_partitioned
        WHERE year = 2024
          AND value > 650
        """
      Then query plan matches snapshot
      Given statement
        """
        DELETE FROM delta_delete_partitioned
        WHERE year = 2024
          AND value > 650
        """
      When query
        """
        SELECT id, name, year, month, value
        FROM delta_delete_partitioned
        ORDER BY id
        """
      Then query result ordered
        | id | name    | year | month | value |
        | 1  | Alice   | 2023 | 1     | 100   |
        | 2  | Bob     | 2023 | 1     | 200   |
        | 3  | Charlie | 2023 | 2     | 300   |
        | 4  | Diana   | 2023 | 2     | 400   |
        | 5  | Eve     | 2024 | 1     | 500   |
        | 6  | Frank   | 2024 | 1     | 600   |

  Rule: Operations with string comparisons
    Background:
      Given variable location for temporary directory x
      Given final statement
        """
        DROP TABLE IF EXISTS delta_delete_case
        """
      Given statement template
        """
        CREATE TABLE delta_delete_case (
          id INT,
          name STRING,
          department STRING
        )
        USING DELTA LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_delete_case
        SELECT * FROM VALUES
          (1, 'Alice', 'Engineering'),
          (2, 'alice', 'engineering'),
          (3, 'ALICE', 'ENGINEERING'),
          (4, 'Bob', 'Marketing')
        """

    Scenario: Case-sensitive string comparison
      Given statement
        """
        DELETE FROM delta_delete_case WHERE name = 'Alice'
        """
      When query
        """
        SELECT * FROM delta_delete_case ORDER BY id
        """
      Then query result
        | id | name  | department  |
        | 2  | alice | engineering |
        | 3  | ALICE | ENGINEERING |
        | 4  | Bob   | Marketing   |

  Rule: Operations for null values
    Background:
      Given variable location for temporary directory x
      Given final statement
        """
        DROP TABLE IF EXISTS delta_delete_null
        """
      Given statement template
        """
        CREATE TABLE delta_delete_null (
          id INT,
          name STRING,
          department STRING
        )
        USING DELTA LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_delete_null
        SELECT * FROM VALUES
          (1, 'Alice', 'Engineering'),
          (2, 'Bob', NULL),
          (3, NULL, 'Marketing'),
          (4, 'Diana', 'Sales'),
          (5, NULL, NULL)
        """

    Scenario: Null values
      Given statement
        """
        DELETE FROM delta_delete_null WHERE department IS NULL
        """
      When query
        """
        SELECT * FROM delta_delete_null ORDER BY id
        """
      Then query result ordered
        | id | name  | department  |
        | 1  | Alice | Engineering |
        | 3  | NULL  | Marketing   |
        | 4  | Diana | Sales       |

    Scenario: Comparison predicate preserves rows where the result is unknown
      Given statement
        """
        DELETE FROM delta_delete_null WHERE department = 'Engineering'
        """
      When query
        """
        SELECT id, name, department FROM delta_delete_null ORDER BY id
        """
      Then query result ordered
        | id | name  | department |
        | 2  | Bob   | NULL       |
        | 3  | NULL  | Marketing  |
        | 4  | Diana | Sales      |
        | 5  | NULL  | NULL       |

  Rule: EXPLAIN CODEGEN shows stepwise optimization for DELETE
    Background:
      Given variable location for temporary directory delete_explain_codegen
      Given final statement
        """
        DROP TABLE IF EXISTS delta_delete_explain_codegen
        """
      Given statement template
        """
        CREATE TABLE delta_delete_explain_codegen (
          id INT,
          name STRING,
          age INT,
          department STRING,
          salary INT,
          active BOOLEAN
        )
        USING DELTA LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_delete_explain_codegen
        SELECT * FROM VALUES
          (1, 'Alice', 25, 'Engineering', 75000, true),
          (2, 'Bob', 30, 'Marketing', 65000, true),
          (3, 'Charlie', 35, 'Engineering', 85000, false),
          (4, 'Diana', 28, 'Sales', 55000, true),
          (5, 'Eve', 32, 'Marketing', 70000, true),
          (6, 'Frank', 40, 'Engineering', 95000, false),
          (7, 'Grace', 27, 'Sales', 50000, true),
          (8, 'Henry', 33, 'HR', 60000, true)
        """

    Scenario: EXPLAIN CODEGEN includes plan steps and delta rewrite artifacts for DELETE
      When query
        """
        EXPLAIN CODEGEN
        DELETE FROM delta_delete_explain_codegen
        WHERE salary + 1 > 70000
          AND (department = 'Engineering' OR department = 'Marketing')
          AND active IS NOT NULL
        """
      Then query plan matches snapshot

  Rule: Metadata pruning via data-column predicates

    Background:
      Given variable location for temporary directory x
      Given final statement
        """
        DROP TABLE IF EXISTS delta_delete_meta_pruning
        """
      Given statement template
        """
        CREATE TABLE delta_delete_meta_pruning (
          id INT,
          name STRING,
          year INT,
          score INT
        )
        USING DELTA LOCATION {{ location.sql }}
        PARTITIONED BY (year)
        """
      Given statement
        """
        INSERT INTO delta_delete_meta_pruning
        SELECT * FROM VALUES
          (1, 'Alice', 2023, 10),
          (2, 'Bob',   2023, 20),
          (3, 'Carol', 2023, 30),
          (4, 'Dan',   2024, 40),
          (5, 'Eve',   2024, 50),
          (6, 'Frank', 2024, 60)
        """

    Scenario: Partition-only delete uses partition_scan fast path in EXPLAIN
      When query
        """
        EXPLAIN
        DELETE FROM delta_delete_meta_pruning
        WHERE year = 2023
        """
      Then query plan matches snapshot

    Scenario: Partition-only delete removes correct rows
      Given statement
        """
        DELETE FROM delta_delete_meta_pruning WHERE year = 2023
        """
      When query
        """
        SELECT id, name, year, score FROM delta_delete_meta_pruning ORDER BY id
        """
      Then query result ordered
        | id | name  | year | score |
        | 4  | Dan   | 2024 | 40    |
        | 5  | Eve   | 2024 | 50    |
        | 6  | Frank | 2024 | 60    |

    Scenario: Data-column delete with NOT predicate removes correct rows
      Given statement
        """
        DELETE FROM delta_delete_meta_pruning WHERE NOT (score > 50)
        """
      When query
        """
        SELECT id, name, year, score FROM delta_delete_meta_pruning ORDER BY id
        """
      Then query result ordered
        | id | name  | year | score |
        | 6  | Frank | 2024 | 60    |

    Scenario: Data-column delete with BETWEEN predicate removes correct rows
      Given statement
        """
        DELETE FROM delta_delete_meta_pruning WHERE score BETWEEN 20 AND 40
        """
      When query
        """
        SELECT id, name, year, score FROM delta_delete_meta_pruning ORDER BY id
        """
      Then query result ordered
        | id | name  | year | score |
        | 1  | Alice | 2023 | 10    |
        | 5  | Eve   | 2024 | 50    |
        | 6  | Frank | 2024 | 60    |

    Scenario: Data-column delete with IN predicate removes correct rows
      Given statement
        """
        DELETE FROM delta_delete_meta_pruning WHERE score IN (10, 30, 50)
        """
      When query
        """
        SELECT id, name, year, score FROM delta_delete_meta_pruning ORDER BY id
        """
      Then query result ordered
        | id | name  | year | score |
        | 2  | Bob   | 2023 | 20    |
        | 4  | Dan   | 2024 | 40    |
        | 6  | Frank | 2024 | 60    |

    Scenario: Data-column delete with missing stats does not skip a file conservatively
      Given statement
        """
        INSERT INTO delta_delete_meta_pruning
        SELECT * FROM VALUES
          (7, 'Grace', 2024, 5)
        """
      Given statement
        """
        DELETE FROM delta_delete_meta_pruning WHERE score > 55
        """
      When query
        """
        SELECT id, name, year, score FROM delta_delete_meta_pruning ORDER BY id
        """
      Then query result ordered
        | id | name  | year | score |
        | 1  | Alice | 2023 | 10    |
        | 2  | Bob   | 2023 | 20    |
        | 3  | Carol | 2023 | 30    |
        | 4  | Dan   | 2024 | 40    |
        | 5  | Eve   | 2024 | 50    |
        | 7  | Grace | 2024 | 5     |

  Rule: Overwrite-if (REPLACE WHERE) with mixed hit/non-hit files

    Background:
      Given variable location for temporary directory delta_overwrite_mixed
      Given final statement
        """
        DROP TABLE IF EXISTS delta_overwrite_mixed
        """
      Given statement template
        """
        CREATE TABLE delta_overwrite_mixed (
          id INT,
          category STRING,
          score INT
        )
        USING DELTA LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_overwrite_mixed
        SELECT * FROM VALUES
          (1, 'A', 10),
          (2, 'B', 20)
        AS tab(id, category, score)
        """
      Given statement
        """
        INSERT INTO delta_overwrite_mixed
        SELECT * FROM VALUES
          (3, 'A', 30),
          (4, 'C', 40)
        AS tab(id, category, score)
        """

    Scenario: REPLACE WHERE keeps non-matching file when condition is stats-based
      Given statement
        """
        INSERT INTO delta_overwrite_mixed
        REPLACE WHERE score > 25
        SELECT * FROM VALUES
          (5, 'A', 99)
        AS tab(id, category, score)
        """
      When query
        """
        SELECT id, category, score FROM delta_overwrite_mixed ORDER BY id
        """
      Then query result ordered
        | id | category | score |
        | 1  | A        | 10    |
        | 2  | B        | 20    |
        | 5  | A        | 99    |

  Rule: Candidate discovery with metadata as data

    Scenario: DELETE shares one replay across the DV and CDC branches
      Given variable location for temporary directory delta_delete_shared_replay
      Given final statement
        """
        DROP TABLE IF EXISTS delta_delete_shared_replay
        """
      Given statement template
        """
        CREATE TABLE delta_delete_shared_replay (id INT, v INT)
        USING DELTA LOCATION {{ location.sql }}
        OPTIONS (metadataAsDataRead 'true')
        TBLPROPERTIES ('delta.enableDeletionVectors' = 'true', 'delta.enableChangeDataFeed' = 'true')
        """
      Given statement
        """
        INSERT INTO delta_delete_shared_replay VALUES (1, 10), (2, 20), (3, 30)
        """
      When query
        """
        EXPLAIN DELETE FROM delta_delete_shared_replay WHERE id = 2
        """
      Then query plan matches snapshot
      Given statement
        """
        DELETE FROM delta_delete_shared_replay WHERE id = 2
        """
      When query
        """
        SELECT * FROM delta_delete_shared_replay ORDER BY id
        """
      Then query result ordered
        | id | v  |
        | 1  | 10 |
        | 3  | 30 |
