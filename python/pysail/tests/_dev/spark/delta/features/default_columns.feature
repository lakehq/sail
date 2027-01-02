# SPDX-License-Identifier: Apache-2.0

Feature: Delta Lake Default Columns

  Rule: Default columns are materialized during inserts

    Background:
      Given variable location for temporary directory default_col_basic
      Given final statement
        """
        DROP TABLE IF EXISTS delta_default_col_basic
        """

    Scenario: Insert omitted columns and explicit DEFAULT values
      Given statement template
        """
        CREATE TABLE delta_default_col_basic (
          id INT,
          status STRING DEFAULT 'new',
          qty INT DEFAULT 10
        )
        USING DELTA
        TBLPROPERTIES('delta.feature.allowColumnDefaults' = 'supported')
        LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_default_col_basic (id)
        VALUES (1), (2)
        """
      Given statement
        """
        INSERT INTO delta_default_col_basic
        VALUES (3, DEFAULT, 5), (4, 'done', DEFAULT)
        """
      When query
        """
        SELECT id, status, qty FROM delta_default_col_basic ORDER BY id
        """
      Then query result ordered
        | id | status | qty |
        | 1  | new    | 10  |
        | 2  | new    | 10  |
        | 3  | new    | 5   |
        | 4  | done   | 10  |

    Scenario: Explicit DEFAULT for a column without a default writes NULL
      Given statement template
        """
        CREATE TABLE delta_default_col_basic (
          id INT,
          note STRING
        )
        USING DELTA
        TBLPROPERTIES('delta.feature.allowColumnDefaults' = 'supported')
        LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_default_col_basic
        VALUES (1, DEFAULT)
        """
      When query
        """
        SELECT id, note FROM delta_default_col_basic ORDER BY id
        """
      Then query result ordered
        | id | note |
        | 1  | NULL |

  Rule: Defaults can be altered on existing Delta columns

    Background:
      Given variable location for temporary directory default_col_alter
      Given final statement
        """
        DROP TABLE IF EXISTS delta_default_col_alter
        """

    Scenario: Alter column SET DEFAULT and DROP DEFAULT
      Given statement template
        """
        CREATE TABLE delta_default_col_alter (
          id INT,
          status STRING
        )
        USING DELTA
        TBLPROPERTIES('delta.feature.allowColumnDefaults' = 'supported')
        LOCATION {{ location.sql }}
        """
      Given statement
        """
        ALTER TABLE delta_default_col_alter ALTER COLUMN status SET DEFAULT 'set'
        """
      Given statement
        """
        INSERT INTO delta_default_col_alter (id)
        VALUES (1)
        """
      Given statement
        """
        ALTER TABLE delta_default_col_alter ALTER COLUMN status DROP DEFAULT
        """
      Given statement
        """
        INSERT INTO delta_default_col_alter
        VALUES (2, DEFAULT)
        """
      When query
        """
        SELECT id, status FROM delta_default_col_alter ORDER BY id
        """
      Then query result ordered
        | id | status |
        | 1  | set    |
        | 2  | NULL   |

  Rule: Delta log metadata records default column protocol features

    Background:
      Given variable location for temporary directory default_col_meta
      Given variable delta_log for delta log of location
      Given final statement
        """
        DROP TABLE IF EXISTS delta_default_col_meta
        """

    Scenario: Default columns enable allowColumnDefaults and CURRENT_DEFAULT metadata
      Given statement template
        """
        CREATE TABLE delta_default_col_meta (
          id INT,
          qty INT DEFAULT 10
        )
        USING DELTA
        LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_default_col_meta (id)
        VALUES (1)
        """
      Then delta log first commit protocol and metadata contains
        | path                                                 | value                   |
        | protocol.minWriterVersion                            | 7                       |
        | protocol.writerFeatures                              | ["allowColumnDefaults", "appendOnly", "invariants"] |
        | metaData.schemaString.fields[1].metadata.CURRENT_DEFAULT | "10"                    |

  Rule: DEFAULT is restricted to standalone INSERT values

    Background:
      Given variable location for temporary directory default_col_errors
      Given variable real_default_loc for temporary directory real_default_col
      Given final statement
        """
        DROP TABLE IF EXISTS delta_default_col_errors
        """
      Given final statement
        """
        DROP TABLE IF EXISTS delta_real_default_col
        """

    Scenario: DEFAULT cannot be used inside an expression
      Given statement template
        """
        CREATE TABLE delta_default_col_errors (
          id INT,
          qty INT DEFAULT 10,
          label STRING DEFAULT 'ok'
        )
        USING DELTA
        TBLPROPERTIES('delta.feature.allowColumnDefaults' = 'supported')
        LOCATION {{ location.sql }}
        """
      When query
        """
        INSERT INTO delta_default_col_errors
        VALUES (1, DEFAULT + 1, 'a')
        """
      Then query error DEFAULT must be a standalone INSERT value
      When query
        """
        INSERT INTO delta_default_col_errors
        VALUES (1, CAST(DEFAULT AS SMALLINT), 'a'), (2, 100000, 'b')
        """
      Then query error DEFAULT must be a standalone INSERT value
      When query
        """
        INSERT INTO delta_default_col_errors
        VALUES (1, CAST(CAST(DEFAULT AS SMALLINT) AS INT), 'a')
        """
      Then query error DEFAULT must be a standalone INSERT value
      When query
        """
        INSERT INTO delta_default_col_errors
        VALUES (1, 10, TRY_CAST(CAST(DEFAULT AS INT) AS STRING))
        """
      Then query error DEFAULT must be a standalone INSERT value
      When query
        """
        INSERT INTO delta_default_col_errors
        VALUES (1, IF(DEFAULT = 10, 0, 1), 'a')
        """
      Then query error DEFAULT must be a standalone INSERT value
      When query
        """
        INSERT INTO delta_default_col_errors
        VALUES (1, (SELECT * FROM VALUES (DEFAULT)), 'a')
        """
      Then query error DEFAULT is only supported as a standalone VALUES item in INSERT
      Given statement
        """
        INSERT INTO delta_default_col_errors VALUES (1, DEFAULT, DEFAULT)
        """
      When query
        """
        UPDATE delta_default_col_errors SET label = CAST(DEFAULT AS STRING) WHERE id = 1
        """
      Then query error DEFAULT must be a standalone UPDATE assignment value
      When query
        """
        UPDATE delta_default_col_errors SET label = CAST(CAST(DEFAULT AS INT) AS STRING) WHERE id = 1
        """
      Then query error DEFAULT must be a standalone UPDATE assignment value

    Scenario: UPDATE resolves a real column named default in predicates
      Given statement template
        """
        CREATE TABLE delta_real_default_col (
          id INT,
          `default` INT DEFAULT 5,
          label STRING DEFAULT 'ok'
        )
        USING DELTA
        TBLPROPERTIES('delta.feature.allowColumnDefaults' = 'supported')
        LOCATION {{ real_default_loc.sql }}
        """
      Given statement
        """
        INSERT INTO delta_real_default_col
        VALUES (1, 100, 'a'), (2, NULL, 'b')
        """
      Given statement
        """
        UPDATE delta_real_default_col SET label = 'not_null' WHERE `default` IS NOT NULL
        """
      When query
        """
        SELECT id, `default`, label FROM delta_real_default_col ORDER BY id
        """
      Then query result ordered
        | id | default | label    |
        | 1  | 100     | not_null |
        | 2  | NULL    | b        |
