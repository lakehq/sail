# SPDX-License-Identifier: Apache-2.0

Feature: Delta Lake Authoritative Schema and Property Refresh

  Rule: Authoritative _delta_log properties govern INSERT, UPDATE, MERGE, and ADD CONSTRAINT after DROP CONSTRAINT

    Scenario: Dropped CHECK constraint is never resurrected from stale catalog properties on INSERT, UPDATE, MERGE, or ADD CONSTRAINT
      Given variable location for temporary directory delta_authoritative_props
      Given final statement
        """
        DROP TABLE IF EXISTS delta_authoritative_props_tbl
        """
      Given statement template
        """
        CREATE TABLE delta_authoritative_props_tbl (
          id INT,
          amount INT
        )
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES ('delta.constraints.pos_amount' = 'amount > 0')
        """
      Given statement
        """
        INSERT INTO delta_authoritative_props_tbl VALUES (1, 10)
        """
      Given statement
        """
        ALTER TABLE delta_authoritative_props_tbl DROP CONSTRAINT pos_amount
        """
      Given statement
        """
        INSERT INTO delta_authoritative_props_tbl VALUES (2, -5)
        """
      Given statement
        """
        UPDATE delta_authoritative_props_tbl SET amount = -20 WHERE id = 1
        """
      Given statement
        """
        MERGE INTO delta_authoritative_props_tbl AS t
        USING (SELECT 2 AS id, -50 AS amount UNION ALL SELECT 3 AS id, -99 AS amount) AS s
        ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET t.amount = s.amount
        WHEN NOT MATCHED THEN INSERT (id, amount) VALUES (s.id, s.amount)
        """
      When query
        """
        SELECT id, amount FROM delta_authoritative_props_tbl ORDER BY id
        """
      Then query result ordered
        | id | amount |
        | 1  | -20    |
        | 2  | -50    |
        | 3  | -99    |
      Given statement
        """
        UPDATE delta_authoritative_props_tbl SET amount = 100
        """
      Given statement
        """
        ALTER TABLE delta_authoritative_props_tbl ADD CONSTRAINT pos_amount CHECK (amount > 0)
        """
      Given statement with error DELTA_VIOLATE_CONSTRAINT_WITH_VALUES
        """
        INSERT INTO delta_authoritative_props_tbl VALUES (4, 0)
        """
