# SPDX-License-Identifier: Apache-2.0

Feature: Delta Lake Table Replacement

  Rule: REPLACE TABLE and CREATE OR REPLACE TABLE AS SELECT preserve TBLPROPERTIES and table features

    Scenario: REPLACE TABLE AS SELECT preserves TBLPROPERTIES and enables row tracking
      Given variable location for temporary directory delta_rtas_tblprops
      Given final statement
        """
        DROP TABLE IF EXISTS delta_rtas_tblprops_test
        """
      Given statement template
        """
        CREATE TABLE delta_rtas_tblprops_test (id BIGINT)
        USING DELTA
        LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_rtas_tblprops_test VALUES (1), (2)
        """
      Given statement template
        """
        REPLACE TABLE delta_rtas_tblprops_test
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES ('delta.enableRowTracking' = 'true', 'custom.tag' = 'rtas')
        AS SELECT CAST(id AS BIGINT) AS id FROM VALUES (10), (11) AS v(id)
        """
      Then delta log latest effective protocol and metadata contains
        | path                                              | value   |
        | protocol.minWriterVersion                         | 7       |
        | metaData.configuration['delta.enableRowTracking'] | "true"  |
        | metaData.configuration['custom.tag']              | "rtas"  |
      Then delta log latest commit info contains
        | path                                | value  |
        | tags['delta.rowTracking.preserved'] | "true" |
      When query
        """
        SHOW TBLPROPERTIES delta_rtas_tblprops_test ('custom.tag')
        """
      Then query result
        | key        | value |
        | custom.tag | rtas  |
      When query
        """
        SELECT id FROM delta_rtas_tblprops_test ORDER BY id
        """
      Then query result ordered
        | id |
        | 10 |
        | 11 |

    Scenario: CREATE OR REPLACE TABLE AS SELECT preserves clustering and row-tracking TBLPROPERTIES on new and existing tables
      Given variable location for temporary directory delta_cortas_tblprops
      Given final statement
        """
        DROP TABLE IF EXISTS delta_cortas_tblprops_test
        """
      Given statement template
        """
        CREATE OR REPLACE TABLE delta_cortas_tblprops_test
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES (
          'delta.feature.clustering' = 'supported',
          'delta.enableRowTracking' = 'true',
          'custom.stage' = 'initial'
        )
        AS SELECT CAST(id AS BIGINT) AS id, CAST(k AS BIGINT) AS k FROM VALUES (1, 10), (2, 20) AS v(id, k)
        """
      Then delta log latest effective protocol and metadata contains
        | path                                              | value     |
        | protocol.minWriterVersion                         | 7         |
        | metaData.configuration['delta.enableRowTracking'] | "true"    |
        | metaData.configuration['custom.stage']            | "initial" |
      When query
        """
        SHOW TBLPROPERTIES delta_cortas_tblprops_test ('custom.stage')
        """
      Then query result
        | key          | value   |
        | custom.stage | initial |
      Given statement template
        """
        CREATE OR REPLACE TABLE delta_cortas_tblprops_test
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES (
          'delta.feature.clustering' = 'supported',
          'delta.enableRowTracking' = 'true',
          'custom.stage' = 'replaced'
        )
        AS SELECT CAST(id AS BIGINT) AS id, CAST(k AS BIGINT) AS k FROM VALUES (3, 30) AS v(id, k)
        """
      Then delta log latest effective protocol and metadata contains
        | path                                              | value      |
        | protocol.minWriterVersion                         | 7          |
        | metaData.configuration['delta.enableRowTracking'] | "true"     |
        | metaData.configuration['custom.stage']            | "replaced" |
      Then delta log latest commit info contains
        | path                                | value  |
        | tags['delta.rowTracking.preserved'] | "true" |
      When query
        """
        SHOW TBLPROPERTIES delta_cortas_tblprops_test ('custom.stage')
        """
      Then query result
        | key          | value    |
        | custom.stage | replaced |
      When query
        """
        DESCRIBE DETAIL delta_cortas_tblprops_test
        """
      Then query result row where "format" is "delta" has "clusteringColumns" equal to "[]"
      When query
        """
        SELECT id, k FROM delta_cortas_tblprops_test ORDER BY id
        """
      Then query result ordered
        | id | k  |
        | 3  | 30 |

  Rule: Explicit overwriteSchema=false is rejected on table replacement while INSERT OVERWRITE succeeds

    Scenario: REPLACE TABLE and CREATE OR REPLACE TABLE reject explicit overwriteSchema=false
      Given variable location for temporary directory delta_replace_no_overwrite_schema
      Given variable fresh_location for temporary directory delta_replace_fresh_no_overwrite_schema
      Given final statement
        """
        DROP TABLE IF EXISTS delta_replace_no_ow_existing
        """
      Given final statement
        """
        DROP TABLE IF EXISTS delta_replace_no_ow_nonexistent
        """
      Given statement template
        """
        CREATE TABLE delta_replace_no_ow_existing (id BIGINT)
        USING DELTA
        LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_replace_no_ow_existing VALUES (1), (2)
        """
      When query template
        """
        REPLACE TABLE delta_replace_no_ow_existing
        USING DELTA
        LOCATION {{ location.sql }}
        OPTIONS (overwriteSchema 'false')
        AS SELECT CAST(id AS BIGINT) AS id FROM VALUES (10) AS v(id)
        """
      Then query error (?i)overwriteSchema
      When query template
        """
        REPLACE TABLE delta_replace_no_ow_existing (id BIGINT)
        USING DELTA
        LOCATION {{ location.sql }}
        OPTIONS (overwriteSchema 'false')
        """
      Then query error (?i)overwriteSchema
      When query template
        """
        CREATE OR REPLACE TABLE delta_replace_no_ow_nonexistent
        USING DELTA
        LOCATION {{ fresh_location.sql }}
        OPTIONS (overwriteSchema 'false')
        AS SELECT CAST(id AS BIGINT) AS id FROM VALUES (10) AS v(id)
        """
      Then query error (?i)overwriteSchema
      When query
        """
        SELECT id FROM delta_replace_no_ow_existing ORDER BY id
        """
      Then query result ordered
        | id |
        | 1  |
        | 2  |
      Given statement
        """
        INSERT OVERWRITE delta_replace_no_ow_existing VALUES (99)
        """
      When query
        """
        SELECT id FROM delta_replace_no_ow_existing ORDER BY id
        """
      Then query result ordered
        | id |
        | 99 |

  Rule: Non-Glue listing tables support CREATE OR REPLACE TABLE AS SELECT

    Scenario: CREATE OR REPLACE TABLE AS SELECT replaces data, schema, and TBLPROPERTIES on a Parquet table
      Given variable location for temporary directory parquet_cortas_replace
      Given final statement
        """
        DROP TABLE IF EXISTS parquet_cortas_replace_test
        """
      Given statement template
        """
        CREATE OR REPLACE TABLE parquet_cortas_replace_test
        USING PARQUET
        LOCATION {{ location.sql }}
        TBLPROPERTIES ('custom.stage' = 'v1', 'custom.stale' = 'remove_me')
        AS SELECT CAST(1 AS BIGINT) AS id, 'alice' AS name
        """
      When query
        """
        SELECT id, name FROM parquet_cortas_replace_test
        """
      Then query result
        | id | name  |
        | 1  | alice |
      Given statement template
        """
        CREATE OR REPLACE TABLE parquet_cortas_replace_test
        USING PARQUET
        LOCATION {{ location.sql }}
        TBLPROPERTIES ('custom.stage' = 'v2')
        AS SELECT CAST(id AS BIGINT) AS id, score FROM VALUES (10, 100), (20, 200) AS v(id, score)
        """
      When query
        """
        SHOW TBLPROPERTIES parquet_cortas_replace_test ('custom.stage')
        """
      Then query result
        | key          | value |
        | custom.stage | v2    |
      When query
        """
        SHOW TBLPROPERTIES parquet_cortas_replace_test ('custom.stale')
        """
      Then query result row where "key" is "custom.stale" has "value" containing "does not have property"
      When query
        """
        SELECT id, score FROM parquet_cortas_replace_test ORDER BY id
        """
      Then query result ordered
        | id | score |
        | 10 | 100   |
        | 20 | 200   |
