# SPDX-License-Identifier: Apache-2.0

Feature: Delta Lake Row Tracking

  Rule: CREATE OR REPLACE TABLE enables row tracking and tracks subsequent writes and overwrites

    Scenario: CREATE OR REPLACE TABLE enables row tracking on an untracked table and tracks inserts and overwrites
      Given variable location for temporary directory delta_row_tracking_replace
      Given variable delta_log for delta log of location
      Given final statement
        """
        DROP TABLE IF EXISTS delta_row_tracking_replace_test
        """
      Given statement template
        """
        CREATE TABLE delta_row_tracking_replace_test (id BIGINT)
        USING DELTA
        LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_row_tracking_replace_test VALUES (1), (2), (3)
        """
      Given statement template
        """
        CREATE OR REPLACE TABLE delta_row_tracking_replace_test (id BIGINT)
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES ('delta.enableRowTracking' = 'true')
        """
      Then delta log latest effective protocol and metadata contains
        | path                                                  | value                                                           |
        | protocol.minReaderVersion                             | 1                                                               |
        | protocol.minWriterVersion                             | 7                                                               |
        | protocol.writerFeatures                               | ["appendOnly", "invariants", "rowTracking", "domainMetadata"]   |
        | metaData.configuration['delta.enableRowTracking']     | "true"                                                          |
      Given statement
        """
        INSERT INTO delta_row_tracking_replace_test VALUES (10), (11)
        """
      Then delta log latest commit info contains
        | path                                    | value  |
        | tags['delta.rowTracking.preserved']     | "true" |
      Then delta log JSON file 00000000000000000003.crc in delta_log contains
        | path                              | value                           |
        | domainMetadata[0].domain          | "delta.rowTracking"             |
        | domainMetadata[0].configuration   | "{\"rowIdHighWaterMark\":1}"    |
        | domainMetadata[0].removed         | false                           |
      Given statement
        """
        INSERT OVERWRITE delta_row_tracking_replace_test VALUES (20), (21), (22)
        """
      Then delta log latest commit info contains
        | path                                    | value  |
        | tags['delta.rowTracking.preserved']     | "true" |
      Then delta log JSON file 00000000000000000004.crc in delta_log contains
        | path                              | value                           |
        | domainMetadata[0].domain          | "delta.rowTracking"             |
        | domainMetadata[0].configuration   | "{\"rowIdHighWaterMark\":4}"    |
        | domainMetadata[0].removed         | false                           |
      When query
        """
        SELECT id FROM delta_row_tracking_replace_test ORDER BY id
        """
      Then query result ordered
        | id |
        | 20 |
        | 21 |
        | 22 |

    Scenario: CREATE OR REPLACE TABLE AS SELECT on a row-tracking table preserves row tracking and advances high-water mark
      Given variable location for temporary directory delta_row_tracking_rtas_continue
      Given variable delta_log for delta log of location
      Given final statement
        """
        DROP TABLE IF EXISTS delta_row_tracking_rtas_continue_test
        """
      Given statement template
        """
        CREATE TABLE delta_row_tracking_rtas_continue_test (id BIGINT)
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES ('delta.enableRowTracking' = 'true')
        """
      Given statement
        """
        INSERT INTO delta_row_tracking_rtas_continue_test VALUES (1), (2), (3)
        """
      Given statement template
        """
        CREATE OR REPLACE TABLE delta_row_tracking_rtas_continue_test
        USING DELTA
        LOCATION {{ location.sql }}
        AS SELECT CAST(id AS BIGINT) AS id FROM VALUES (10), (11) AS v(id)
        """
      Then delta log latest effective protocol and metadata contains
        | path                                              | value                                                         |
        | protocol.minWriterVersion                         | 7                                                             |
        | protocol.writerFeatures                           | ["rowTracking", "domainMetadata", "appendOnly", "invariants"] |
        | metaData.configuration['delta.enableRowTracking'] | "true"                                                        |
      Then delta log latest commit info contains
        | path                                | value  |
        | tags['delta.rowTracking.preserved'] | "true" |
      Then delta log JSON file 00000000000000000002.crc in delta_log contains
        | path                            | value                        |
        | domainMetadata[0].domain        | "delta.rowTracking"          |
        | domainMetadata[0].configuration | "{\"rowIdHighWaterMark\":4}" |
        | domainMetadata[0].removed       | false                        |
      When query
        """
        SELECT id FROM delta_row_tracking_rtas_continue_test ORDER BY id
        """
      Then query result ordered
        | id |
        | 10 |
        | 11 |

  Rule: ALTER TABLE rejects modifying or unsetting materialized row-tracking column properties

    Scenario Outline: ALTER TABLE SET TBLPROPERTIES rejects materialized row-tracking column name overrides
      Given variable location for temporary directory delta_row_tracking_alter_mat
      Given final statement
        """
        DROP TABLE IF EXISTS delta_row_tracking_alter_mat_test
        """
      Given config spark.databricks.delta.allowArbitraryProperties.enabled = <allow_arbitrary>
      Given statement template
        """
        CREATE TABLE delta_row_tracking_alter_mat_test (id BIGINT)
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES ('delta.enableRowTracking' = 'true')
        """
      Given statement with error Cannot modify table property
        """
        ALTER TABLE delta_row_tracking_alter_mat_test
        SET TBLPROPERTIES ('<property_key>' = '_hijacked')
        """

      Examples:
        | allow_arbitrary | property_key                                             |
        | false           | delta.rowTracking.materializedRowIdColumnName            |
        | true            | DELTA.ROWTRACKING.MATERIALIZEDROWIDCOLUMNNAME            |
        | false           | delta.rowTracking.materializedRowCommitVersionColumnName |
        | true            | delta.rowtracking.materializedrowcommitversioncolumnname |

    Scenario: ALTER TABLE UNSET TBLPROPERTIES rejects materialized row-tracking column names after disabling row tracking
      Given variable location for temporary directory delta_row_tracking_unset_mat
      Given final statement
        """
        DROP TABLE IF EXISTS delta_row_tracking_unset_mat_test
        """
      Given config spark.databricks.delta.allowArbitraryProperties.enabled = true
      Given statement template
        """
        CREATE TABLE delta_row_tracking_unset_mat_test (id BIGINT)
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES ('delta.enableRowTracking' = 'true')
        """
      Given statement
        """
        ALTER TABLE delta_row_tracking_unset_mat_test
        SET TBLPROPERTIES ('delta.enableRowTracking' = 'false')
        """
      Given statement with error Cannot unset table property
        """
        ALTER TABLE delta_row_tracking_unset_mat_test
        UNSET TBLPROPERTIES ('delta.rowTracking.materializedRowIdColumnName')
        """
      Given statement with error Cannot unset table property
        """
        ALTER TABLE delta_row_tracking_unset_mat_test
        UNSET TBLPROPERTIES ('delta.rowTracking.materializedRowCommitVersionColumnName')
        """
      Then delta log latest effective protocol and metadata contains
        | path                                              | value   |
        | metaData.configuration['delta.enableRowTracking'] | "false" |

  Rule: REPLACE TABLE enforces rowTrackingSuspended mutual exclusion and case-insensitive column collisions

    Scenario: REPLACE TABLE with rowTrackingSuspended=true requires explicitly disabling enableRowTracking
      Given variable location for temporary directory delta_row_tracking_replace_suspended
      Given final statement
        """
        DROP TABLE IF EXISTS delta_row_tracking_replace_suspended_test
        """
      Given statement template
        """
        CREATE TABLE delta_row_tracking_replace_suspended_test (id BIGINT)
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES ('delta.enableRowTracking' = 'true')
        """
      Given statement
        """
        INSERT INTO delta_row_tracking_replace_suspended_test VALUES (1), (2)
        """
      When query template
        """
        REPLACE TABLE delta_row_tracking_replace_suspended_test (id BIGINT)
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES ('delta.rowTrackingSuspended' = 'true')
        """
      Then query error (?i)DELTA_ROW_TRACKING_ILLEGAL_PROPERTY_COMBINATION|cannot both be true|both set to true
      When query template
        """
        REPLACE TABLE delta_row_tracking_replace_suspended_test
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES ('delta.rowTrackingSuspended' = 'true')
        AS SELECT CAST(id AS BIGINT) AS id FROM VALUES (10) AS v(id)
        """
      Then query error (?i)DELTA_ROW_TRACKING_ILLEGAL_PROPERTY_COMBINATION|cannot both be true|both set to true
      Given statement template
        """
        REPLACE TABLE delta_row_tracking_replace_suspended_test
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES ('delta.enableRowTracking' = 'false', 'delta.rowTrackingSuspended' = 'true')
        AS SELECT CAST(id AS BIGINT) AS id FROM VALUES (10), (11) AS v(id)
        """
      Then delta log latest effective protocol and metadata contains
        | path                                                 | value   |
        | metaData.configuration['delta.enableRowTracking']    | "false" |
        | metaData.configuration['delta.rowTrackingSuspended'] | "true"  |
      When query
        """
        SELECT id FROM delta_row_tracking_replace_suspended_test ORDER BY id
        """
      Then query result ordered
        | id |
        | 10 |
        | 11 |

    Scenario: Materialized row-tracking column name collision checks are case-insensitive on CREATE and ALTER
      Given variable location for temporary directory delta_row_tracking_case_collision
      Given variable bad_location for temporary directory delta_row_tracking_case_collision_bad
      Given final statement
        """
        DROP TABLE IF EXISTS delta_row_tracking_case_collision_bad_test
        """
      Given final statement
        """
        DROP TABLE IF EXISTS delta_row_tracking_case_collision_test
        """
      When query template
        """
        CREATE TABLE delta_row_tracking_case_collision_bad_test (Id BIGINT)
        USING DELTA
        LOCATION {{ bad_location.sql }}
        TBLPROPERTIES (
          'delta.enableRowTracking' = 'true',
          'delta.rowTracking.materializedRowIdColumnName' = 'ID'
        )
        """
      Then query error (?i)conflict
      Given statement template
        """
        CREATE TABLE delta_row_tracking_case_collision_test (id BIGINT)
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES (
          'delta.enableRowTracking' = 'true',
          'delta.rowTracking.materializedRowIdColumnName' = '_Mat_Row_Id',
          'delta.rowTracking.materializedRowCommitVersionColumnName' = '_Mat_Commit_Ver'
        )
        """
      When query
        """
        ALTER TABLE delta_row_tracking_case_collision_test ADD COLUMNS (_mat_row_id BIGINT)
        """
      Then query error (?i)conflict
      When query
        """
        ALTER TABLE delta_row_tracking_case_collision_test ADD COLUMNS (_MAT_COMMIT_VER BIGINT)
        """
      Then query error (?i)conflict
