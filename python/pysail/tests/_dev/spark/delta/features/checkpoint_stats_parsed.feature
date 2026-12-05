# SPDX-License-Identifier: Apache-2.0

Feature: Delta Lake Checkpoint stats_parsed and partitionValues_parsed

  Rule: Checkpoint parquet emits parsed stats fields by default

    Background:
      Given variable location for temporary directory delta_cp_stats_default
      Given final statement
        """
        DROP TABLE IF EXISTS delta_cp_stats_default_test
        """
      Given statement template
        """
        CREATE TABLE delta_cp_stats_default_test (id INT)
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES ('delta.checkpointInterval' = '1')
        """
      Given statement
        """
        INSERT INTO delta_cp_stats_default_test VALUES (1), (2), (3)
        """
      Given statement
        """
        INSERT INTO delta_cp_stats_default_test VALUES (4)
        """

    Scenario: Checkpoint has stats_parsed but no partitionValues_parsed sub-field
      When query
        """
        SELECT * FROM delta_cp_stats_default_test ORDER BY id
        """
      Then query result ordered
        | id |
        | 1  |
        | 2  |
        | 3  |
        | 4  |
      Then checkpoint parquet file 00000000000000000001.checkpoint.parquet in location contains add fields
        | path                     | value |
        | stats_parsed.numRecords  | 3     |
        | stats_parsed.minValues.id | 1     |
        | stats_parsed.maxValues.id | 3     |
      Then checkpoint parquet file 00000000000000000001.checkpoint.parquet in location does not contain add sub-field partitionValues_parsed

  Rule: Checkpoint parsed stats fields can be disabled

    Background:
      Given variable location for temporary directory delta_cp_stats_struct_disabled
      Given final statement
        """
        DROP TABLE IF EXISTS delta_cp_stats_struct_disabled_test
        """
      Given statement template
        """
        CREATE TABLE delta_cp_stats_struct_disabled_test (id INT)
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES (
          'delta.checkpointInterval' = '1',
          'delta.checkpoint.writeStatsAsStruct' = 'false'
        )
        """
      Given statement
        """
        INSERT INTO delta_cp_stats_struct_disabled_test VALUES (1), (2), (3)
        """
      Given statement
        """
        INSERT INTO delta_cp_stats_struct_disabled_test VALUES (4)
        """

    Scenario: Checkpoint has no stats_parsed or partitionValues_parsed sub-field when disabled
      When query
        """
        SELECT * FROM delta_cp_stats_struct_disabled_test ORDER BY id
        """
      Then query result ordered
        | id |
        | 1  |
        | 2  |
        | 3  |
        | 4  |
      Then checkpoint parquet file 00000000000000000001.checkpoint.parquet in location does not contain add sub-field stats_parsed
      Then checkpoint parquet file 00000000000000000001.checkpoint.parquet in location does not contain add sub-field partitionValues_parsed

  Rule: Checkpoint emits stats_parsed when writeStatsAsStruct is true

    Background:
      Given variable location for temporary directory delta_cp_stats_struct_unpart
      Given final statement
        """
        DROP TABLE IF EXISTS delta_cp_stats_struct_unpart_test
        """
      Given statement template
        """
        CREATE TABLE delta_cp_stats_struct_unpart_test (id INT)
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES (
          'delta.checkpointInterval' = '1',
          'delta.checkpoint.writeStatsAsStruct' = 'true'
        )
        """
      Given statement
        """
        INSERT INTO delta_cp_stats_struct_unpart_test VALUES (7), (42), (100)
        """
      Given statement
        """
        INSERT INTO delta_cp_stats_struct_unpart_test VALUES (200)
        """

    Scenario: stats_parsed struct column holds typed statistics
      When query
        """
        SELECT * FROM delta_cp_stats_struct_unpart_test ORDER BY id
        """
      Then query result ordered
        | id  |
        | 7   |
        | 42  |
        | 100 |
        | 200 |
      Then checkpoint parquet file 00000000000000000001.checkpoint.parquet in location contains add fields
        | path                     | value |
        | stats_parsed.numRecords  | 3     |
        | stats_parsed.minValues.id | 7     |
        | stats_parsed.maxValues.id | 100   |
      Then checkpoint parquet file 00000000000000000001.checkpoint.parquet in location does not contain add sub-field partitionValues_parsed

  Rule: Checkpoint emits partitionValues_parsed for partitioned struct-stats tables

    Background:
      Given variable location for temporary directory delta_cp_stats_struct_part
      Given final statement
        """
        DROP TABLE IF EXISTS delta_cp_stats_struct_part_test
        """
      Given statement template
        """
        CREATE TABLE delta_cp_stats_struct_part_test (id INT, year INT, region STRING)
        USING DELTA
        PARTITIONED BY (year, region)
        LOCATION {{ location.sql }}
        TBLPROPERTIES (
          'delta.checkpointInterval' = '1',
          'delta.checkpoint.writeStatsAsStruct' = 'true'
        )
        """
      Given statement
        """
        INSERT INTO delta_cp_stats_struct_part_test VALUES (1, 2024, 'us'), (2, 2024, 'us'), (3, 2024, 'us')
        """
      Given statement
        """
        INSERT INTO delta_cp_stats_struct_part_test VALUES (4, 2024, 'us')
        """

    Scenario: partitionValues_parsed carries typed partition values
      When query
        """
        SELECT id, year, region FROM delta_cp_stats_struct_part_test ORDER BY id
        """
      Then query result ordered
        | id | year | region |
        | 1  | 2024 | us     |
        | 2  | 2024 | us     |
        | 3  | 2024 | us     |
        | 4  | 2024 | us     |
      Then checkpoint parquet file 00000000000000000001.checkpoint.parquet in location contains add fields
        | path                          | value  |
        | stats_parsed.numRecords       | 3      |
        | stats_parsed.minValues.id     | 1      |
        | stats_parsed.maxValues.id     | 3      |
        | partitionValues_parsed.year   | 2024   |
        | partitionValues_parsed.region | "us"   |

  Rule: Column-mapped parsed checkpoint fields use physical names

    Background:
      Given variable location for temporary directory delta_cp_stats_cm_part
      Given final statement
        """
        DROP TABLE IF EXISTS delta_cp_stats_cm_part_test
        """
      Given statement template
        """
        CREATE TABLE delta_cp_stats_cm_part_test (id INT, data STRING, region STRING)
        USING DELTA
        PARTITIONED BY (region)
        LOCATION {{ location.sql }}
        TBLPROPERTIES (
          'delta.checkpointInterval' = '1',
          'delta.columnMapping.mode' = 'name'
        )
        """
      Given statement
        """
        INSERT INTO delta_cp_stats_cm_part_test VALUES (1, 'a', 'us'), (2, 'b', 'us')
        """
      Given statement
        """
        INSERT INTO delta_cp_stats_cm_part_test VALUES (3, 'c', 'us')
        """

    Scenario: stats_parsed and partitionValues_parsed are keyed by physical names
      When query
        """
        SELECT id, data, region FROM delta_cp_stats_cm_part_test ORDER BY id
        """
      Then query result ordered
        | id | data | region |
        | 1  | a    | us     |
        | 2  | b    | us     |
        | 3  | c    | us     |
      Then delta log add partitionValues in location uses physical name for column region
      Then checkpoint parquet file 00000000000000000001.checkpoint.parquet in location contains physical stats_parsed minValues for column id with value 1
      Then checkpoint parquet file 00000000000000000001.checkpoint.parquet in location contains physical stats_parsed maxValues for column id with value 2
      Then checkpoint parquet file 00000000000000000001.checkpoint.parquet in location contains physical partitionValues_parsed for column region with value "us"

  Rule: Checkpoint stats JSON is omitted when writeStatsAsJson is false

    Background:
      Given variable location for temporary directory delta_cp_stats_struct_only
      Given final statement
        """
        DROP TABLE IF EXISTS delta_cp_stats_struct_only_test
        """
      Given statement template
        """
        CREATE TABLE delta_cp_stats_struct_only_test (id INT)
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES (
          'delta.checkpointInterval' = '1',
          'delta.checkpoint.writeStatsAsStruct' = 'true',
          'delta.checkpoint.writeStatsAsJson' = 'false'
        )
        """
      Given statement
        """
        INSERT INTO delta_cp_stats_struct_only_test VALUES (5), (6), (7)
        """
      Given statement
        """
        INSERT INTO delta_cp_stats_struct_only_test VALUES (8)
        """

    Scenario: stats_parsed remains readable without the stats JSON sub-field
      When query
        """
        SELECT * FROM delta_cp_stats_struct_only_test WHERE id >= 6 ORDER BY id
        """
      Then query result ordered
        | id |
        | 6  |
        | 7  |
        | 8  |
      Then checkpoint parquet file 00000000000000000001.checkpoint.parquet in location contains add fields
        | path                     | value |
        | stats_parsed.numRecords  | 3     |
        | stats_parsed.minValues.id | 5     |
        | stats_parsed.maxValues.id | 7     |
      Then checkpoint parquet file 00000000000000000001.checkpoint.parquet in location does not contain add sub-field stats

  Rule: Metadata-as-data and snapshot-materialized read paths produce matching results

    Background:
      Given variable location for temporary directory delta_cp_stats_read_parity
      Given final statement
        """
        DROP TABLE IF EXISTS delta_cp_stats_read_parity_struct
        """
      Given final statement
        """
        DROP TABLE IF EXISTS delta_cp_stats_read_parity_json
        """
      Given statement template
        """
        CREATE TABLE delta_cp_stats_read_parity_struct (id INT)
        USING DELTA
        LOCATION {{ location.sql }}
        OPTIONS (metadataAsDataRead 'true')
        TBLPROPERTIES (
          'delta.checkpointInterval' = '1',
          'delta.checkpoint.writeStatsAsStruct' = 'true'
        )
        """
      Given statement
        """
        INSERT INTO delta_cp_stats_read_parity_struct VALUES (1), (5), (10), (50), (100)
        """
      Given statement template
        """
        CREATE TABLE delta_cp_stats_read_parity_json
        USING DELTA
        LOCATION {{ location.sql }}
        """

    Scenario: Pruning predicate returns equivalent rows on both read paths
      When query
        """
        SELECT id FROM delta_cp_stats_read_parity_struct WHERE id >= 10 ORDER BY id
        """
      Then query result ordered
        | id  |
        | 10  |
        | 50  |
        | 100 |
      When query
        """
        SELECT id FROM delta_cp_stats_read_parity_json WHERE id >= 10 ORDER BY id
        """
      Then query result ordered
        | id  |
        | 10  |
        | 50  |
        | 100 |

  Rule: Typed checkpoint statistics survive Delta type widening

    Scenario: SMALLINT checkpoint bounds are widened to the current INT schema
      Given variable location for temporary directory delta_cp_stats_type_widening
      Given final statement
        """
        DROP TABLE IF EXISTS delta_cp_stats_type_widening_test
        """
      Given statement template
        """
        CREATE TABLE delta_cp_stats_type_widening_test (id SMALLINT)
        USING DELTA
        LOCATION {{ location.sql }}
        OPTIONS (metadataAsDataRead 'true')
        TBLPROPERTIES (
          'delta.enableTypeWidening' = 'true',
          'delta.checkpointInterval' = '1',
          'delta.checkpoint.writeStatsAsStruct' = 'true',
          'delta.checkpoint.writeStatsAsJson' = 'false'
        )
        """
      Given statement
        """
        INSERT INTO delta_cp_stats_type_widening_test
        VALUES (CAST(1 AS SMALLINT)), (CAST(2 AS SMALLINT))
        """
      Given statement
        """
        ALTER TABLE delta_cp_stats_type_widening_test
        SET TBLPROPERTIES ('delta.checkpointInterval' = '100')
        """
      Given statement
        """
        ALTER TABLE delta_cp_stats_type_widening_test
        ALTER COLUMN id TYPE INT
        """
      Given statement
        """
        INSERT INTO delta_cp_stats_type_widening_test VALUES (40000)
        """
      Then checkpoint parquet file 00000000000000000001.checkpoint.parquet in location contains add fields
        | path                      | value |
        | stats_parsed.minValues.id | 1     |
        | stats_parsed.maxValues.id | 2     |
      When query
        """
        SELECT id
        FROM delta_cp_stats_type_widening_test
        WHERE id >= 2
        ORDER BY id
        """
      Then query result ordered
        | id    |
        | 2     |
        | 40000 |
      When query
        """
        SELECT MIN(id) AS min_id, MAX(id) AS max_id
        FROM delta_cp_stats_type_widening_test
        """
      Then query result
        | min_id | max_id |
        | 1      | 40000  |

  Rule: dataSkippingStatsColumns matches nested ASCII and Unicode paths case-insensitively and ignores non-matching paths

    Scenario: Nested ASCII and Unicode case-insensitive stats paths and prefix matching
      Given variable location for temporary directory delta_cp_stats_unicode_case
      Given final statement
        """
        DROP TABLE IF EXISTS delta_cp_stats_unicode_case_test
        """
      Given statement template
        """
        CREATE TABLE delta_cp_stats_unicode_case_test (
          `Parent` STRUCT<`Child`: BIGINT>,
          `Café` STRUCT<`Über`: BIGINT>,
          other BIGINT
        )
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES (
          'delta.dataSkippingStatsColumns' = 'parent.child,`café`.`über`',
          'delta.checkpointInterval' = '1',
          'delta.checkpoint.writeStatsAsStruct' = 'true',
          'delta.checkpoint.writeStatsAsJson' = 'false'
        )
        """
      Given statement
        """
        INSERT INTO delta_cp_stats_unicode_case_test VALUES
          (named_struct('Child', 10L), named_struct('Über', 100L), 1L),
          (named_struct('Child', 30L), named_struct('Über', NULL), 2L)
        """
      Then checkpoint parquet file 00000000000000000001.checkpoint.parquet in location contains add fields
        | path                                   | value |
        | stats_parsed.numRecords                | 2     |
        | stats_parsed.minValues.Parent.Child    | 10    |
        | stats_parsed.maxValues.Parent.Child    | 30    |
        | stats_parsed.nullCount.Parent.Child    | 0     |
        | stats_parsed.minValues['Café']['Über'] | 100   |
        | stats_parsed.maxValues['Café']['Über'] | 100   |
        | stats_parsed.nullCount['Café']['Über'] | 1     |
        | stats_parsed.minValues.other           | null  |
        | stats_parsed.nullCount.other           | null  |

    Scenario: Struct prefix matches nested leaves while too-long and empty paths collect no column stats
      Given variable location for temporary directory delta_cp_stats_prefix
      Given final statement
        """
        DROP TABLE IF EXISTS delta_cp_stats_prefix_test
        """
      Given statement template
        """
        CREATE TABLE delta_cp_stats_prefix_test (
          `Parent` STRUCT<`Child`: BIGINT>,
          other BIGINT
        )
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES (
          'delta.dataSkippingStatsColumns' = 'Parent',
          'delta.checkpointInterval' = '1',
          'delta.checkpoint.writeStatsAsStruct' = 'true',
          'delta.checkpoint.writeStatsAsJson' = 'false'
        )
        """
      Given statement
        """
        INSERT INTO delta_cp_stats_prefix_test VALUES
          (named_struct('Child', 5L), 1L),
          (named_struct('Child', 9L), 2L)
        """
      Then checkpoint parquet file 00000000000000000001.checkpoint.parquet in location contains add fields
        | path                                | value |
        | stats_parsed.minValues.Parent.Child | 5     |
        | stats_parsed.maxValues.Parent.Child | 9     |
        | stats_parsed.minValues.other        | null  |

    Scenario Outline: Too-long or empty dataSkippingStatsColumns collects no column stats
      Given variable location for temporary directory delta_cp_stats_nomatch_<case_id>
      Given final statement
        """
        DROP TABLE IF EXISTS delta_cp_stats_nomatch_<case_id>_test
        """
      Given statement template
        """
        CREATE TABLE delta_cp_stats_nomatch_<case_id>_test (
          `Parent` STRUCT<`Child`: BIGINT>
        )
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES (
          'delta.dataSkippingStatsColumns' = '<stats_cols>',
          'delta.checkpointInterval' = '1',
          'delta.checkpoint.writeStatsAsStruct' = 'true',
          'delta.checkpoint.writeStatsAsJson' = 'false'
        )
        """
      Given statement
        """
        INSERT INTO delta_cp_stats_nomatch_<case_id>_test VALUES (named_struct('Child', 7L))
        """
      Then checkpoint parquet file 00000000000000000001.checkpoint.parquet in location contains add fields
        | path                   | value |
        | stats_parsed.numRecords | 1    |
        | stats_parsed.minValues | null  |
        | stats_parsed.maxValues | null  |
        | stats_parsed.nullCount | null  |

      Examples:
        | case_id  | stats_cols        |
        | too_long | parent.child.leaf |
        | empty    |                   |

  Rule: Non-eligible Delta types emit nullCount without minValues or maxValues

    Scenario: ARRAY, MAP, and VARIANT columns emit only nullCount in checkpoint stats_parsed
      Given variable location for temporary directory delta_cp_stats_non_eligible
      Given final statement
        """
        DROP TABLE IF EXISTS delta_cp_stats_non_eligible_test
        """
      Given statement template
        """
        CREATE TABLE delta_cp_stats_non_eligible_test (
          arr ARRAY<BIGINT>,
          mp MAP<STRING, BIGINT>,
          var VARIANT
        )
        USING DELTA
        LOCATION {{ location.sql }}
        TBLPROPERTIES (
          'delta.dataSkippingStatsColumns' = 'arr,mp,var,missing',
          'delta.checkpointInterval' = '1',
          'delta.checkpoint.writeStatsAsStruct' = 'true',
          'delta.checkpoint.writeStatsAsJson' = 'false'
        )
        """
      Given statement
        """
        INSERT INTO delta_cp_stats_non_eligible_test
        VALUES
          (array(1L, 2L), map('a', 1L), parse_json('{"k":1}')),
          (CAST(NULL AS ARRAY<BIGINT>), CAST(NULL AS MAP<STRING, BIGINT>), CAST(NULL AS VARIANT))
        """
      Then checkpoint parquet file 00000000000000000001.checkpoint.parquet in location contains add fields
        | path                        | value |
        | stats_parsed.numRecords     | 2     |
        | stats_parsed.minValues      | null  |
        | stats_parsed.maxValues      | null  |
        | stats_parsed.nullCount.arr  | 1     |
        | stats_parsed.nullCount.mp   | 1     |
        | stats_parsed.nullCount.var  | 1     |
        | stats_parsed.nullCount.missing | null |
