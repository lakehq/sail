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

  Rule: Binary data columns omit minValues and maxValues while preserving nullCount and exact filtering

    Scenario: Top-level and nested struct BINARY columns omit value bounds across struct-only checkpoints
      Given variable location for temporary directory delta_cp_stats_binary_bounds
      Given final statement
        """
        DROP TABLE IF EXISTS delta_cp_stats_binary_bounds_struct
        """
      Given final statement
        """
        DROP TABLE IF EXISTS delta_cp_stats_binary_bounds_meta
        """
      Given statement template
        """
        CREATE TABLE delta_cp_stats_binary_bounds_struct (
          id INT,
          bin BINARY,
          nested STRUCT<a: INT, b: BINARY>
        )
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
        INSERT INTO delta_cp_stats_binary_bounds_struct VALUES
          (1, X'0102', named_struct('a', 10, 'b', X'AABB')),
          (2, CAST(NULL AS BINARY), named_struct('a', 20, 'b', X'CCDD'))
        """
      Given statement
        """
        INSERT INTO delta_cp_stats_binary_bounds_struct VALUES
          (3, X'FFFF', named_struct('a', 30, 'b', CAST(NULL AS BINARY)))
        """
      Given statement template
        """
        CREATE TABLE delta_cp_stats_binary_bounds_meta
        USING DELTA
        LOCATION {{ location.sql }}
        OPTIONS (metadataAsDataRead 'true')
        """
      Then checkpoint parquet file 00000000000000000001.checkpoint.parquet in location contains add fields
        | path                              | value |
        | stats_parsed.numRecords           | 2     |
        | stats_parsed.minValues.id         | 1     |
        | stats_parsed.maxValues.id         | 2     |
        | stats_parsed.minValues.bin        | null  |
        | stats_parsed.maxValues.bin        | null  |
        | stats_parsed.nullCount.bin        | 1     |
        | stats_parsed.minValues.nested.a   | 10    |
        | stats_parsed.maxValues.nested.a   | 20    |
        | stats_parsed.minValues.nested.b   | null  |
        | stats_parsed.maxValues.nested.b   | null  |
        | stats_parsed.nullCount.nested.b   | 0     |
      When query
        """
        SELECT id, hex(bin) AS hbin, nested.a AS na, COALESCE(hex(nested.b), 'NULL_HEX') AS nb
        FROM delta_cp_stats_binary_bounds_struct
        WHERE bin IS NOT NULL
        ORDER BY id
        """
      Then query result ordered
        | id | hbin | na | nb       |
        | 1  | 0102 | 10 | AABB     |
        | 3  | FFFF | 30 | NULL_HEX |
      When query
        """
        SELECT id, hex(bin) AS hbin
        FROM delta_cp_stats_binary_bounds_struct
        WHERE bin > X'0102'
        ORDER BY id
        """
      Then query result ordered
        | id | hbin |
        | 3  | FFFF |
      When query
        """
        SELECT id
        FROM delta_cp_stats_binary_bounds_meta
        WHERE bin IS NULL
        ORDER BY id
        """
      Then query result ordered
        | id |
        | 2  |
      When query
        """
        SELECT id, hex(nested.b) AS nb
        FROM delta_cp_stats_binary_bounds_struct
        WHERE nested = named_struct('a', 10, 'b', X'AABB')
        ORDER BY id
        """
      Then query result ordered
        | id | nb   |
        | 1  | AABB |
      When query
        """
        SELECT COUNT(*) AS total_rows, COUNT(bin) AS non_null_bin
        FROM delta_cp_stats_binary_bounds_meta
        """
      Then query result
        | total_rows | non_null_bin |
        | 3          | 2            |
      Given statement
        """
        INSERT INTO delta_cp_stats_binary_bounds_struct VALUES
          (4, X'0080FF', named_struct('a', 40, 'b', X'0080FF'))
        """
      When query
        """
        SELECT hex(MIN(bin)) AS min_hex, hex(MAX(bin)) AS max_hex
        FROM delta_cp_stats_binary_bounds_struct
        """
      Then query result
        | min_hex | max_hex |
        | 0080FF  | FFFF    |
      When query
        """
        SELECT hex(MIN(bin)) AS min_hex, hex(MAX(bin)) AS max_hex
        FROM delta_cp_stats_binary_bounds_meta
        """
      Then query result
        | min_hex | max_hex |
        | 0080FF  | FFFF    |

    Scenario: External commit JSON string bounds on BINARY columns do not falsely prune binary or struct predicates
      Given variable location for temporary directory delta_ext_binary_json_stats
      Given final statement
        """
        DROP TABLE IF EXISTS delta_ext_binary_json_default
        """
      Given final statement
        """
        DROP TABLE IF EXISTS delta_ext_binary_json_meta
        """
      Given statement template
        """
        CREATE TABLE delta_ext_binary_json_default (
          id INT,
          bin BINARY,
          nested STRUCT<a: INT, b: BINARY>
        )
        USING DELTA
        LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_ext_binary_json_default VALUES
          (1, X'0080FF', named_struct('a', 10, 'b', X'AABB'))
        """
      Given delta log commit 1 in location add stats JSON is replaced with
        """
        {"numRecords":1,"minValues":{"id":1,"bin":"0080ff","nested":{"b":"zzz","a":10}},"maxValues":{"id":1,"bin":"0080ff","nested":{"b":"zzz","a":10}},"nullCount":{"id":0,"bin":0,"nested":{"a":0,"b":0}}}
        """
      Given statement template
        """
        CREATE TABLE delta_ext_binary_json_meta
        USING DELTA
        LOCATION {{ location.sql }}
        OPTIONS (metadataAsDataRead 'true')
        """
      When query
        """
        SELECT id, hex(bin) AS hbin
        FROM delta_ext_binary_json_default
        WHERE bin = X'0080FF' AND nested = named_struct('a', 10, 'b', X'AABB')
        """
      Then query result ordered
        | id | hbin   |
        | 1  | 0080FF |
      When query
        """
        SELECT id, hex(bin) AS hbin
        FROM delta_ext_binary_json_meta
        WHERE bin = X'0080FF' AND nested = named_struct('a', 10, 'b', X'AABB')
        """
      Then query result ordered
        | id | hbin   |
        | 1  | 0080FF |

  Rule: Floating-point NaN, Infinity, -Infinity, and -0.0 bounds survive checkpoints, pruning, and metadata aggregates

    Scenario: Mixed finite and NaN files, non-finite extremes, -0.0, and all-null float files return exact results on both read paths
      Given variable location for temporary directory delta_cp_stats_floats
      Given final statement
        """
        DROP TABLE IF EXISTS delta_cp_stats_floats_default
        """
      Given final statement
        """
        DROP TABLE IF EXISTS delta_cp_stats_floats_meta
        """
      Given statement template
        """
        CREATE TABLE delta_cp_stats_floats_default (
          id INT,
          d DOUBLE,
          f FLOAT
        )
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
        INSERT INTO delta_cp_stats_floats_default VALUES
          (1, CAST(1.0 AS DOUBLE), CAST(1.0 AS FLOAT)),
          (2, CAST(2.0 AS DOUBLE), CAST(2.0 AS FLOAT)),
          (3, CAST('NaN' AS DOUBLE), CAST('NaN' AS FLOAT))
        """
      Given statement
        """
        INSERT INTO delta_cp_stats_floats_default VALUES
          (4, CAST('-Infinity' AS DOUBLE), CAST('-Infinity' AS FLOAT)),
          (5, CAST('-0.0' AS DOUBLE), CAST('-0.0' AS FLOAT)),
          (6, CAST('Infinity' AS DOUBLE), CAST('Infinity' AS FLOAT))
        """
      Given statement
        """
        INSERT INTO delta_cp_stats_floats_default VALUES
          (7, CAST(NULL AS DOUBLE), CAST(NULL AS FLOAT))
        """
      Given statement
        """
        INSERT INTO delta_cp_stats_floats_default VALUES
          (8, CAST(10.0 AS DOUBLE), CAST(10.0 AS FLOAT)),
          (9, CAST(20.0 AS DOUBLE), CAST(20.0 AS FLOAT))
        """
      Given statement template
        """
        CREATE TABLE delta_cp_stats_floats_meta
        USING DELTA
        LOCATION {{ location.sql }}
        OPTIONS (metadataAsDataRead 'true')
        """
      Then checkpoint parquet file 00000000000000000001.checkpoint.parquet in location contains add fields
        | path                      | value |
        | stats_parsed.numRecords   | 3     |
        | stats_parsed.minValues.d  | 1.0   |
        | stats_parsed.nullCount.d  | 0     |
      Then delta log commit 1 in location add stats raw JSON contains "NaN"
      Then delta log commit 1 in location add stats raw JSON does not contain "nan"
      Then delta log commit 2 in location add stats raw JSON contains "Infinity"
      Then delta log commit 2 in location add stats raw JSON contains "-Infinity"
      Then delta log commit 2 in location add stats raw JSON does not contain "inf"
      When query
        """
        SELECT
          id,
          CASE
            WHEN isnan(d) THEN 'NaN'
            WHEN d = CAST('Infinity' AS DOUBLE) THEN 'Infinity'
            WHEN d = CAST('-Infinity' AS DOUBLE) THEN '-Infinity'
            ELSE CAST(d AS STRING)
          END AS ds
        FROM delta_cp_stats_floats_default
        WHERE d > CAST(100.0 AS DOUBLE)
        ORDER BY id
        """
      Then query result ordered
        | id | ds       |
        | 3  | NaN      |
        | 6  | Infinity |
      When query
        """
        SELECT
          id,
          CASE
            WHEN isnan(d) THEN 'NaN'
            WHEN d = CAST('Infinity' AS DOUBLE) THEN 'Infinity'
            WHEN d = CAST('-Infinity' AS DOUBLE) THEN '-Infinity'
            ELSE CAST(d AS STRING)
          END AS ds
        FROM delta_cp_stats_floats_meta
        WHERE d > CAST(100.0 AS DOUBLE)
        ORDER BY id
        """
      Then query result ordered
        | id | ds       |
        | 3  | NaN      |
        | 6  | Infinity |
      When query
        """
        SELECT id
        FROM delta_cp_stats_floats_default
        WHERE d = CAST('NaN' AS DOUBLE)
        ORDER BY id
        """
      Then query result ordered
        | id |
        | 3  |
      When query
        """
        SELECT id
        FROM delta_cp_stats_floats_meta
        WHERE f = CAST('NaN' AS FLOAT)
        ORDER BY id
        """
      Then query result ordered
        | id |
        | 3  |
      When query
        """
        SELECT id
        FROM delta_cp_stats_floats_default
        WHERE d = CAST(0.0 AS DOUBLE)
        ORDER BY id
        """
      Then query result ordered
        | id |
        | 5  |
      When query
        """
        SELECT id
        FROM delta_cp_stats_floats_meta
        WHERE d = CAST('-0.0' AS DOUBLE)
        ORDER BY id
        """
      Then query result ordered
        | id |
        | 5  |
      When query
        """
        SELECT id
        FROM delta_cp_stats_floats_meta
        WHERE d = CAST('-Infinity' AS DOUBLE)
        ORDER BY id
        """
      Then query result ordered
        | id |
        | 4  |
      When query
        """
        SELECT
          CASE
            WHEN MIN(d) = CAST('-Infinity' AS DOUBLE) THEN '-Infinity'
            ELSE CAST(MIN(d) AS STRING)
          END AS min_d,
          CASE
            WHEN isnan(MAX(d)) THEN 'NaN'
            ELSE CAST(MAX(d) AS STRING)
          END AS max_d,
          COUNT(d) AS cnt_d
        FROM delta_cp_stats_floats_default
        """
      Then query result
        | min_d     | max_d | cnt_d |
        | -Infinity | NaN   | 8     |

    Scenario: All-null float files omit minValues and maxValues without fabricating NaN
      Given variable location for temporary directory delta_cp_stats_all_null_floats
      Given final statement
        """
        DROP TABLE IF EXISTS delta_cp_stats_all_null_floats_test
        """
      Given statement template
        """
        CREATE TABLE delta_cp_stats_all_null_floats_test (
          id INT,
          d DOUBLE
        )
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
        INSERT INTO delta_cp_stats_all_null_floats_test VALUES
          (1, CAST(NULL AS DOUBLE)),
          (2, CAST(NULL AS DOUBLE))
        """
      Then checkpoint parquet file 00000000000000000001.checkpoint.parquet in location contains add fields
        | path                     | value |
        | stats_parsed.numRecords  | 2     |
        | stats_parsed.minValues.d | null  |
        | stats_parsed.maxValues.d | null  |
        | stats_parsed.nullCount.d | 2     |
      When query
        """
        SELECT MIN(d) AS min_d, MAX(d) AS max_d, COUNT(d) AS cnt_d
        FROM delta_cp_stats_all_null_floats_test
        """
      Then query result
        | min_d | max_d | cnt_d |
        | NULL  | NULL  | 0     |

    Scenario: Signed -0.0 preserves negative zero sign on MIN and MAX while composite STRUCT bounds never falsely prune NULL children or fabricate extrema
      Given variable loc_neg_zero for temporary directory delta_neg_zero_extrema
      Given variable loc_struct_null for temporary directory delta_struct_null_child_prune
      Given variable loc_struct_extrema for temporary directory delta_struct_extrema
      Given variable loc_all_nan for temporary directory delta_all_nan_and_part
      Given variable loc_nan_part for temporary directory delta_neg_nan_partition
      Given final statement
        """
        DROP TABLE IF EXISTS delta_neg_zero_default
        """
      Given final statement
        """
        DROP TABLE IF EXISTS delta_neg_zero_meta
        """
      Given final statement
        """
        DROP TABLE IF EXISTS delta_struct_null_child_tbl
        """
      Given final statement
        """
        DROP TABLE IF EXISTS delta_struct_extrema_tbl
        """
      Given final statement
        """
        DROP TABLE IF EXISTS delta_all_nan_struct_tbl
        """
      Given final statement
        """
        DROP TABLE IF EXISTS delta_neg_nan_part_default
        """
      Given final statement
        """
        DROP TABLE IF EXISTS delta_neg_nan_part_meta
        """
      Given statement template
        """
        CREATE TABLE delta_neg_zero_default (d DOUBLE, f FLOAT)
        USING DELTA
        LOCATION {{ loc_neg_zero.sql }}
        """
      Given statement
        """
        INSERT INTO delta_neg_zero_default VALUES (CAST('-0.0' AS DOUBLE), CAST('-0.0' AS FLOAT))
        """
      Given statement template
        """
        CREATE TABLE delta_neg_zero_meta
        USING DELTA
        LOCATION {{ loc_neg_zero.sql }}
        OPTIONS (metadataAsDataRead 'true')
        """
      When query
        """
        SELECT
          CASE WHEN 1.0D / MIN(d) = CAST('-Infinity' AS DOUBLE) THEN '-Infinity' ELSE 'WRONG' END AS inv_min_d,
          CASE WHEN 1.0D / MAX(d) = CAST('-Infinity' AS DOUBLE) THEN '-Infinity' ELSE 'WRONG' END AS inv_max_d
        FROM delta_neg_zero_default
        """
      Then query result
        | inv_min_d | inv_max_d |
        | -Infinity | -Infinity |
      When query
        """
        SELECT
          CASE WHEN 1.0D / MIN(d) = CAST('-Infinity' AS DOUBLE) THEN '-Infinity' ELSE 'WRONG' END AS inv_min_d,
          CASE WHEN 1.0D / MAX(d) = CAST('-Infinity' AS DOUBLE) THEN '-Infinity' ELSE 'WRONG' END AS inv_max_d
        FROM delta_neg_zero_meta
        """
      Then query result
        | inv_min_d | inv_max_d |
        | -Infinity | -Infinity |
      Given statement template
        """
        CREATE TABLE delta_struct_null_child_tbl (id INT, s STRUCT<a: INT, b: INT>)
        USING DELTA
        LOCATION {{ loc_struct_null.sql }}
        """
      Given statement
        """
        INSERT INTO delta_struct_null_child_tbl VALUES
          (1, named_struct('a', 1, 'b', CAST(NULL AS INT))),
          (2, named_struct('a', 2, 'b', 50))
        """
      When query
        """
        SELECT id FROM delta_struct_null_child_tbl
        WHERE s < named_struct('a', 1, 'b', 10)
        ORDER BY id
        """
      Then query result ordered
        | id |
        | 1  |
      When query
        """
        SELECT id FROM delta_struct_null_child_tbl
        WHERE s <=> named_struct('a', 1, 'b', CAST(NULL AS INT))
        ORDER BY id
        """
      Then query result ordered
        | id |
        | 1  |
      Given statement template
        """
        CREATE TABLE delta_struct_extrema_tbl (s STRUCT<a: INT, b: INT>)
        USING DELTA
        LOCATION {{ loc_struct_extrema.sql }}
        """
      Given statement
        """
        INSERT INTO delta_struct_extrema_tbl VALUES
          (named_struct('a', 1, 'b', 100)),
          (named_struct('a', 2, 'b', 1))
        """
      When query
        """
        SELECT MIN(s).a AS min_a, MIN(s).b AS min_b, MAX(s).a AS max_a, MAX(s).b AS max_b
        FROM delta_struct_extrema_tbl
        """
      Then query result
        | min_a | min_b | max_a | max_b |
        | 1     | 100   | 2     | 1     |
      Given statement template
        """
        CREATE TABLE delta_all_nan_struct_tbl (id INT, d DOUBLE, ns STRUCT<d: DOUBLE>)
        USING DELTA
        LOCATION {{ loc_all_nan.sql }}
        """
      Given statement
        """
        INSERT INTO delta_all_nan_struct_tbl VALUES
          (10, CAST('NaN' AS DOUBLE), named_struct('d', CAST('NaN' AS DOUBLE)))
        """
      When query
        """
        SELECT id FROM delta_all_nan_struct_tbl WHERE d < 5.0D
        """
      Then query result ordered
        | id |
      When query
        """
        SELECT id FROM delta_all_nan_struct_tbl
        WHERE d = CAST('NaN' AS DOUBLE) AND ns.d = CAST('NaN' AS DOUBLE)
        """
      Then query result ordered
        | id |
        | 10 |
      Given statement template
        """
        CREATE TABLE delta_neg_nan_part_default (id INT, p DOUBLE)
        USING DELTA
        PARTITIONED BY (p)
        LOCATION {{ loc_nan_part.sql }}
        """
      Given statement
        """
        INSERT INTO delta_neg_nan_part_default VALUES
          (1, CAST('NaN' AS DOUBLE)),
          (2, 1.5D)
        """
      Given statement template
        """
        CREATE TABLE delta_neg_nan_part_meta
        USING DELTA
        LOCATION {{ loc_nan_part.sql }}
        OPTIONS (metadataAsDataRead 'true')
        """
      When query
        """
        SELECT id FROM delta_neg_nan_part_default WHERE p = -CAST('NaN' AS DOUBLE)
        """
      Then query result ordered
        | id |
        | 1  |
      When query
        """
        SELECT id FROM delta_neg_nan_part_meta WHERE p = -CAST('NaN' AS DOUBLE)
        """
      Then query result ordered
        | id |
        | 1  |

  Rule: Special-character partition column names and empty-string partition values round-trip cleanly

    Scenario: Special characters in partition column names and empty, null, and default-marker values remain distinct
      Given variable location for temporary directory delta_cp_stats_part_escape
      Given final statement
        """
        DROP TABLE IF EXISTS delta_cp_stats_part_escape_test
        """
      Given statement template
        """
        CREATE TABLE delta_cp_stats_part_escape_test (
          id INT,
          `p#1/2:3` STRING
        )
        USING DELTA
        PARTITIONED BY (`p#1/2:3`)
        LOCATION {{ location.sql }}
        TBLPROPERTIES (
          'delta.checkpointInterval' = '1',
          'delta.checkpoint.writeStatsAsStruct' = 'true'
        )
        """
      Given statement
        """
        INSERT INTO delta_cp_stats_part_escape_test VALUES
          (1, ''),
          (2, CAST(NULL AS STRING)),
          (3, '__HIVE_DEFAULT_PARTITION__'),
          (4, 'a/b=c%20#1')
        """
      When query
        """
        SELECT id, CONCAT('[', COALESCE(`p#1/2:3`, '<NULL>'), ']') AS p_display
        FROM delta_cp_stats_part_escape_test
        ORDER BY id
        """
      Then query result ordered
        | id | p_display                    |
        | 1  | [<NULL>]                     |
        | 2  | [<NULL>]                     |
        | 3  | [__HIVE_DEFAULT_PARTITION__] |
        | 4  | [a/b=c%20#1]                 |
      When query
        """
        SELECT id
        FROM delta_cp_stats_part_escape_test
        WHERE `p#1/2:3` = ''
        ORDER BY id
        """
      Then query result ordered
        | id |
      When query
        """
        SELECT id
        FROM delta_cp_stats_part_escape_test
        WHERE `p#1/2:3` IS NULL
        ORDER BY id
        """
      Then query result ordered
        | id |
        | 1  |
        | 2  |
      When query
        """
        SELECT id
        FROM delta_cp_stats_part_escape_test
        WHERE `p#1/2:3` = '__HIVE_DEFAULT_PARTITION__'
        ORDER BY id
        """
      Then query result ordered
        | id |
        | 3  |
      When query
        """
        SELECT id
        FROM delta_cp_stats_part_escape_test
        WHERE `p#1/2:3` = 'a/b=c%20#1'
        ORDER BY id
        """
      Then query result ordered
        | id |
        | 4  |

    Scenario: Double-slash and trailing-percent partition column names round-trip without empty-segment path errors
      Given variable location for temporary directory delta_cp_stats_double_slash_part
      Given final statement
        """
        DROP TABLE IF EXISTS delta_cp_stats_double_slash_part_tbl
        """
      Given statement template
        """
        CREATE TABLE delta_cp_stats_double_slash_part_tbl (
          id INT,
          `a//b` STRING,
          `tax%` INT
        )
        USING DELTA
        PARTITIONED BY (`a//b`, `tax%`)
        LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO delta_cp_stats_double_slash_part_tbl VALUES
          (1, 'north', 10),
          (2, 'south//east', 25)
        """
      When query
        """
        SELECT id, `a//b` AS ab, `tax%` AS tax
        FROM delta_cp_stats_double_slash_part_tbl
        WHERE `tax%` = 25
        """
      Then query result ordered
        | id | ab          | tax |
        | 2  | south//east | 25  |
