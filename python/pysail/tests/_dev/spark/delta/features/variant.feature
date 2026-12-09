# SPDX-License-Identifier: Apache-2.0

@spark-4
Feature: Delta Lake Variant support

  Scenario: Variant columns cannot be partition columns
    Given variable location for temporary directory delta_variant_partition
    Given final statement
      """
      DROP TABLE IF EXISTS delta_variant_partition_table
      """
    When query template
      """
      CREATE TABLE delta_variant_partition_table (
        id INT,
        Payload VARIANT
      )
      USING DELTA
      LOCATION {{ location.sql }}
      PARTITIONED BY (payload)
      """
    Then query error (?s).*VARIANT column `Payload` cannot be used as a partition column.*

  Scenario: Write and read a Variant column
    Given variable location for temporary directory delta_variant
    Given final statement
      """
      DROP TABLE IF EXISTS delta_variant_table
      """
    Given statement template
      """
      CREATE TABLE delta_variant_table (
        id INT,
        payload VARIANT
      )
      USING DELTA
      LOCATION {{ location.sql }}
      """
    Given statement
      """
      INSERT INTO delta_variant_table
      SELECT 1, parse_json('{"a":1,"b":"delta"}')
      """
    Then delta log first commit protocol and metadata contains
      | path                                 | value           |
      | protocol.minReaderVersion            | 3               |
      | protocol.minWriterVersion            | 7               |
      | protocol.readerFeatures              | ["variantType"] |
      | protocol.writerFeatures              | ["variantType", "appendOnly", "invariants"] |
      | metaData.schemaString.fields[1].type | "variant"       |
    When query
      """
      SELECT
        id,
        variant_get(payload, '$.a', 'int') AS a,
        variant_get(payload, '$.b', 'string') AS b,
        to_json(payload) AS payload_json
      FROM delta_variant_table
      ORDER BY id
      """
    Then query result ordered
      | id | a | b     | payload_json        |
      | 1  | 1 | delta | {"a":1,"b":"delta"} |

  Scenario: Write and read a Variant column with preview VariantType feature
    Given variable location for temporary directory delta_variant_preview
    Given final statement
      """
      DROP TABLE IF EXISTS delta_variant_preview_table
      """
    Given statement template
      """
      CREATE TABLE delta_variant_preview_table (
        id INT,
        payload VARIANT
      )
      USING DELTA
      LOCATION {{ location.sql }}
      TBLPROPERTIES ('delta.feature.variantType-preview' = 'supported')
      """
    Given statement
      """
      INSERT INTO delta_variant_preview_table
      SELECT 1, parse_json('{"a":1,"b":"preview"}')
      """
    Then delta log first commit protocol and metadata contains
      | path                                 | value           |
      | protocol.minReaderVersion            | 3               |
      | protocol.minWriterVersion            | 7               |
      | protocol.readerFeatures              | ["variantType-preview"] |
      | protocol.writerFeatures              | ["variantType-preview", "appendOnly", "invariants"] |
      | metaData.schemaString.fields[1].type | "variant"       |
    When query
      """
      SELECT
        id,
        variant_get(payload, '$.a', 'int') AS a,
        variant_get(payload, '$.b', 'string') AS b
      FROM delta_variant_preview_table
      ORDER BY id
      """
    Then query result ordered
      | id | a | b       |
      | 1  | 1 | preview |

  Scenario: Create table with VariantShredding table property
    Given variable location for temporary directory delta_variant_shredding_protocol
    Given final statement
      """
      DROP TABLE IF EXISTS delta_variant_shredding_protocol
      """
    Given statement template
      """
      CREATE TABLE delta_variant_shredding_protocol (
        id INT,
        payload VARIANT
      )
      USING DELTA
      LOCATION {{ location.sql }}
      TBLPROPERTIES ('delta.enableVariantShredding' = 'true')
      """
    Given statement
      """
      INSERT INTO delta_variant_shredding_protocol
      SELECT 1, parse_json('{"a":1}')
      """
    Then delta log first commit protocol and metadata contains
      | path                                  | value           |
      | protocol.minReaderVersion             | 3               |
      | protocol.minWriterVersion             | 7               |
      | protocol.readerFeatures               | ["variantType", "variantShredding-preview"] |
      | protocol.writerFeatures               | ["variantType", "variantShredding-preview", "appendOnly", "invariants"] |
      | metaData.configuration['delta.enableVariantShredding'] | "true" |
      | metaData.schemaString.fields[1].type  | "variant"       |
    When query
      """
      SELECT
        id,
        variant_get(payload, '$.a', 'int') AS a,
        to_json(payload) AS payload_json
      FROM delta_variant_shredding_protocol
      ORDER BY id
      """
    Then query result ordered
      | id | a | payload_json |
      | 1  | 1 | {"a":1}      |

  Scenario: VariantShredding write round trips
    Given variable location for temporary directory delta_variant_shredding_roundtrip
    Given final statement
      """
      DROP TABLE IF EXISTS delta_variant_shredding_roundtrip
      """
    Given statement template
      """
      CREATE TABLE delta_variant_shredding_roundtrip (
        id INT,
        payload VARIANT
      )
      USING DELTA
      LOCATION {{ location.sql }}
      TBLPROPERTIES ('delta.enableVariantShredding' = 'true')
      """
    Given statement
      """
      INSERT INTO delta_variant_shredding_roundtrip
      SELECT * FROM VALUES
        (1, parse_json('{"a":1,"b":"delta"}')),
        (2, parse_json('{"a":2,"b":"lake"}'))
      """
    Then delta log first commit protocol and metadata matches snapshot
    When query
      """
      SELECT
        id,
        variant_get(payload, '$.a', 'int') AS a,
        variant_get(payload, '$.b', 'string') AS b
      FROM delta_variant_shredding_roundtrip
      ORDER BY id
      """
    Then query result ordered
      | id | a | b     |
      | 1  | 1 | delta |
      | 2  | 2 | lake  |

  Scenario: VariantShredding write round trips on metadata-as-data path
    Given variable location for temporary directory delta_variant_shredding_metadata_read
    Given final statement
      """
      DROP TABLE IF EXISTS delta_variant_shredding_metadata_read
      """
    Given statement template
      """
      CREATE TABLE delta_variant_shredding_metadata_read (
        id INT,
        payload VARIANT
      )
      USING DELTA
      LOCATION {{ location.sql }}
      OPTIONS (metadataAsDataRead 'true')
      TBLPROPERTIES ('delta.enableVariantShredding' = 'true')
      """
    Given statement
      """
      INSERT INTO delta_variant_shredding_metadata_read
      SELECT * FROM VALUES
        (1, parse_json('{"a":1,"b":"metadata"}')),
        (2, parse_json('{"a":2,"b":"path"}'))
      """
    When query
      """
      SELECT
        id,
        variant_get(payload, '$.a', 'int') AS a,
        variant_get(payload, '$.b', 'string') AS b
      FROM delta_variant_shredding_metadata_read
      ORDER BY id
      """
    Then query result ordered
      | id | a | b        |
      | 1  | 1 | metadata |
      | 2  | 2 | path     |

  Scenario: Create non-Variant table with VariantShredding table property
    Given variable location for temporary directory delta_variant_shredding_no_variant
    Given final statement
      """
      DROP TABLE IF EXISTS delta_variant_shredding_no_variant
      """
    Given statement template
      """
      CREATE TABLE delta_variant_shredding_no_variant (
        id INT
      )
      USING DELTA
      LOCATION {{ location.sql }}
      TBLPROPERTIES ('delta.enableVariantShredding' = 'true')
      """
    Given statement
      """
      INSERT INTO delta_variant_shredding_no_variant
      SELECT 1
      """
    Then delta log first commit protocol and metadata contains
      | path                                  | value           |
      | protocol.minReaderVersion             | 3               |
      | protocol.minWriterVersion             | 7               |
      | protocol.readerFeatures               | ["variantShredding-preview"] |
      | protocol.writerFeatures               | ["variantShredding-preview", "appendOnly", "invariants"] |
      | metaData.configuration['delta.enableVariantShredding'] | "true" |
      | metaData.schemaString.fields[0].type  | "integer"       |
    When query
      """
      SELECT id
      FROM delta_variant_shredding_no_variant
      ORDER BY id
      """
    Then query result ordered
      | id |
      | 1  |

  Scenario: Write and read a table with stable VariantShredding feature
    Given variable location for temporary directory delta_variant_shredding_stable
    Given final statement
      """
      DROP TABLE IF EXISTS delta_variant_shredding_stable
      """
    Given statement template
      """
      CREATE TABLE delta_variant_shredding_stable (
        id INT,
        payload VARIANT
      )
      USING DELTA
      LOCATION {{ location.sql }}
      TBLPROPERTIES ('delta.feature.variantShredding' = 'supported')
      """
    Given statement
      """
      INSERT INTO delta_variant_shredding_stable
      SELECT * FROM VALUES
        (1, parse_json('{"a":1,"b":"stable"}')),
        (2, parse_json('{"a":2,"b":"feature"}'))
      """
    Then delta log first commit protocol and metadata contains
      | path                                 | value           |
      | protocol.minReaderVersion            | 3               |
      | protocol.minWriterVersion            | 7               |
      | protocol.readerFeatures              | ["variantType", "variantShredding"] |
      | protocol.writerFeatures              | ["variantType", "variantShredding", "appendOnly", "invariants"] |
      | metaData.schemaString.fields[1].type | "variant"       |
    When query
      """
      SELECT
        id,
        variant_get(payload, '$.a', 'int') AS a,
        variant_get(payload, '$.b', 'string') AS b
      FROM delta_variant_shredding_stable
      ORDER BY id
      """
    Then query result ordered
      | id | a | b       |
      | 1  | 1 | stable  |
      | 2  | 2 | feature |

  Scenario: Create non-Variant table with stable VariantShredding feature
    Given variable location for temporary directory delta_variant_shredding_stable_no_variant
    Given final statement
      """
      DROP TABLE IF EXISTS delta_variant_shredding_stable_no_variant
      """
    Given statement template
      """
      CREATE TABLE delta_variant_shredding_stable_no_variant (
        id INT
      )
      USING DELTA
      LOCATION {{ location.sql }}
      TBLPROPERTIES ('delta.feature.variantShredding' = 'supported')
      """
    Given statement
      """
      INSERT INTO delta_variant_shredding_stable_no_variant
      SELECT 1
      """
    Then delta log first commit protocol and metadata contains
      | path                                 | value           |
      | protocol.minReaderVersion            | 3               |
      | protocol.minWriterVersion            | 7               |
      | protocol.readerFeatures              | ["variantType", "variantShredding"] |
      | protocol.writerFeatures              | ["variantType", "variantShredding", "appendOnly", "invariants"] |
      | metaData.schemaString.fields[0].type | "integer"       |
    When query
      """
      SELECT id
      FROM delta_variant_shredding_stable_no_variant
      ORDER BY id
      """
    Then query result ordered
      | id |
      | 1  |

  Scenario: ALTER TABLE adds stable VariantType dependency for stable VariantShredding
    Given variable location for temporary directory delta_variant_shredding_stable_alter
    Given final statement
      """
      DROP TABLE IF EXISTS delta_variant_shredding_stable_alter
      """
    Given statement template
      """
      CREATE TABLE delta_variant_shredding_stable_alter (
        id INT
      )
      USING DELTA
      LOCATION {{ location.sql }}
      """
    Given statement
      """
      ALTER TABLE delta_variant_shredding_stable_alter
      SET TBLPROPERTIES ('delta.feature.variantShredding' = 'supported')
      """
    Then delta log latest effective protocol and metadata contains
      | path                    | value                                                           |
      | protocol.readerFeatures | ["variantType", "variantShredding"]                              |
      | protocol.writerFeatures | ["appendOnly", "invariants", "variantType", "variantShredding"] |

  Scenario: Variant columns do not collide with user sibling METADATA/VALUE columns and support ADD COLUMN
    Given variable location for temporary directory delta_variant_atomic_ddl
    Given final statement
      """
      DROP TABLE IF EXISTS delta_variant_atomic_ddl
      """
    Given statement template
      """
      CREATE TABLE delta_variant_atomic_ddl (
        id INT,
        `METADATA` STRING,
        `VALUE` STRING,
        v VARIANT
      )
      USING DELTA
      LOCATION {{ location.sql }}
      TBLPROPERTIES ('delta.columnMapping.mode' = 'name')
      """
    Given statement
      """
      ALTER TABLE delta_variant_atomic_ddl ADD COLUMN extra_v VARIANT
      """
    Given statement
      """
      ALTER TABLE delta_variant_atomic_ddl ADD COLUMN nested_v STRUCT<inner_v: VARIANT, `METADATA`: INT>
      """
    Given statement with error (?i)(cannot change the structure of column|cannot.*replace|incompatible|variant|data type)
      """
      ALTER TABLE delta_variant_atomic_ddl
      REPLACE COLUMNS (
        id INT,
        `METADATA` STRING,
        `VALUE` STRING,
        v STRUCT<metadata: BINARY, value: BINARY>,
        extra_v VARIANT,
        nested_v STRUCT<inner_v: VARIANT, `METADATA`: INT>
      )
      """
    Given statement
      """
      INSERT INTO delta_variant_atomic_ddl VALUES (
        1,
        'm',
        'val',
        parse_json('{"k":1}'),
        parse_json('{"e":2}'),
        named_struct('inner_v', parse_json('{"n":3}'), 'METADATA', 7)
      )
      """
    When query
      """
      SELECT
        id,
        `METADATA`,
        `VALUE`,
        to_json(v) AS v_json,
        to_json(extra_v) AS extra_json,
        to_json(nested_v.inner_v) AS nested_json,
        nested_v.`METADATA` AS nested_meta
      FROM delta_variant_atomic_ddl
      """
    Then query result ordered
      | id | METADATA | VALUE | v_json  | extra_json | nested_json | nested_meta |
      | 1  | m        | val   | {"k":1} | {"e":2}    | {"n":3}     | 7           |

  Scenario: VOID column evolves to VARIANT and auto-upgrades VariantType and VariantShreddingPreview on mergeSchema
    Given variable location for temporary directory delta_void_to_variant_merge
    Given final statement
      """
      DROP TABLE IF EXISTS delta_void_to_variant_merge
      """
    Given statement template
      """
      CREATE TABLE delta_void_to_variant_merge (
        id INT,
        payload VOID
      )
      USING DELTA
      LOCATION {{ location.sql }}
      TBLPROPERTIES ('delta.enableVariantShredding' = 'true')
      """
    Given append query to delta table in location with mergeSchema
      """
      SELECT 1 AS id, parse_json('{"from_void":42}') AS payload, parse_json('[1,2]') AS added_v
      """
    Then delta log latest effective protocol and metadata contains
      | path                                 | value                             |
      | protocol.minReaderVersion            | 3                                 |
      | protocol.minWriterVersion            | 7                                 |
      | protocol.readerFeatures              | ["variantShredding-preview", "variantType"] |
      | metaData.schemaString.fields[1].type | "variant"                         |
      | metaData.schemaString.fields[2].type | "variant"                         |
    When query template
      """
      SELECT id, to_json(payload) AS p, to_json(added_v) AS a
      FROM delta.`{{ location.string }}`
      """
    Then query result ordered
      | id | p                | a     |
      | 1  | {"from_void":42} | [1,2] |

  Scenario: INSERT INTO rejects writing STRUCT<metadata, value> into VARIANT or VARIANT into STRUCT
    Given variable location for temporary directory delta_variant_incompatible_merge
    Given final statement
      """
      DROP TABLE IF EXISTS delta_variant_incompatible_merge
      """
    Given statement template
      """
      CREATE TABLE delta_variant_incompatible_merge (
        id INT,
        v VARIANT,
        s STRUCT<metadata: BINARY, value: BINARY>
      )
      USING DELTA
      LOCATION {{ location.sql }}
      """
    Given statement with error (?i)(incompatible|cannot|variant|schema)
      """
      INSERT INTO delta_variant_incompatible_merge
      SELECT 1 AS id, named_struct('metadata', X'01', 'value', X'00') AS v, named_struct('metadata', X'01', 'value', X'00') AS s
      """

  Scenario: Variant blocks internal storage field DDL and UPDATE while allowing ordinary binary STRUCT DDL, container ADD COLUMN, and NULL Variant writes
    Given variable location for temporary directory delta_variant_boundary_ddl
    Given final statement
      """
      DROP TABLE IF EXISTS delta_variant_boundary_ddl
      """
    Given statement template
      """
      CREATE TABLE delta_variant_boundary_ddl (
        id INT,
        v VARIANT,
        s STRUCT<inner_v: VARIANT>,
        arr ARRAY<VARIANT>,
        mp MAP<STRING, VARIANT>,
        plain_s STRUCT<metadata: BINARY, value: BINARY>
      )
      USING DELTA
      LOCATION {{ location.sql }}
      TBLPROPERTIES ('delta.columnMapping.mode' = 'name')
      """
    Given statement with error (?i)(not a struct|cannot.*variant|cannot resolve|does not exist|field)
      """
      ALTER TABLE delta_variant_boundary_ddl ALTER COLUMN v.metadata COMMENT 'illegal'
      """
    Given statement with error (?i)(not a struct|cannot.*variant|cannot resolve|does not exist|field|type)
      """
      ALTER TABLE delta_variant_boundary_ddl ALTER COLUMN v.value TYPE STRING
      """
    Given statement with error (?i)(not a struct|cannot.*variant|cannot resolve|does not exist|field|drop)
      """
      ALTER TABLE delta_variant_boundary_ddl DROP COLUMN v.metadata
      """
    Given statement with error (?i)(not a struct|cannot.*variant|cannot resolve|does not exist|field|drop)
      """
      ALTER TABLE delta_variant_boundary_ddl DROP COLUMN IF EXISTS v.nonexistent
      """
    Given statement with error (?i)(not a struct|cannot.*variant|cannot resolve|does not exist|field|rename)
      """
      ALTER TABLE delta_variant_boundary_ddl RENAME COLUMN v.value TO val
      """
    Given statement with error (?i)(not a struct|cannot.*variant|cannot resolve|does not exist|field)
      """
      ALTER TABLE delta_variant_boundary_ddl ALTER COLUMN s.inner_v.value COMMENT 'illegal'
      """
    Given statement with error (?i)(not a struct|cannot.*variant|cannot resolve|does not exist|field)
      """
      ALTER TABLE delta_variant_boundary_ddl ALTER COLUMN arr.ELEMENT.metadata COMMENT 'illegal'
      """
    Given statement with error (?i)(not a struct|cannot.*variant|cannot resolve|does not exist|field)
      """
      ALTER TABLE delta_variant_boundary_ddl ALTER COLUMN mp.VALUE.value COMMENT 'illegal'
      """
    Given statement
      """
      ALTER TABLE delta_variant_boundary_ddl ALTER COLUMN plain_s.value COMMENT 'ordinary struct ok'
      """
    Given statement with error (?i)(Cannot add a required column|NOT NULL|nullable)
      """
      ALTER TABLE delta_variant_boundary_ddl ADD COLUMN v_req VARIANT NOT NULL
      """
    Given statement with error (?i)(Cannot add a required column|NOT NULL|nullable)
      """
      ALTER TABLE delta_variant_boundary_ddl ADD COLUMN arr_req ARRAY<STRUCT<x: INT NOT NULL>>
      """
    Given statement with error (?i)(Cannot add a required column|NOT NULL|nullable)
      """
      ALTER TABLE delta_variant_boundary_ddl ADD COLUMN mp_req MAP<STRING, STRUCT<x: INT NOT NULL>>
      """
    Given statement
      """
      ALTER TABLE delta_variant_boundary_ddl ADD COLUMN arr_v ARRAY<VARIANT>
      """
    Given statement
      """
      ALTER TABLE delta_variant_boundary_ddl ADD COLUMN mp_v MAP<STRING, VARIANT>
      """
    Given statement
      """
      ALTER TABLE delta_variant_boundary_ddl ADD COLUMN plain_arr ARRAY<STRUCT<metadata: BINARY, value: BINARY>>
      """
    Given statement with error (?i)(cannot change|cannot.*replace|incompatible|variant|data type|nullable)
      """
      ALTER TABLE delta_variant_boundary_ddl
      REPLACE COLUMNS (
        id INT,
        v VARIANT,
        s STRUCT<inner_v: VARIANT>,
        arr ARRAY<VARIANT>,
        mp MAP<STRING, VARIANT>,
        plain_s VARIANT,
        arr_v ARRAY<VARIANT>,
        mp_v MAP<STRING, VARIANT>,
        plain_arr ARRAY<STRUCT<metadata: BINARY, value: BINARY>>
      )
      """
    Given statement with error (?i)(cannot change|cannot.*replace|incompatible|variant|data type|nullable)
      """
      ALTER TABLE delta_variant_boundary_ddl
      REPLACE COLUMNS (
        id INT,
        v VARIANT,
        s STRUCT<inner_v: VARIANT>,
        arr ARRAY<STRUCT<metadata: BINARY, value: BINARY>>,
        mp MAP<STRING, VARIANT>,
        plain_s STRUCT<metadata: BINARY, value: BINARY>,
        arr_v ARRAY<VARIANT>,
        mp_v MAP<STRING, VARIANT>,
        plain_arr ARRAY<STRUCT<metadata: BINARY, value: BINARY>>
      )
      """
    Given statement with error (?i)(cannot change|cannot.*replace|incompatible|variant|data type|nullable)
      """
      ALTER TABLE delta_variant_boundary_ddl
      REPLACE COLUMNS (
        id INT,
        v VARIANT,
        s STRUCT<inner_v: VARIANT>,
        arr ARRAY<VARIANT>,
        mp MAP<STRING, VARIANT>,
        plain_s STRUCT<metadata: BINARY, value: BINARY>,
        arr_v ARRAY<VARIANT>,
        mp_v MAP<STRING, VARIANT>,
        plain_arr ARRAY<VARIANT>
      )
      """
    Given statement with error (?i)(cannot change|cannot.*replace|incompatible|variant|data type|nullable)
      """
      ALTER TABLE delta_variant_boundary_ddl
      REPLACE COLUMNS (
        id INT,
        v STRING,
        s STRUCT<inner_v: VARIANT>,
        arr ARRAY<VARIANT>,
        mp MAP<STRING, VARIANT>,
        plain_s STRUCT<metadata: BINARY, value: BINARY>,
        arr_v ARRAY<VARIANT>,
        mp_v MAP<STRING, VARIANT>,
        plain_arr ARRAY<STRUCT<metadata: BINARY, value: BINARY>>
      )
      """
    Given statement with error (?i)(cannot change|cannot.*replace|incompatible|variant|data type|nullable|NOT NULL)
      """
      ALTER TABLE delta_variant_boundary_ddl
      REPLACE COLUMNS (
        id INT,
        v VARIANT NOT NULL,
        s STRUCT<inner_v: VARIANT>,
        arr ARRAY<VARIANT>,
        mp MAP<STRING, VARIANT>,
        plain_s STRUCT<metadata: BINARY, value: BINARY>,
        arr_v ARRAY<VARIANT>,
        mp_v MAP<STRING, VARIANT>,
        plain_arr ARRAY<STRUCT<metadata: BINARY, value: BINARY>>
      )
      """
    Given statement
      """
      INSERT INTO delta_variant_boundary_ddl
      SELECT
        1 AS id,
        NULL AS v,
        CAST(NULL AS STRUCT<inner_v: VARIANT>) AS s,
        array(parse_json('1'), NULL) AS arr,
        CAST(NULL AS MAP<STRING, VARIANT>) AS mp,
        named_struct('metadata', X'01', 'value', X'02') AS plain_s,
        CAST(NULL AS ARRAY<VARIANT>) AS arr_v,
        CAST(NULL AS MAP<STRING, VARIANT>) AS mp_v,
        CAST(NULL AS ARRAY<STRUCT<metadata: BINARY, value: BINARY>>) AS plain_arr
      """
    Given statement with error (?i)Cannot update nested field .* because .* is not a struct
      """
      UPDATE delta_variant_boundary_ddl SET v.value = X'00' WHERE id = 1
      """
    Given append query to delta table in location with mergeSchema
      """
      SELECT 2 AS id, NULL AS v
      """
    When query
      """
      SELECT id, to_json(v) AS vj, to_json(arr[0]) AS a0, to_json(arr[1]) AS a1
      FROM delta_variant_boundary_ddl
      ORDER BY id
      """
    Then query result ordered
      | id | vj   | a0   | a1   |
      | 1  | NULL | 1    | NULL |
      | 2  | NULL | NULL | NULL |
