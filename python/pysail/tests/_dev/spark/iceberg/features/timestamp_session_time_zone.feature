# SPDX-License-Identifier: Apache-2.0

Feature: Iceberg writes TIMESTAMP values in any session time zone
  Sail labels TIMESTAMP values with the session time zone, while Iceberg stores them as UTC instants.

  Rule: TIMESTAMP values keep their instants
    Background:
      Given variable location for temporary directory iceberg_timestamp_session_time_zone
      Given final statement
        """
        DROP TABLE IF EXISTS iceberg_timestamp_session_time_zone
        """

    Scenario: CTAS writes a TIMESTAMP value in a non-UTC session
      Given config spark.sql.session.timeZone = Asia/Shanghai
      Given statement template
        """
        CREATE TABLE iceberg_timestamp_session_time_zone
        USING iceberg
        LOCATION {{ location.uri }}
        AS SELECT TIMESTAMP '2020-06-14 12:00:00' AS ts
        """
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT CAST(ts AS STRING) AS ts FROM iceberg_timestamp_session_time_zone
        """
      Then query result
        | ts                  |
        | 2020-06-14 04:00:00 |

    Scenario: INSERT writes a TIMESTAMP value in a non-UTC session
      Given statement template
        """
        CREATE TABLE iceberg_timestamp_session_time_zone (ts TIMESTAMP)
        USING iceberg
        LOCATION {{ location.uri }}
        """
      Given config spark.sql.session.timeZone = America/Los_Angeles
      Given statement
        """
        INSERT INTO iceberg_timestamp_session_time_zone VALUES (TIMESTAMP '2020-06-14 12:00:00')
        """
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT CAST(ts AS STRING) AS ts FROM iceberg_timestamp_session_time_zone
        """
      Then query result
        | ts                  |
        | 2020-06-14 19:00:00 |

    Scenario: CTAS writes nested TIMESTAMP values in a non-UTC session
      Given config spark.sql.session.timeZone = Asia/Shanghai
      Given statement template
        """
        CREATE TABLE iceberg_timestamp_session_time_zone
        USING iceberg
        LOCATION {{ location.uri }}
        AS SELECT
          named_struct('ts', TIMESTAMP '2020-06-14 12:00:00') AS s,
          array(TIMESTAMP '2020-06-14 12:00:00') AS a,
          map('k', TIMESTAMP '2020-06-14 12:00:00') AS m
        """
      Given config spark.sql.session.timeZone = UTC
      When query
        """
        SELECT CAST(s.ts AS STRING) AS s, CAST(a[0] AS STRING) AS a, CAST(m['k'] AS STRING) AS m
        FROM iceberg_timestamp_session_time_zone
        """
      Then query result
        | s                   | a                   | m                   |
        | 2020-06-14 04:00:00 | 2020-06-14 04:00:00 | 2020-06-14 04:00:00 |

  Rule: Iceberg row-level DELETE, UPDATE, and MERGE preserve candidate-file pruning and temporal store-assignment rules

    Scenario: Iceberg CoW DELETE, UPDATE, and MERGE prune untouched manifests on temporal string, current_timestamp, and NULL predicates
      Given variable location for temporary directory iceberg_cow_temporal_dml
      Given final statement
        """
        DROP TABLE IF EXISTS iceberg_cow_temporal_dml
        """
      Given config spark.sql.session.timeZone = America/Los_Angeles
      Given statement template
        """
        CREATE TABLE iceberg_cow_temporal_dml (id INT, ts TIMESTAMP, ntz TIMESTAMP_NTZ, part STRING)
        USING iceberg
        PARTITIONED BY (part)
        LOCATION {{ location.uri }}
        """
      Given statement
        """
        INSERT INTO iceberg_cow_temporal_dml VALUES
          (1, TIMESTAMP '2024-01-15 10:00:00', TIMESTAMP_NTZ '2024-01-15 10:00:00', 'A'),
          (2, TIMESTAMP '2024-01-16 10:00:00', TIMESTAMP_NTZ '2024-01-16 10:00:00', 'A')
        """
      Given statement
        """
        INSERT INTO iceberg_cow_temporal_dml VALUES
          (3, TIMESTAMP '2024-07-15 10:00:00', TIMESTAMP_NTZ '2024-07-15 10:00:00', 'B')
        """
      Given remember current iceberg data manifest paths
      Given statement
        """
        DELETE FROM iceberg_cow_temporal_dml
        WHERE ts = '2024-01-15 10:00:00' AND ts < current_timestamp()
        """
      Then iceberg current data manifests reuse 1 remembered paths
      Given statement
        """
        DELETE FROM iceberg_cow_temporal_dml WHERE CAST(NULL AS BOOLEAN)
        """
      Given remember current iceberg data manifest paths
      Given statement
        """
        UPDATE iceberg_cow_temporal_dml
        SET ntz = TIMESTAMP_NTZ '2024-01-16 12:00:00'
        WHERE ts = '2024-01-16 10:00:00'
        """
      Then iceberg current data manifests reuse 1 remembered paths
      Given statement
        """
        MERGE INTO iceberg_cow_temporal_dml AS t
        USING (SELECT 3 AS id, TIMESTAMP '2024-07-15 14:00:00' AS ts, TIMESTAMP_NTZ '2024-07-15 14:00:00' AS ntz, 'B' AS part) AS s
        ON t.id = s.id AND t.ts = '2024-07-15 10:00:00'
        WHEN MATCHED THEN UPDATE SET ts = s.ts, ntz = s.ntz
        """
      When query
        """
        SELECT id, CAST(ts AS STRING) AS ts_s, CAST(ntz AS STRING) AS ntz_s
        FROM iceberg_cow_temporal_dml
        ORDER BY id
        """
      Then query result ordered
        | id | ts_s                | ntz_s               |
        | 2  | 2024-01-16 10:00:00 | 2024-01-16 12:00:00 |
        | 3  | 2024-07-15 14:00:00 | 2024-07-15 14:00:00 |

    @spark-4.1
    Scenario: SPARK-57585 rejects lossy TIME precision narrowing while preserving TIME(3) across INSERT, UPDATE, and MERGE
      Given config spark.sql.timeType.enabled = true
      Given variable loc_ice for temporary directory iceberg_time_store_assignment
      Given variable loc_pq for temporary directory parquet_time3_store_assignment
      Given final statement
        """
        DROP TABLE IF EXISTS iceberg_time_store_assignment
        """
      Given final statement
        """
        DROP TABLE IF EXISTS parquet_time3_store_assignment
        """
      Given statement template
        """
        CREATE TABLE iceberg_time_store_assignment (id INT, tm TIME(6))
        USING iceberg LOCATION {{ loc_ice.uri }}
        """
      Given statement
        """
        INSERT INTO iceberg_time_store_assignment VALUES (1, TIME '10:00:00.123456')
        """
      Given statement with error INCOMPATIBLE_DATA_FOR_TABLE\.CANNOT_SAFELY_CAST
        """
        INSERT INTO iceberg_time_store_assignment VALUES (2, TIME '10:00:00.123456789')
        """
      Given statement with error INCOMPATIBLE_DATA_FOR_TABLE\.CANNOT_SAFELY_CAST
        """
        UPDATE iceberg_time_store_assignment SET tm = TIME '10:00:00.123456789' WHERE id = 1
        """
      Given statement with error INCOMPATIBLE_DATA_FOR_TABLE\.CANNOT_SAFELY_CAST
        """
        MERGE INTO iceberg_time_store_assignment AS t
        USING (SELECT 1 AS id, TIME '10:00:00.123456789' AS tm) AS s
        ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET tm = s.tm
        """
      Given statement
        """
        MERGE WITH SCHEMA EVOLUTION INTO iceberg_time_store_assignment AS t
        USING (SELECT 1 AS id, TIME '10:00:00.1234' AS tm, TIME '11:22:33.1234' AS tm_evolved) AS s
        ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
      Given statement template
        """
        CREATE TABLE parquet_time3_store_assignment (id INT, tm TIME(3))
        USING parquet LOCATION {{ loc_pq.uri }}
        """
      Given statement
        """
        INSERT INTO parquet_time3_store_assignment VALUES (1, CAST(TIME '10:00:00.123' AS TIME(3)))
        """
      Given statement with error INCOMPATIBLE_DATA_FOR_TABLE\.CANNOT_SAFELY_CAST
        """
        INSERT INTO parquet_time3_store_assignment VALUES (2, TIME '10:00:00.123456')
        """
      When query
        """
        SELECT
          (SELECT CAST(tm_evolved AS STRING) FROM iceberg_time_store_assignment WHERE id = 1) AS ice_tm,
          (SELECT typeof(tm) FROM parquet_time3_store_assignment WHERE id = 1) AS pq_tm_tp,
          (SELECT CAST(tm AS STRING) FROM parquet_time3_store_assignment WHERE id = 1) AS pq_tm_val
        """
      Then query result
        | ice_tm        | pq_tm_tp | pq_tm_val    |
        | 11:22:33.1234 | time(3)  | 10:00:00.123 |
