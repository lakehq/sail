---
prev: false
next: false
---

# Changelog

## 0.8.0

_December 8, 2026_

- Added support for Spark 4.3 and aligned the built-in function catalog with Spark 4.3 ([#2976](https://github.com/lakehq/sail/pull/2976), [#2978](https://github.com/lakehq/sail/pull/2978), and [#3140](https://github.com/lakehq/sail/pull/3140)).
- Improved Delta Lake integration ([#2893](https://github.com/lakehq/sail/pull/2893), [#2894](https://github.com/lakehq/sail/pull/2894), [#2895](https://github.com/lakehq/sail/pull/2895), [#2896](https://github.com/lakehq/sail/pull/2896), [#2919](https://github.com/lakehq/sail/pull/2919), [#2989](https://github.com/lakehq/sail/pull/2989), [#3003](https://github.com/lakehq/sail/pull/3003), [#3025](https://github.com/lakehq/sail/pull/3025), [#3052](https://github.com/lakehq/sail/pull/3052), [#3068](https://github.com/lakehq/sail/pull/3068), [#3080](https://github.com/lakehq/sail/pull/3080), [#3095](https://github.com/lakehq/sail/pull/3095), [#3132](https://github.com/lakehq/sail/pull/3132), [#3137](https://github.com/lakehq/sail/pull/3137), [#3152](https://github.com/lakehq/sail/pull/3152), [#3154](https://github.com/lakehq/sail/pull/3154), and [#3204](https://github.com/lakehq/sail/pull/3204)).
- Improved Iceberg integration ([#2897](https://github.com/lakehq/sail/pull/2897), [#2898](https://github.com/lakehq/sail/pull/2898), [#2905](https://github.com/lakehq/sail/pull/2905), [#2916](https://github.com/lakehq/sail/pull/2916), [#2933](https://github.com/lakehq/sail/pull/2933), [#2968](https://github.com/lakehq/sail/pull/2968), [#2969](https://github.com/lakehq/sail/pull/2969), [#2981](https://github.com/lakehq/sail/pull/2981), [#3018](https://github.com/lakehq/sail/pull/3018), [#3021](https://github.com/lakehq/sail/pull/3021), [#3046](https://github.com/lakehq/sail/pull/3046), [#3068](https://github.com/lakehq/sail/pull/3068), [#3096](https://github.com/lakehq/sail/pull/3096), [#3104](https://github.com/lakehq/sail/pull/3104), [#3106](https://github.com/lakehq/sail/pull/3106), [#3115](https://github.com/lakehq/sail/pull/3115), [#3116](https://github.com/lakehq/sail/pull/3116), [#3129](https://github.com/lakehq/sail/pull/3129), [#3150](https://github.com/lakehq/sail/pull/3150), [#3151](https://github.com/lakehq/sail/pull/3151), [#3153](https://github.com/lakehq/sail/pull/3153), [#3154](https://github.com/lakehq/sail/pull/3154), [#3182](https://github.com/lakehq/sail/pull/3182), [#3190](https://github.com/lakehq/sail/pull/3190), [#3191](https://github.com/lakehq/sail/pull/3191), [#3192](https://github.com/lakehq/sail/pull/3192), and [#3239](https://github.com/lakehq/sail/pull/3239)).
- Improved Iceberg REST catalog support, including basic and SigV4 authentication and configurable access delegation headers ([#2920](https://github.com/lakehq/sail/pull/2920), [#2922](https://github.com/lakehq/sail/pull/2922), [#2972](https://github.com/lakehq/sail/pull/2972), [#3026](https://github.com/lakehq/sail/pull/3026), [#3071](https://github.com/lakehq/sail/pull/3071), [#3138](https://github.com/lakehq/sail/pull/3138), and [#3166](https://github.com/lakehq/sail/pull/3166)).
- Improved AWS Glue catalog support for views, partitioned datasets, and Spark compatibility ([#2977](https://github.com/lakehq/sail/pull/2977), [#3099](https://github.com/lakehq/sail/pull/3099), [#3213](https://github.com/lakehq/sail/pull/3213), and [#3247](https://github.com/lakehq/sail/pull/3247)).
- Added support for forwarding table rename requests in the OneLake catalog ([#3011](https://github.com/lakehq/sail/pull/3011)).
- Fixed an issue with object name quoting for Unity Catalog ([#3041](https://github.com/lakehq/sail/pull/3041)).
- Added support for the `Catalog.getFunction()` method in the Spark API ([#3178](https://github.com/lakehq/sail/pull/3178)).
- Added support for persisting table comments in `CREATE TABLE AS SELECT` ([#3051](https://github.com/lakehq/sail/pull/3051)).
- Fixed an issue where a catalog table could be loaded more than once within a query ([#3093](https://github.com/lakehq/sail/pull/3093)).
- Fixed issues with file cache scoping and invalidating cached file listings on writes, `TRUNCATE TABLE`, and `DROP TABLE` ([#3068](https://github.com/lakehq/sail/pull/3068) and [#3206](https://github.com/lakehq/sail/pull/3206)).
- Fixed an issue where catalog credentials could appear in debug output ([#2954](https://github.com/lakehq/sail/pull/2954)).
- Added support for the following SQL functions ([#2907](https://github.com/lakehq/sail/pull/2907), [#3022](https://github.com/lakehq/sail/pull/3022), [#3091](https://github.com/lakehq/sail/pull/3091), and [#3094](https://github.com/lakehq/sail/pull/3094)):
  - `from_base32`
  - `jaro_winkler_similarity`
  - `map_zip_with`
  - `schema_of_xml`
  - `time_from_micros`
  - `time_from_millis`
  - `time_from_seconds`
  - `time_to_micros`
  - `time_to_millis`
  - `time_to_seconds`
  - `to_base32`
  - `zip_with`
- Improved Spark compatibility for SQL expressions, SQL functions, and queries ([#2924](https://github.com/lakehq/sail/pull/2924), [#2925](https://github.com/lakehq/sail/pull/2925), [#2934](https://github.com/lakehq/sail/pull/2934), [#2948](https://github.com/lakehq/sail/pull/2948), [#2955](https://github.com/lakehq/sail/pull/2955), [#2956](https://github.com/lakehq/sail/pull/2956), [#2959](https://github.com/lakehq/sail/pull/2959), [#2962](https://github.com/lakehq/sail/pull/2962), [#2963](https://github.com/lakehq/sail/pull/2963), [#2965](https://github.com/lakehq/sail/pull/2965), [#2986](https://github.com/lakehq/sail/pull/2986), [#2993](https://github.com/lakehq/sail/pull/2993), [#3010](https://github.com/lakehq/sail/pull/3010), [#3019](https://github.com/lakehq/sail/pull/3019), [#3024](https://github.com/lakehq/sail/pull/3024), [#3029](https://github.com/lakehq/sail/pull/3029), [#3030](https://github.com/lakehq/sail/pull/3030), [#3031](https://github.com/lakehq/sail/pull/3031), [#3043](https://github.com/lakehq/sail/pull/3043), [#3085](https://github.com/lakehq/sail/pull/3085), [#3097](https://github.com/lakehq/sail/pull/3097), [#3121](https://github.com/lakehq/sail/pull/3121), [#3122](https://github.com/lakehq/sail/pull/3122), [#3127](https://github.com/lakehq/sail/pull/3127), [#3134](https://github.com/lakehq/sail/pull/3134), [#3143](https://github.com/lakehq/sail/pull/3143), [#3158](https://github.com/lakehq/sail/pull/3158), [#3160](https://github.com/lakehq/sail/pull/3160), [#3193](https://github.com/lakehq/sail/pull/3193), [#3194](https://github.com/lakehq/sail/pull/3194), [#3195](https://github.com/lakehq/sail/pull/3195), [#3200](https://github.com/lakehq/sail/pull/3200), [#3212](https://github.com/lakehq/sail/pull/3212), [#3214](https://github.com/lakehq/sail/pull/3214), and [#3221](https://github.com/lakehq/sail/pull/3221)).
- Improved UUID handling using Arrow canonical extension metadata ([#2990](https://github.com/lakehq/sail/pull/2990)).
- Improved data type handling across SQL functions, catalogs, and data sources ([#2992](https://github.com/lakehq/sail/pull/2992) and [#3016](https://github.com/lakehq/sail/pull/3016)).
- Improved range repartitioning support for the `DataFrame.repartitionByRange()` method in the Spark DataFrame API ([#2953](https://github.com/lakehq/sail/pull/2953) and [#3105](https://github.com/lakehq/sail/pull/3105)).
- Fixed an issue with reading the system time zone from the `TZ` environment variable ([#2921](https://github.com/lakehq/sail/pull/2921)).
- Fixed an issue with restoring startup configuration values on `RESET` ([#3131](https://github.com/lakehq/sail/pull/3131)).
- Enabled cost-based join reordering and the window top-N optimizer by default ([#3063](https://github.com/lakehq/sail/pull/3063) and [#3064](https://github.com/lakehq/sail/pull/3064)).
- Added shared CTE evaluation, eliminated order-irrelevant sorts, and improved sharing of repeated scalar subqueries and catalog table sources ([#2912](https://github.com/lakehq/sail/pull/2912), [#2963](https://github.com/lakehq/sail/pull/2963), and [#2991](https://github.com/lakehq/sail/pull/2991)).
- Improved join reordering, physical statistics estimation, and broadcast join selection ([#3172](https://github.com/lakehq/sail/pull/3172) and [#3225](https://github.com/lakehq/sail/pull/3225)).
- Added support for the Python Kafka batch data source ([#2267](https://github.com/lakehq/sail/pull/2267)).
- Fixed issues with preserving sliced array inputs to Python UDFs and releasing the GIL while Python data source readers send batches ([#2943](https://github.com/lakehq/sail/pull/2943) and [#3038](https://github.com/lakehq/sail/pull/3038)).
- Improved file write commits and Parquet file writing, including one writer per partition, row-group sizing fixes, and Zstd compression optimizations ([#3092](https://github.com/lakehq/sail/pull/3092), [#3185](https://github.com/lakehq/sail/pull/3185), and [#3203](https://github.com/lakehq/sail/pull/3203)).
- Improved Parquet configuration options, session setting handling for reading binary columns as strings, and metadata size hint handling across Parquet scans ([#2923](https://github.com/lakehq/sail/pull/2923), [#3065](https://github.com/lakehq/sail/pull/3065), and [#3117](https://github.com/lakehq/sail/pull/3117)).
- Improved Hive partition path escaping, partition discovery, partition pruning, and schema merging and inference for file data sources ([#3088](https://github.com/lakehq/sail/pull/3088) and [#3198](https://github.com/lakehq/sail/pull/3198)).
- Fixed handling of nullable file data against `NOT NULL` table schemas for file, Delta Lake, and Iceberg data sources ([#3136](https://github.com/lakehq/sail/pull/3136)).
- Fixed an issue with preserving sort order before CSV and JSON writes in overwrite mode ([#3135](https://github.com/lakehq/sail/pull/3135)).
- Fixed an issue with single-partition bounds in the JDBC data source ([#3086](https://github.com/lakehq/sail/pull/3086)).
- Improved S3 bucket region discovery ([#3187](https://github.com/lakehq/sail/pull/3187)).
- Fixed an issue with parsing root listing URLs ([#2914](https://github.com/lakehq/sail/pull/2914)).
- Improved computation and IO isolation across Tokio runtimes ([#3120](https://github.com/lakehq/sail/pull/3120)).
- Improved graceful shutdown for Sail servers and workers ([#3098](https://github.com/lakehq/sail/pull/3098)).
- Fixed session scoping by user with server-generated session IDs ([#2913](https://github.com/lakehq/sail/pull/2913)).
- Improved shuffle memory management, output buffering, per-worker shuffle fetching, and pipelined task stream handling ([#2999](https://github.com/lakehq/sail/pull/2999), [#3001](https://github.com/lakehq/sail/pull/3001), [#3035](https://github.com/lakehq/sail/pull/3035), [#3037](https://github.com/lakehq/sail/pull/3037), and [#3184](https://github.com/lakehq/sail/pull/3184)).
- Fixed batch header encoding and connection reuse for the Celeborn shuffle backend ([#3028](https://github.com/lakehq/sail/pull/3028)).
- Fixed issues with cluster control RPC buffering, worker session settings, task retries, local worker shutdown, and query semantics in cluster mode ([#3000](https://github.com/lakehq/sail/pull/3000), [#3117](https://github.com/lakehq/sail/pull/3117), [#3145](https://github.com/lakehq/sail/pull/3145), [#3229](https://github.com/lakehq/sail/pull/3229), and [#3248](https://github.com/lakehq/sail/pull/3248)).
- Added per-exporter telemetry signal configuration and validation ([#3220](https://github.com/lakehq/sail/pull/3220) and [#3224](https://github.com/lakehq/sail/pull/3224)).
- Fixed an issue with merging duplicate execution metrics before emitting ([#2970](https://github.com/lakehq/sail/pull/2970)).
- Fixed an issue with loading system TLS root certificates for HTTPS OTLP exporters ([#3196](https://github.com/lakehq/sail/pull/3196)).
- Upgraded DataFusion to 56.0.0 and Arrow to 60.2.0 ([#3103](https://github.com/lakehq/sail/pull/3103), [#3107](https://github.com/lakehq/sail/pull/3107), [#3114](https://github.com/lakehq/sail/pull/3114), and [#3143](https://github.com/lakehq/sail/pull/3143)).
- Increased the Rust MSRV to 1.99.1 ([#3039](https://github.com/lakehq/sail/pull/3039)).

### Breaking Changes

- Most Python tests are no longer included in the release Python package, which now ships only sanity tests ([#2915](https://github.com/lakehq/sail/pull/2915)).
- The `system.session.sessions` system table now stores a server-generated UUID in `session_id` and adds a `client_session_id` column for the client-provided session identifier ([#2913](https://github.com/lakehq/sail/pull/2913)).
- Telemetry signal configuration was changed from `telemetry.export_traces`, `telemetry.export_metrics`, `telemetry.export_logs`, and `telemetry.exporter.system.enabled` to per-exporter lists via `telemetry.exporter.otlp.signals` and `telemetry.exporter.system.signals` ([#3220](https://github.com/lakehq/sail/pull/3220)).
- The Parquet configuration options `parquet.write_batch_size`, `parquet.encoding`, `parquet.allow_single_file_parallelism`, `parquet.maximum_parallel_row_group_writers`, and `parquet.maximum_buffered_record_batches_per_stream` (and the corresponding Parquet data source options) were removed ([#3092](https://github.com/lakehq/sail/pull/3092)).

### Contributors

Huge thanks to [@FreakingMind](https://github.com/FreakingMind), [@zemin-piao](https://github.com/zemin-piao), [@jey1987-cmd](https://github.com/jey1987-cmd) (_first-time contributor_), [@Louis5oaks](https://github.com/Louis5oaks) (_first-time contributor_), [@chris762](https://github.com/chris762) (_first-time contributor_), [@whompratt](https://github.com/whompratt), [@kinolaev](https://github.com/kinolaev) (_first-time contributor_), [@s5dsn-eqee](https://github.com/s5dsn-eqee), [@maxvwa](https://github.com/maxvwa), [@twsl](https://github.com/twsl), [@iSparshP](https://github.com/iSparshP) (_first-time contributor_), [@Robin-Everaars](https://github.com/Robin-Everaars), [@nirmalpatel008](https://github.com/nirmalpatel008) (_first-time contributor_), [@djouallah](https://github.com/djouallah), and [@fallintoplace](https://github.com/fallintoplace) (_first-time contributor_) for your contributions!

## 0.7.3

_October 30, 2026_

- Improved Delta Lake integration ([#2564](https://github.com/lakehq/sail/pull/2564), [#2662](https://github.com/lakehq/sail/pull/2662), [#2663](https://github.com/lakehq/sail/pull/2663), [#2682](https://github.com/lakehq/sail/pull/2682), [#2703](https://github.com/lakehq/sail/pull/2703), [#2753](https://github.com/lakehq/sail/pull/2753), [#2784](https://github.com/lakehq/sail/pull/2784), [#2805](https://github.com/lakehq/sail/pull/2805), [#2862](https://github.com/lakehq/sail/pull/2862), [#2863](https://github.com/lakehq/sail/pull/2863), and [#2880](https://github.com/lakehq/sail/pull/2880)).
- Improved Iceberg integration ([#2504](https://github.com/lakehq/sail/pull/2504), [#2663](https://github.com/lakehq/sail/pull/2663), [#2682](https://github.com/lakehq/sail/pull/2682), [#2699](https://github.com/lakehq/sail/pull/2699), [#2753](https://github.com/lakehq/sail/pull/2753), [#2767](https://github.com/lakehq/sail/pull/2767), [#2770](https://github.com/lakehq/sail/pull/2770), [#2771](https://github.com/lakehq/sail/pull/2771), [#2772](https://github.com/lakehq/sail/pull/2772), [#2783](https://github.com/lakehq/sail/pull/2783), [#2784](https://github.com/lakehq/sail/pull/2784), [#2827](https://github.com/lakehq/sail/pull/2827), [#2853](https://github.com/lakehq/sail/pull/2853), [#2856](https://github.com/lakehq/sail/pull/2856), [#2871](https://github.com/lakehq/sail/pull/2871), and [#2880](https://github.com/lakehq/sail/pull/2880)).
- Added support for the `TRUNCATE TABLE` SQL statement ([#1481](https://github.com/lakehq/sail/pull/1481) and [#2858](https://github.com/lakehq/sail/pull/2858)).
- Added support for comments on table columns ([#2850](https://github.com/lakehq/sail/pull/2850)).
- Added support for the `Catalog.functionExists()` method in the Spark API ([#2759](https://github.com/lakehq/sail/pull/2759)).
- Fixed error reporting for missing catalog-qualified tables ([#2808](https://github.com/lakehq/sail/pull/2808)).
- Improved the internals for Hive Metastore support ([#2815](https://github.com/lakehq/sail/pull/2815)).
- Added support for the following SQL functions ([#2085](https://github.com/lakehq/sail/pull/2085), [#2571](https://github.com/lakehq/sail/pull/2571), [#2689](https://github.com/lakehq/sail/pull/2689), [#2692](https://github.com/lakehq/sail/pull/2692), [#2740](https://github.com/lakehq/sail/pull/2740), [#2842](https://github.com/lakehq/sail/pull/2842), and [#2864](https://github.com/lakehq/sail/pull/2864)):
  - `input_file_block_length`
  - `input_file_block_start`
  - `input_file_name`
  - `transform_keys`
  - `transform_values`
  - `try_make_interval`
  - `vector_avg`
  - `vector_norm`
  - `vector_normalize`
  - `vector_sum`
- Improved Spark compatibility for SQL expressions, SQL functions, and queries ([#2687](https://github.com/lakehq/sail/pull/2687), [#2711](https://github.com/lakehq/sail/pull/2711), [#2716](https://github.com/lakehq/sail/pull/2716), [#2773](https://github.com/lakehq/sail/pull/2773), [#2774](https://github.com/lakehq/sail/pull/2774), [#2810](https://github.com/lakehq/sail/pull/2810), [#2812](https://github.com/lakehq/sail/pull/2812), [#2820](https://github.com/lakehq/sail/pull/2820), [#2822](https://github.com/lakehq/sail/pull/2822), [#2837](https://github.com/lakehq/sail/pull/2837), [#2843](https://github.com/lakehq/sail/pull/2843), [#2854](https://github.com/lakehq/sail/pull/2854), [#2855](https://github.com/lakehq/sail/pull/2855), [#2872](https://github.com/lakehq/sail/pull/2872), [#2873](https://github.com/lakehq/sail/pull/2873), [#2874](https://github.com/lakehq/sail/pull/2874), [#2876](https://github.com/lakehq/sail/pull/2876), [#2881](https://github.com/lakehq/sail/pull/2881), and [#2899](https://github.com/lakehq/sail/pull/2899)).
- Added support for Spark SQL configuration commands and changing the session time zone with SQL statements ([#2688](https://github.com/lakehq/sail/pull/2688) and [#2755](https://github.com/lakehq/sail/pull/2755)).
- Improved performance for numeric casts and correlated scalar subqueries ([#2888](https://github.com/lakehq/sail/pull/2888), [#2892](https://github.com/lakehq/sail/pull/2892), and [#2902](https://github.com/lakehq/sail/pull/2902)).
- Improved Spark compatibility for `EXPLAIN` output ([#2652](https://github.com/lakehq/sail/pull/2652)).
- Fixed memory leaks in SQL parsing ([#2528](https://github.com/lakehq/sail/pull/2528), [#2786](https://github.com/lakehq/sail/pull/2786), and [#2789](https://github.com/lakehq/sail/pull/2789)).
- Improved performance for Python UDFs ([#2754](https://github.com/lakehq/sail/pull/2754)).
- Added support for data source reads without an explicit format ([#2688](https://github.com/lakehq/sail/pull/2688)).
- Improved timestamp handling for the Parquet data source ([#2870](https://github.com/lakehq/sail/pull/2870)).
- Improved handling of short rows in permissive mode for the CSV data source ([#2877](https://github.com/lakehq/sail/pull/2877)).
- Added support for the `dropFieldIfAllNull` option for JSON schema inference ([#2578](https://github.com/lakehq/sail/pull/2578)).
- Fixed issues with splitting files in `binaryFile` and `wholetext` reads ([#2797](https://github.com/lakehq/sail/pull/2797)).
- Fixed an issue with preserving input file metadata during query evaluation ([#2890](https://github.com/lakehq/sail/pull/2890)).
- Fixed issues with local directory reads and procedure paths on Windows ([#2903](https://github.com/lakehq/sail/pull/2903)).
- Improved S3 bucket region discovery ([#2764](https://github.com/lakehq/sail/pull/2764)).
- Added support for configuring temporary spill file compression ([#2753](https://github.com/lakehq/sail/pull/2753)).
- Improved Flight shuffle client configuration and support for large messages ([#2708](https://github.com/lakehq/sail/pull/2708) and [#2798](https://github.com/lakehq/sail/pull/2798)).
- Fixed issues with hash joins and built-in scalar functions in cluster mode ([#2652](https://github.com/lakehq/sail/pull/2652), [#2701](https://github.com/lakehq/sail/pull/2701), and [#2752](https://github.com/lakehq/sail/pull/2752)).
- Fixed an issue with applying Parquet configuration in worker sessions ([#2753](https://github.com/lakehq/sail/pull/2753)).
- Fixed an issue with preserving annotations in worker pod templates ([#2760](https://github.com/lakehq/sail/pull/2760)).
- Added support for Spark Connect response replay after operation completion ([#2802](https://github.com/lakehq/sail/pull/2802)).
- Upgraded DataFusion to 55.2.0 ([#2824](https://github.com/lakehq/sail/pull/2824)).
- Increased the Rust MSRV to 1.98.1 ([#2790](https://github.com/lakehq/sail/pull/2790)).

### Contributors

Huge thanks to [@s5dsn-eqee](https://github.com/s5dsn-eqee) (_first-time contributor_), [@rank-p](https://github.com/rank-p) (_first-time contributor_), [@davidlghellin](https://github.com/davidlghellin), [@rohankumardubey](https://github.com/rohankumardubey), [@Robin-Everaars](https://github.com/Robin-Everaars), [@FreakingMind](https://github.com/FreakingMind) (_first-time contributor_), [@marllonDev](https://github.com/marllonDev) (_first-time contributor_), [@esadek](https://github.com/esadek) (_first-time contributor_), [@radmirnovii](https://github.com/radmirnovii), [@haziqishere](https://github.com/haziqishere) (_first-time contributor_), [@calpeyser](https://github.com/calpeyser) (_first-time contributor_), and [@whompratt](https://github.com/whompratt) (_first-time contributor_) for your contributions!

## 0.7.2

_September 29, 2026_

- Improved Delta Lake integration ([#2419](https://github.com/lakehq/sail/pull/2419), [#2529](https://github.com/lakehq/sail/pull/2529), [#2532](https://github.com/lakehq/sail/pull/2532), [#2546](https://github.com/lakehq/sail/pull/2546), [#2562](https://github.com/lakehq/sail/pull/2562), [#2576](https://github.com/lakehq/sail/pull/2576), [#2593](https://github.com/lakehq/sail/pull/2593), [#2604](https://github.com/lakehq/sail/pull/2604), [#2608](https://github.com/lakehq/sail/pull/2608), [#2613](https://github.com/lakehq/sail/pull/2613), [#2634](https://github.com/lakehq/sail/pull/2634), and [#2646](https://github.com/lakehq/sail/pull/2646)).
- Improved Iceberg integration ([#2473](https://github.com/lakehq/sail/pull/2473), [#2529](https://github.com/lakehq/sail/pull/2529), [#2531](https://github.com/lakehq/sail/pull/2531), [#2542](https://github.com/lakehq/sail/pull/2542), [#2544](https://github.com/lakehq/sail/pull/2544), [#2579](https://github.com/lakehq/sail/pull/2579), [#2634](https://github.com/lakehq/sail/pull/2634), [#2636](https://github.com/lakehq/sail/pull/2636), [#2640](https://github.com/lakehq/sail/pull/2640), [#2655](https://github.com/lakehq/sail/pull/2655), and [#2660](https://github.com/lakehq/sail/pull/2660)).
- Added support for the `vector_cosine_similarity` and `vector_l2_distance` SQL functions ([#2557](https://github.com/lakehq/sail/pull/2557) and [#2617](https://github.com/lakehq/sail/pull/2617)).
- Added support for the following asynchronous Jev SQL functions backed by the TypeSafe API ([#2653](https://github.com/lakehq/sail/pull/2653)):
  - `jev_choice`
  - `jev_models`
  - `jev_noul`
  - `jev_score`
  - `jev_system_one`
- Added the configuration option for the window top-N optimizer ([#2681](https://github.com/lakehq/sail/pull/2681)).
- Improved Spark compatibility for SQL expressions, SQL functions, and queries ([#2463](https://github.com/lakehq/sail/pull/2463), [#2520](https://github.com/lakehq/sail/pull/2520), [#2550](https://github.com/lakehq/sail/pull/2550), [#2554](https://github.com/lakehq/sail/pull/2554), [#2555](https://github.com/lakehq/sail/pull/2555), [#2575](https://github.com/lakehq/sail/pull/2575), [#2589](https://github.com/lakehq/sail/pull/2589), [#2590](https://github.com/lakehq/sail/pull/2590), [#2606](https://github.com/lakehq/sail/pull/2606), [#2607](https://github.com/lakehq/sail/pull/2607), [#2614](https://github.com/lakehq/sail/pull/2614), [#2618](https://github.com/lakehq/sail/pull/2618), [#2620](https://github.com/lakehq/sail/pull/2620), [#2621](https://github.com/lakehq/sail/pull/2621), [#2641](https://github.com/lakehq/sail/pull/2641), and [#2685](https://github.com/lakehq/sail/pull/2685)).
- Improved performance of the `abs` SQL function for all-null inputs ([#2624](https://github.com/lakehq/sail/pull/2624)).
- Improved join reordering and semi-join build side selection ([#2605](https://github.com/lakehq/sail/pull/2605) and [#2676](https://github.com/lakehq/sail/pull/2676)).
- Improved support for Python data sources ([#2583](https://github.com/lakehq/sail/pull/2583) and [#2584](https://github.com/lakehq/sail/pull/2584)).
- Improved timestamp handling for the Parquet data source ([#2522](https://github.com/lakehq/sail/pull/2522)).
- Improved timestamp schema inference for the CSV data source ([#2672](https://github.com/lakehq/sail/pull/2672)).
- Improved the JDBC data source ([#2495](https://github.com/lakehq/sail/pull/2495) and [#2515](https://github.com/lakehq/sail/pull/2515)).
- Added memory and disk storage backends for system tables, with prefix scans and streaming reads ([#2516](https://github.com/lakehq/sail/pull/2516), [#2527](https://github.com/lakehq/sail/pull/2527), [#2533](https://github.com/lakehq/sail/pull/2533), and [#2541](https://github.com/lakehq/sail/pull/2541)).
- Added a system table for metrics and improved telemetry reporting ([#2521](https://github.com/lakehq/sail/pull/2521) and [#2534](https://github.com/lakehq/sail/pull/2534)).
- Reduced partition counts for small Parquet scans ([#2666](https://github.com/lakehq/sail/pull/2666)).
- Improved performance and fixed issues for pipelined shuffle ([#2609](https://github.com/lakehq/sail/pull/2609), [#2631](https://github.com/lakehq/sail/pull/2631), [#2632](https://github.com/lakehq/sail/pull/2632), and [#2664](https://github.com/lakehq/sail/pull/2664)).
- Improved worker scaling, task scheduling, and task launch performance in cluster mode ([#2547](https://github.com/lakehq/sail/pull/2547), [#2551](https://github.com/lakehq/sail/pull/2551), [#2595](https://github.com/lakehq/sail/pull/2595), [#2616](https://github.com/lakehq/sail/pull/2616), and [#2626](https://github.com/lakehq/sail/pull/2626)).
- Fixed issues with scalar subqueries, task streams, partition counts, and batch size configuration in cluster mode ([#2591](https://github.com/lakehq/sail/pull/2591), [#2594](https://github.com/lakehq/sail/pull/2594), and [#2623](https://github.com/lakehq/sail/pull/2623)).
- Improved actor internals and added support for unbounded mailboxes ([#2524](https://github.com/lakehq/sail/pull/2524) and [#2525](https://github.com/lakehq/sail/pull/2525)).
- Refactored data source and row-level operation internals ([#2417](https://github.com/lakehq/sail/pull/2417) and [#2418](https://github.com/lakehq/sail/pull/2418)).
- Migrated to mimalloc as the memory allocator for the Python package ([#2675](https://github.com/lakehq/sail/pull/2675)).
- Upgraded DataFusion to 55.1.0 ([#2383](https://github.com/lakehq/sail/pull/2383) and [#2599](https://github.com/lakehq/sail/pull/2599)).
- Increased the Rust MSRV to 1.97.1 ([#2523](https://github.com/lakehq/sail/pull/2523)).

### Contributors

Huge thanks to [@zemin-piao](https://github.com/zemin-piao), [@rohankumardubey](https://github.com/rohankumardubey), [@jonasdedden](https://github.com/jonasdedden) (_first-time contributor_), [@ErikBPF](https://github.com/ErikBPF), [@Robin-Everaars](https://github.com/Robin-Everaars), and [@james-willis](https://github.com/james-willis) for your contributions!

## 0.7.1

_August 24, 2026_

- Added support for the Celeborn shuffle backend ([#2378](https://github.com/lakehq/sail/pull/2378), [#2373](https://github.com/lakehq/sail/pull/2373), [#2403](https://github.com/lakehq/sail/pull/2403), [#2415](https://github.com/lakehq/sail/pull/2415), [#2414](https://github.com/lakehq/sail/pull/2414), [#2423](https://github.com/lakehq/sail/pull/2423), [#2442](https://github.com/lakehq/sail/pull/2442), [#2443](https://github.com/lakehq/sail/pull/2443), [#2447](https://github.com/lakehq/sail/pull/2447), [#2465](https://github.com/lakehq/sail/pull/2465), and [#2486](https://github.com/lakehq/sail/pull/2486)).
- Improved Delta Lake integration ([#2231](https://github.com/lakehq/sail/pull/2231), [#2321](https://github.com/lakehq/sail/pull/2321), [#2374](https://github.com/lakehq/sail/pull/2374), [#2450](https://github.com/lakehq/sail/pull/2450), [#2461](https://github.com/lakehq/sail/pull/2461), [#2467](https://github.com/lakehq/sail/pull/2467), [#2475](https://github.com/lakehq/sail/pull/2475), and [#2478](https://github.com/lakehq/sail/pull/2478)).
- Improved Iceberg integration ([#2222](https://github.com/lakehq/sail/pull/2222), [#2297](https://github.com/lakehq/sail/pull/2297), [#2348](https://github.com/lakehq/sail/pull/2348), [#2362](https://github.com/lakehq/sail/pull/2362), [#2402](https://github.com/lakehq/sail/pull/2402), and [#2490](https://github.com/lakehq/sail/pull/2490)).
- Added query optimizer configuration options ([#2451](https://github.com/lakehq/sail/pull/2451)).
- Added support for the `vector_inner_product` SQL function ([#2360](https://github.com/lakehq/sail/pull/2360)).
- Improved Spark compatibility for SQL expressions, SQL functions, and queries ([#2372](https://github.com/lakehq/sail/pull/2372), [#2401](https://github.com/lakehq/sail/pull/2401), [#2405](https://github.com/lakehq/sail/pull/2405), [#2406](https://github.com/lakehq/sail/pull/2406), [#2407](https://github.com/lakehq/sail/pull/2407), [#2408](https://github.com/lakehq/sail/pull/2408), [#2409](https://github.com/lakehq/sail/pull/2409), [#2410](https://github.com/lakehq/sail/pull/2410), [#2411](https://github.com/lakehq/sail/pull/2411), [#2413](https://github.com/lakehq/sail/pull/2413), [#2429](https://github.com/lakehq/sail/pull/2429), [#2430](https://github.com/lakehq/sail/pull/2430), and [#2436](https://github.com/lakehq/sail/pull/2436)).
- Improved performance for SQL functions involving regular expressions ([#2448](https://github.com/lakehq/sail/pull/2448)).
- Migrated system tables to an event-driven design ([#2477](https://github.com/lakehq/sail/pull/2477)).
- Refactored query execution internals ([#2355](https://github.com/lakehq/sail/pull/2355), [#2359](https://github.com/lakehq/sail/pull/2359), [#2397](https://github.com/lakehq/sail/pull/2397), [#2398](https://github.com/lakehq/sail/pull/2398), and [#2399](https://github.com/lakehq/sail/pull/2399)).
- Improved support for Python data sources ([#2371](https://github.com/lakehq/sail/pull/2371) and [#2437](https://github.com/lakehq/sail/pull/2437)).
- Improved support for the Parquet data source ([#2351](https://github.com/lakehq/sail/pull/2351)).
- Improved support for the CSV data source ([#2412](https://github.com/lakehq/sail/pull/2412) and [#2484](https://github.com/lakehq/sail/pull/2484)).
- Improved multipart uploads to object storage ([#2482](https://github.com/lakehq/sail/pull/2482)).
- Fixed an issue with shuffle output mode for scalar subqueries ([#2432](https://github.com/lakehq/sail/pull/2432)).
- Fixed an issue with cache configuration handling ([#2481](https://github.com/lakehq/sail/pull/2481)).
- Improved worker cleanup during shutdown in cluster mode ([#2392](https://github.com/lakehq/sail/pull/2392)).
- Improved task failure reporting in cluster mode ([#2480](https://github.com/lakehq/sail/pull/2480)).

### Contributors

Huge thanks to [@davidlghellin](https://github.com/davidlghellin), [@rohankumardubey](https://github.com/rohankumardubey), [@Robin-Everaars](https://github.com/Robin-Everaars), [@jaideeppyne](https://github.com/jaideeppyne) (_first-time contributor_), [@radmirnovii](https://github.com/radmirnovii), [@maxvwa](https://github.com/maxvwa) (_first-time contributor_), [@weixiuli](https://github.com/weixiuli), and [@ErikBPF](https://github.com/ErikBPF) (_first-time contributor_) for your contributions!

## 0.7.0

_August 3, 2026_

- Added support for Spark 4.2 ([#2289](https://github.com/lakehq/sail/pull/2289) and [#2334](https://github.com/lakehq/sail/pull/2334)).
- Added support for version-aware Spark configuration ([#2296](https://github.com/lakehq/sail/pull/2296)).
- Added support for `DataFrame.checkpoint()` in the Spark DataFrame API ([#2270](https://github.com/lakehq/sail/pull/2270)).
- Added support for storage-backed shuffles ([#2232](https://github.com/lakehq/sail/pull/2232), [#2341](https://github.com/lakehq/sail/pull/2341), and [#2347](https://github.com/lakehq/sail/pull/2347)).
- Added heartbeat support in the Spark Connect server for command execution ([#2323](https://github.com/lakehq/sail/pull/2323)).
- Improved distributed processing internals ([#2253](https://github.com/lakehq/sail/pull/2253), [#2269](https://github.com/lakehq/sail/pull/2269), [#2329](https://github.com/lakehq/sail/pull/2329), [#2327](https://github.com/lakehq/sail/pull/2327), and [#2326](https://github.com/lakehq/sail/pull/2326)).
- Added projection pushdown support for explicit repartitioning ([#2183](https://github.com/lakehq/sail/pull/2183)).
- Improved the performance of queries involving common aggregation expressions ([#2244](https://github.com/lakehq/sail/pull/2244)).
- Added support for the `DataFrame.inputFiles()` method in the Spark DataFrame API ([#2239](https://github.com/lakehq/sail/pull/2239)).
- Improved Delta Lake integration ([#2324](https://github.com/lakehq/sail/pull/2324), [#2266](https://github.com/lakehq/sail/pull/2266), [#2263](https://github.com/lakehq/sail/pull/2263), and [#1654](https://github.com/lakehq/sail/pull/1654)).
- Improved Iceberg integration ([#2292](https://github.com/lakehq/sail/pull/2292), [#2274](https://github.com/lakehq/sail/pull/2274), and [#2229](https://github.com/lakehq/sail/pull/2229)).
- Added support for bearer token files for the Iceberg REST catalog ([#2288](https://github.com/lakehq/sail/pull/2288)).
- Improved Hive Metastore integration ([#2230](https://github.com/lakehq/sail/pull/2230)).
- Added support for explicit AWS Glue catalog IDs ([#2285](https://github.com/lakehq/sail/pull/2285)).
- Added support for accessing Aliyun OSS S3-compatible endpoints via `oss://` and `https://` URLs ([#2283](https://github.com/lakehq/sail/pull/2283)).
- Improved datetime format handling for better parity with the Java implementation ([#2099](https://github.com/lakehq/sail/pull/2099) and [#2322](https://github.com/lakehq/sail/pull/2322)).
- Added support for the `pathGlobFilter` option for all file data sources ([#2284](https://github.com/lakehq/sail/pull/2284)).
- Added support for the `from_xml` SQL function ([#2098](https://github.com/lakehq/sail/pull/2098)).
- Improved the following SQL functions ([#2303](https://github.com/lakehq/sail/pull/2303), [#2255](https://github.com/lakehq/sail/pull/2255), [#2260](https://github.com/lakehq/sail/pull/2260), [#2254](https://github.com/lakehq/sail/pull/2254), [#2238](https://github.com/lakehq/sail/pull/2238), [#2190](https://github.com/lakehq/sail/pull/2190), [#2233](https://github.com/lakehq/sail/pull/2233), [#1729](https://github.com/lakehq/sail/pull/1729), [#2157](https://github.com/lakehq/sail/pull/2157), [#2272](https://github.com/lakehq/sail/pull/2272), and [#2312](https://github.com/lakehq/sail/pull/2312)):
  - `arrays_zip`
  - `bit_length`
  - `char_length`
  - `character_length`
  - `ceil`
  - `concat_ws`
  - `count_min_sketch`
  - `exists`
  - `floor`
  - `forall`
  - `from_csv`
  - `hll_sketch_agg`
  - `len`
  - `length`
  - `next_day`
  - `octet_length`
  - `regexp_replace`
  - `schema_of_csv`
  - `schema_of_json`
  - `schema_of_variant`
  - `schema_of_variant_agg`
  - `theta_sketch_agg`
  - `to_csv`
  - `to_xml`
- Improved ordering semantics for aggregate and window functions ([#2228](https://github.com/lakehq/sail/pull/2228)).
- Improved the memory catalog by requiring `CASCADE` when dropping non-empty databases ([#2336](https://github.com/lakehq/sail/pull/2336)).
- Improved OpenAPI client implementations for catalogs ([#2215](https://github.com/lakehq/sail/pull/2215), [#2226](https://github.com/lakehq/sail/pull/2226), and [#2227](https://github.com/lakehq/sail/pull/2227)).
- Upgraded DataFusion to 54.1.0 ([#2293](https://github.com/lakehq/sail/pull/2293)).
- Migrated to Rust edition 2024 and increased the MSRV to 1.96.0 ([#2208](https://github.com/lakehq/sail/pull/2208) and [#2224](https://github.com/lakehq/sail/pull/2224)).

### Breaking Changes

- The OpenTelemetry OTLP exporter configuration options were renamed from `telemetry.otlp_*` to `telemetry.exporter.otlp.*` ([#2340](https://github.com/lakehq/sail/pull/2340)).
- The Parquet `extension` and `fileExtension` data source options were removed. Use `pathGlobFilter` to select files with non-standard suffixes ([#2330](https://github.com/lakehq/sail/pull/2330)).

### Contributors

Huge thanks to [@davidlghellin](https://github.com/davidlghellin), [@rohankumardubey](https://github.com/rohankumardubey) (_first-time contributor_), [@twsl](https://github.com/twsl), [@zemin-piao](https://github.com/zemin-piao), [@anarefolio](https://github.com/anarefolio), [@santosh-d3vpl3x](https://github.com/santosh-d3vpl3x), [@Robin-Everaars](https://github.com/Robin-Everaars) (_first-time contributor_), [@fangchenli](https://github.com/fangchenli) (_first-time contributor_), [@weixiuli](https://github.com/weixiuli) (_first-time contributor_), [@nis12ram](https://github.com/nis12ram), and [@ShiroKSH](https://github.com/ShiroKSH) (_first-time contributor_) for your contributions!

## 0.6.6

_July 7, 2026_

- Improved distributed query execution and fixed a few issues around query plans in cluster mode ([#2171](https://github.com/lakehq/sail/pull/2171), [#2182](https://github.com/lakehq/sail/pull/2182), [#2191](https://github.com/lakehq/sail/pull/2191), [#2192](https://github.com/lakehq/sail/pull/2192), [#2194](https://github.com/lakehq/sail/pull/2194), [#2199](https://github.com/lakehq/sail/pull/2199), [#2200](https://github.com/lakehq/sail/pull/2200), [#2201](https://github.com/lakehq/sail/pull/2201), and [#2207](https://github.com/lakehq/sail/pull/2207)).
- Improved Delta Lake integration ([#2195](https://github.com/lakehq/sail/pull/2195)).
- Added support for the `SHOW FUNCTIONS` and `DESCRIBE FUNCTION` SQL statements ([#2151](https://github.com/lakehq/sail/pull/2151)).
- Added support for recovering Python data source options from table properties ([#2203](https://github.com/lakehq/sail/pull/2203)).
- Improved the `PIVOT` clause in SQL queries ([#2197](https://github.com/lakehq/sail/pull/2197)).
- Improved the following SQL functions ([#2158](https://github.com/lakehq/sail/pull/2158), [#2174](https://github.com/lakehq/sail/pull/2174), [#2175](https://github.com/lakehq/sail/pull/2175), [#2180](https://github.com/lakehq/sail/pull/2180), [#2187](https://github.com/lakehq/sail/pull/2187), [#2188](https://github.com/lakehq/sail/pull/2188), [#2189](https://github.com/lakehq/sail/pull/2189), [#2196](https://github.com/lakehq/sail/pull/2196), [#2197](https://github.com/lakehq/sail/pull/2197), and [#2204](https://github.com/lakehq/sail/pull/2204)):
  - `base64`
  - `bin`
  - `bround`
  - `collect_list`
  - `collect_set`
  - `concat`
  - `concat_ws`
  - `decode`
  - `encode`
  - `from_json`
  - `make_timestamp_ntz`
  - `make_ym_interval`
  - `schema_of_variant`
  - `struct`
  - `time_diff`
  - `to_csv`
  - `to_json`
  - `unbase64`

### Contributors

Huge thanks to [@davidlghellin](https://github.com/davidlghellin) for your contributions!

## 0.6.5

_June 29, 2026_

- Improved Delta Lake integration ([#1957](https://github.com/lakehq/sail/pull/1957), [#2097](https://github.com/lakehq/sail/pull/2097), [#2078](https://github.com/lakehq/sail/pull/2078), [#2110](https://github.com/lakehq/sail/pull/2110), [#2122](https://github.com/lakehq/sail/pull/2122), and [#2148](https://github.com/lakehq/sail/pull/2148)).
- Improved Iceberg integration ([#1929](https://github.com/lakehq/sail/pull/1929), [#2097](https://github.com/lakehq/sail/pull/2097), [#2078](https://github.com/lakehq/sail/pull/2078), [#2119](https://github.com/lakehq/sail/pull/2119), and [#2134](https://github.com/lakehq/sail/pull/2134)).
- Improved the OneLake catalog by supporting its Unity Catalog and Iceberg REST endpoints and supporting more authentication methods ([#2141](https://github.com/lakehq/sail/pull/2141)).
- Fixed an issue with column default metadata handling for the Hive Metastore catalog ([#2058](https://github.com/lakehq/sail/pull/2058)).
- Improved the internals for data sources ([#2047](https://github.com/lakehq/sail/pull/2047), [#2050](https://github.com/lakehq/sail/pull/2050), [#2069](https://github.com/lakehq/sail/pull/2069), [#2070](https://github.com/lakehq/sail/pull/2070), and [#2077](https://github.com/lakehq/sail/pull/2077)).
- Added support for various write modes for file-based data sources ([#2053](https://github.com/lakehq/sail/pull/2053) and [#2068](https://github.com/lakehq/sail/pull/2068)).
- Added support for the `USING` clause to create writable temporary views for data sources ([#2059](https://github.com/lakehq/sail/pull/2059)).
- Added support for Parquet content-defined chunking options ([#2125](https://github.com/lakehq/sail/pull/2125)).
- Added support for the `PIVOT` clause in SQL and the `pivot()` method in the Spark DataFrame API ([#2120](https://github.com/lakehq/sail/pull/2120) and [#2138](https://github.com/lakehq/sail/pull/2138)).
- Added support for named window clauses in SQL ([#2039](https://github.com/lakehq/sail/pull/2039)).
- Added support for the following SQL functions ([#2032](https://github.com/lakehq/sail/pull/2032), [#2006](https://github.com/lakehq/sail/pull/2006), [#2063](https://github.com/lakehq/sail/pull/2063), [#2094](https://github.com/lakehq/sail/pull/2094), [#2054](https://github.com/lakehq/sail/pull/2054), [#2057](https://github.com/lakehq/sail/pull/2057), [#2103](https://github.com/lakehq/sail/pull/2103), [#2106](https://github.com/lakehq/sail/pull/2106), [#2109](https://github.com/lakehq/sail/pull/2109), [#2123](https://github.com/lakehq/sail/pull/2123), and [#2127](https://github.com/lakehq/sail/pull/2127)):
  - `aggregate`
  - `exists`
  - `filter`
  - `forall`
  - `transform`
  - `to_char`
  - `to_xml`
  - `to_varchar`
  - `try_to_time`
  - `window`
  - `window_time`
- Improved the following SQL functions ([#1891](https://github.com/lakehq/sail/pull/1891), [#1962](https://github.com/lakehq/sail/pull/1962), [#2019](https://github.com/lakehq/sail/pull/2019), [#2028](https://github.com/lakehq/sail/pull/2028), [#2030](https://github.com/lakehq/sail/pull/2030), [#2031](https://github.com/lakehq/sail/pull/2031), [#2040](https://github.com/lakehq/sail/pull/2040), [#2054](https://github.com/lakehq/sail/pull/2054), [#2074](https://github.com/lakehq/sail/pull/2074), [#2082](https://github.com/lakehq/sail/pull/2082), [#2086](https://github.com/lakehq/sail/pull/2086), [#2094](https://github.com/lakehq/sail/pull/2094), [#2095](https://github.com/lakehq/sail/pull/2095), [#2100](https://github.com/lakehq/sail/pull/2100), [#2104](https://github.com/lakehq/sail/pull/2104), [#2121](https://github.com/lakehq/sail/pull/2121), [#2130](https://github.com/lakehq/sail/pull/2130), [#2142](https://github.com/lakehq/sail/pull/2142), and [#1225](https://github.com/lakehq/sail/pull/1225)):
  - `array_position`
  - `array_sort`
  - `bin`
  - `concat`
  - `concat_ws`
  - `get_json_object`
  - `hll_sketch_agg`
  - `hll_union`
  - `hll_union_agg`
  - `inline`
  - `inline_outer`
  - `kurtosis`
  - `map_entries`
  - `mode`
  - `negative`
  - `percentile_disc`
  - `regr_avgx`
  - `regr_avgy`
  - `regr_count`
  - `regr_intercept`
  - `regr_r2`
  - `regr_slope`
  - `regr_sxx`
  - `regr_sxy`
  - `regr_syy`
  - `regexp_extract`
  - `schema_of_json`
  - `skewness`
  - `timestampadd`
  - `theta_sketch_agg`
  - `theta_union`
  - `theta_union_agg`
  - `to_number`
  - `to_time`
  - `to_timestamp`
  - `try_to_timestamp`
  - `xxhash64`
- Improved variant data type handling ([#2142](https://github.com/lakehq/sail/pull/2142)).
- Improved column handling in the Spark DataFrame API ([#2142](https://github.com/lakehq/sail/pull/2142)).
- Added support for the `?` parameter marker in SQL queries ([#2142](https://github.com/lakehq/sail/pull/2142)).
- Improved Spark compatibility for `EXPLAIN` output ([#2114](https://github.com/lakehq/sail/pull/2114)).
- Fixed an issue with case-insensitive function name matching ([#2131](https://github.com/lakehq/sail/pull/2131)).
- Fixed an issue where pending tasks could fail while workers were still launching ([#2081](https://github.com/lakehq/sail/pull/2081)).
- Upgraded DataFusion to 54.0.0 and Arrow to 58.3.0 ([#1956](https://github.com/lakehq/sail/pull/1956), [#2065](https://github.com/lakehq/sail/pull/2065), and [#2066](https://github.com/lakehq/sail/pull/2066)).

### Contributors

Huge thanks to [@davidlghellin](https://github.com/davidlghellin), [@anarefolio](https://github.com/anarefolio), [@twsl](https://github.com/twsl), [@nis12ram](https://github.com/nis12ram), [@zemin-piao](https://github.com/zemin-piao), [@radmirnovii](https://github.com/radmirnovii) (_first-time contributor_), [@benzsevern](https://github.com/benzsevern) (_first-time contributor_), and [@ctydw123](https://github.com/ctydw123) (_first-time contributor_) for your contributions!

## 0.6.4

_June 6, 2026_

- Improved Delta Lake integration ([#1966](https://github.com/lakehq/sail/pull/1966), [#1992](https://github.com/lakehq/sail/pull/1992), [#1993](https://github.com/lakehq/sail/pull/1993), [#2004](https://github.com/lakehq/sail/pull/2004), [#2007](https://github.com/lakehq/sail/pull/2007), [#2015](https://github.com/lakehq/sail/pull/2015), and [#2020](https://github.com/lakehq/sail/pull/2020)).
- Improved Iceberg integration ([#2021](https://github.com/lakehq/sail/pull/2021)).
- Improved physical execution for the `coalesce()` and `repartition()` methods in the Spark DataFrame API ([#1856](https://github.com/lakehq/sail/pull/1856), [#1999](https://github.com/lakehq/sail/pull/1999), and [#2037](https://github.com/lakehq/sail/pull/2037)).
- Added iterator UDF support for the `applyInArrow()` and `applyInPandas()` methods in the Spark DataFrame API ([#1763](https://github.com/lakehq/sail/pull/1763)).
- Improved the join reorder optimizer ([#1954](https://github.com/lakehq/sail/pull/1954)).
- Added support for the following SQL functions ([#1919](https://github.com/lakehq/sail/pull/1919), [#2012](https://github.com/lakehq/sail/pull/2012), [#1636](https://github.com/lakehq/sail/pull/1636), [#2017](https://github.com/lakehq/sail/pull/2017), [#1982](https://github.com/lakehq/sail/pull/1982), and [#1971](https://github.com/lakehq/sail/pull/1971)):
  - `to_csv`
  - `try_parse_json`
  - `grouping_id`
  - `timestamp_diff`
  - `count_min_sketch`
  - `hll_sketch_agg`
  - `hll_union_agg`
  - `hll_sketch_estimate`
  - `hll_union`
  - `theta_difference`
  - `theta_intersection`
  - `theta_intersection_agg`
  - `theta_sketch_agg`
  - `theta_union_agg`
  - `theta_sketch_estimate`
  - `theta_union`
- Improved the following SQL functions ([#1979](https://github.com/lakehq/sail/pull/1979), [#1964](https://github.com/lakehq/sail/pull/1964), [#1977](https://github.com/lakehq/sail/pull/1977), [#1968](https://github.com/lakehq/sail/pull/1968), [#1961](https://github.com/lakehq/sail/pull/1961), [#1983](https://github.com/lakehq/sail/pull/1983), [#2027](https://github.com/lakehq/sail/pull/2027), [#2025](https://github.com/lakehq/sail/pull/2025), and [#2033](https://github.com/lakehq/sail/pull/2033)):
  - `assert_true`
  - `variant_get`
  - `try_variant_get`
  - `parse_json`
  - `regexp_extract_all`
  - `startswith`
  - `endswith`
  - `randn`
  - `randstr`
  - `array_intersect`
  - `sort_array`
  - `pmod`
  - `to_date`
- Improved datetime exception handling ([#1970](https://github.com/lakehq/sail/pull/1970)).
- Improved the performance of datetime formatting string parsing ([#1925](https://github.com/lakehq/sail/pull/1925)).
- Improved complex type and nullability handling logic ([#1950](https://github.com/lakehq/sail/pull/1950)).
- Added support for referring to nested struct fields within arrays ([#2029](https://github.com/lakehq/sail/pull/2029)).
- Fixed an issue with rendering the `TIME` data type as strings ([#1978](https://github.com/lakehq/sail/pull/1978)).
- Fixed an issue with the partitioning logic for Python data sources ([#1934](https://github.com/lakehq/sail/pull/1934)).
- Improved the internals for data sources and file listing ([#1877](https://github.com/lakehq/sail/pull/1877), [#2003](https://github.com/lakehq/sail/pull/2003), and [#2009](https://github.com/lakehq/sail/pull/2009)).
- Improved the internals for Hive Metastore support ([#1990](https://github.com/lakehq/sail/pull/1990)).
- Improved the internals for Arrow extension types ([#1958](https://github.com/lakehq/sail/pull/1958)).
- Improved the internals for user-defined types and column metadata ([#1938](https://github.com/lakehq/sail/pull/1938)).

### Contributors

Huge thanks to [@davidlghellin](https://github.com/davidlghellin), [@twsl](https://github.com/twsl), [@anarefolio](https://github.com/anarefolio), [@CoderHariswar](https://github.com/CoderHariswar), and [@nis12ram](https://github.com/nis12ram) (_first-time contributor_) for your contributions!

## 0.6.3

_May 21, 2026_

- Improved Delta Lake integration ([#1836](https://github.com/lakehq/sail/pull/1836), [#1854](https://github.com/lakehq/sail/pull/1854), [#1855](https://github.com/lakehq/sail/pull/1855), [#1870](https://github.com/lakehq/sail/pull/1870), and [#1878](https://github.com/lakehq/sail/pull/1878)).
- Improved Iceberg integration ([#1822](https://github.com/lakehq/sail/pull/1822) and [#1836](https://github.com/lakehq/sail/pull/1836)).
- Added caching support for catalog listing operations ([#1886](https://github.com/lakehq/sail/pull/1886)).
- Improved Iceberg REST catalog support ([#1867](https://github.com/lakehq/sail/pull/1867), [#1871](https://github.com/lakehq/sail/pull/1871), and [#1920](https://github.com/lakehq/sail/pull/1920)).
- Improved Hive Metastore catalog support ([#1865](https://github.com/lakehq/sail/pull/1865)).
- Fixed issues with catalog providers ([#1905](https://github.com/lakehq/sail/pull/1905), [#1904](https://github.com/lakehq/sail/pull/1904), [#1924](https://github.com/lakehq/sail/pull/1924), and [#1939](https://github.com/lakehq/sail/pull/1939)).
- Added support for the `noop` data source for writing ([#1918](https://github.com/lakehq/sail/pull/1918)).
- Added support for removing Kubernetes worker pods when a session ends ([#1933](https://github.com/lakehq/sail/pull/1933)).
- Added support for the following SQL functions ([#1829](https://github.com/lakehq/sail/pull/1829) and [#1897](https://github.com/lakehq/sail/pull/1897)):
  - `variant_explode`
  - `variant_explode_outer`
  - `json_tuple`
- Improved the following SQL functions ([#1769](https://github.com/lakehq/sail/pull/1769), [#1802](https://github.com/lakehq/sail/pull/1802), [#1830](https://github.com/lakehq/sail/pull/1830), [#1843](https://github.com/lakehq/sail/pull/1843), [#1844](https://github.com/lakehq/sail/pull/1844), [#1845](https://github.com/lakehq/sail/pull/1845), [#1866](https://github.com/lakehq/sail/pull/1866), [#1873](https://github.com/lakehq/sail/pull/1873), [#1879](https://github.com/lakehq/sail/pull/1879), [#1881](https://github.com/lakehq/sail/pull/1881), [#1884](https://github.com/lakehq/sail/pull/1884), [#1898](https://github.com/lakehq/sail/pull/1898), [#1906](https://github.com/lakehq/sail/pull/1906), [#1913](https://github.com/lakehq/sail/pull/1913), [#1915](https://github.com/lakehq/sail/pull/1915), [#1935](https://github.com/lakehq/sail/pull/1935), and [#1936](https://github.com/lakehq/sail/pull/1936)):
  - `abs`
  - `arrays_zip`
  - `base64`
  - `unbase64`
  - `bin`
  - `coalesce`
  - `concat`
  - `from_csv`
  - `from_json`
  - `convert_timezone`
  - `from_utc_timestamp`
  - `to_utc_timestamp`
  - `make_timestamp`
  - `make_timestamp_ltz`
  - `make_timestamp_ntz`
  - `try_make_timestamp`
  - `try_make_timestamp_ltz`
  - `try_make_timestamp_ntz`
  - `to_timestamp`
  - `to_timestamp_ntz`
  - `monotonically_increasing_id`
  - `spark_partition_id`
  - `year`
  - `floor`
  - `ceil`
  - `ntile`
  - `try_to_number`
  - `to_number`
- Fixed an issue with the `withMetadata()` method in the Spark DataFrame API to override metadata instead of merging it ([#1816](https://github.com/lakehq/sail/pull/1816)).
- Fixed an issue with schema handling in map partitions for PySpark UDFs ([#1949](https://github.com/lakehq/sail/pull/1949)).
- Fixed an issue with large gRPC error messages causing metadata size overflow ([#1859](https://github.com/lakehq/sail/pull/1859)).
- Added support for large query plans by removing the protocol buffers recursion limit ([#1835](https://github.com/lakehq/sail/pull/1835)).
- Improved the internals for data sources ([#1869](https://github.com/lakehq/sail/pull/1869) and [#1874](https://github.com/lakehq/sail/pull/1874)).
- Improved error messages for the JDBC data source ([#1928](https://github.com/lakehq/sail/pull/1928)).

### Contributors

Huge thanks to [@davidlghellin](https://github.com/davidlghellin), [@santosh-d3vpl3x](https://github.com/santosh-d3vpl3x), [@twsl](https://github.com/twsl), [@kentkr](https://github.com/kentkr), [@aminebizid](https://github.com/aminebizid) (_first-time contributor_), [@anarefolio](https://github.com/anarefolio) (_first-time contributor_), and [@CoderHariswar](https://github.com/CoderHariswar) (_first-time contributor_) for your contributions!

## 0.6.2

_May 5, 2026_

- Improved handling for `OPTIONS` and `TBLPROPERTIES` clauses in SQL statements ([#1795](https://github.com/lakehq/sail/pull/1795)).
- Added support for deletion vectors in merge operations for Delta Lake ([#1809](https://github.com/lakehq/sail/pull/1809)).
- Improved partition pruning for Iceberg ([#1794](https://github.com/lakehq/sail/pull/1794)).
- Improved checkpointing for Delta Lake ([#1796](https://github.com/lakehq/sail/pull/1796)).
- Improved operation metrics reporting for Delta Lake ([#1761](https://github.com/lakehq/sail/pull/1761)).
- Added support for non-standard file extensions when reading files ([#1786](https://github.com/lakehq/sail/pull/1786) and [#1825](https://github.com/lakehq/sail/pull/1825)).
- Added support for registering Python UDAFs as window functions ([#1832](https://github.com/lakehq/sail/pull/1832)).
- Added support for the following SQL functions ([#1818](https://github.com/lakehq/sail/pull/1818), [#1804](https://github.com/lakehq/sail/pull/1804), and [#1074](https://github.com/lakehq/sail/pull/1074)):
  - `from_json`
  - `bitmap_and_agg`
  - `uniform`
- Improved the following SQL functions ([#1797](https://github.com/lakehq/sail/pull/1797) and [#1821](https://github.com/lakehq/sail/pull/1821)):
  - `last_day`
  - `from_csv`

### Contributors

Huge thanks to [@davidlghellin](https://github.com/davidlghellin), [@Shaked98](https://github.com/Shaked98) (_first-time contributor_), and [@twsl](https://github.com/twsl) (_first-time contributor_) for your contributions!

## 0.6.1

_April 28, 2026_

- Added the Hive Metastore catalog provider with high availability and Kerberos authentication support ([#1768](https://github.com/lakehq/sail/pull/1768)).
- Improved Delta Lake integration ([#1669](https://github.com/lakehq/sail/pull/1669), [#1673](https://github.com/lakehq/sail/pull/1673), [#1675](https://github.com/lakehq/sail/pull/1675), [#1701](https://github.com/lakehq/sail/pull/1701), [#1708](https://github.com/lakehq/sail/pull/1708), [#1752](https://github.com/lakehq/sail/pull/1752), and [#1793](https://github.com/lakehq/sail/pull/1793)).
- Improved Iceberg integration ([#1674](https://github.com/lakehq/sail/pull/1674)).
- Added support for the `analyze` method in Python UDTFs for dynamic return type inference ([#1740](https://github.com/lakehq/sail/pull/1740)).
- Added support for escape characters in `LIKE` and `ILIKE` expressions ([#1718](https://github.com/lakehq/sail/pull/1718)).
- Added support for the following SQL functions ([#1635](https://github.com/lakehq/sail/pull/1635), [#1640](https://github.com/lakehq/sail/pull/1640), [#1707](https://github.com/lakehq/sail/pull/1707), [#1727](https://github.com/lakehq/sail/pull/1727), [#1739](https://github.com/lakehq/sail/pull/1739), [#1780](https://github.com/lakehq/sail/pull/1780), [#1784](https://github.com/lakehq/sail/pull/1784), and [#1792](https://github.com/lakehq/sail/pull/1792)):
  - `product`
  - `quote`
  - `schema_of_csv`
  - `schema_of_variant_agg`
  - `spark_partition_id`
  - `time`
  - `to_variant_object`
- Improved the following SQL functions ([#1511](https://github.com/lakehq/sail/pull/1511), [#1717](https://github.com/lakehq/sail/pull/1717), [#1719](https://github.com/lakehq/sail/pull/1719), [#1722](https://github.com/lakehq/sail/pull/1722), [#1743](https://github.com/lakehq/sail/pull/1743), and [#1775](https://github.com/lakehq/sail/pull/1775)):
  - `arrays_zip`
  - `date_trunc`
  - `last_day`
  - `levenshtein`
  - `next_day`
  - `concat_ws`
- Fixed issues with the `fillna()` and `withColumn()` methods in the Spark DataFrame API ([#1775](https://github.com/lakehq/sail/pull/1775)).
- Fixed an issue with Python UDF usage in join conditions ([#1694](https://github.com/lakehq/sail/pull/1694)).
- Fixed issues with persistent views in the catalog ([#1686](https://github.com/lakehq/sail/pull/1686) and [#1738](https://github.com/lakehq/sail/pull/1738)).
- Fixed issues with Spark Connect compatibility ([#1687](https://github.com/lakehq/sail/pull/1687), [#1688](https://github.com/lakehq/sail/pull/1688), [#1696](https://github.com/lakehq/sail/pull/1696), and [#1756](https://github.com/lakehq/sail/pull/1756)).
- Fixed an issue with file extension matching for listing table formats ([#1807](https://github.com/lakehq/sail/pull/1807)).
- Improved the internals of catalogs and data sources ([#1746](https://github.com/lakehq/sail/pull/1746) and [#1788](https://github.com/lakehq/sail/pull/1788)).

### Contributors

Huge thanks to [@davidlghellin](https://github.com/davidlghellin) and [@santosh-d3vpl3x](https://github.com/santosh-d3vpl3x) for your contributions!

## 0.6.0

_April 14, 2026_

- Added support for the Arrow Flight SQL server ([#1226](https://github.com/lakehq/sail/pull/1226), [#1632](https://github.com/lakehq/sail/pull/1632), and [#1644](https://github.com/lakehq/sail/pull/1644)).
- Added support for the `VARIANT` data type ([#1142](https://github.com/lakehq/sail/pull/1142)).
- Added support for lateral joins in SQL queries ([#1565](https://github.com/lakehq/sail/pull/1565)).
- Added support for Arrow-native PySpark UDFs and keyword arguments for PySpark UDFs and UDTFs ([#1519](https://github.com/lakehq/sail/pull/1519), [#1648](https://github.com/lakehq/sail/pull/1648), and [#1660](https://github.com/lakehq/sail/pull/1660)).
- Added the `vortex` Python data source ([#1363](https://github.com/lakehq/sail/pull/1363)).
- Added SQL time travel support for Delta Lake and Iceberg via SQL syntax ([#1543](https://github.com/lakehq/sail/pull/1543)).
- Improved Delta Lake integration ([#1541](https://github.com/lakehq/sail/pull/1541), [#1557](https://github.com/lakehq/sail/pull/1557), [#1577](https://github.com/lakehq/sail/pull/1577), [#1590](https://github.com/lakehq/sail/pull/1590), [#1597](https://github.com/lakehq/sail/pull/1597), and [#1629](https://github.com/lakehq/sail/pull/1629)).
- Improved the internals of data source options ([#1596](https://github.com/lakehq/sail/pull/1596), [#1598](https://github.com/lakehq/sail/pull/1598), [#1623](https://github.com/lakehq/sail/pull/1623), and [#1633](https://github.com/lakehq/sail/pull/1633)).
- Improved the internals of file writers ([#1552](https://github.com/lakehq/sail/pull/1552) and [#1556](https://github.com/lakehq/sail/pull/1556)).
- Added support for persistent views in the catalog ([#1583](https://github.com/lakehq/sail/pull/1583)).
- Added support for the following SQL functions ([#1142](https://github.com/lakehq/sail/pull/1142), [#1540](https://github.com/lakehq/sail/pull/1540), [#1570](https://github.com/lakehq/sail/pull/1570), [#1572](https://github.com/lakehq/sail/pull/1572), [#1587](https://github.com/lakehq/sail/pull/1587), [#1592](https://github.com/lakehq/sail/pull/1592), [#1620](https://github.com/lakehq/sail/pull/1620), [#1634](https://github.com/lakehq/sail/pull/1634), and [#1637](https://github.com/lakehq/sail/pull/1637)):
  - `is_variant_null`
  - `parse_json`
  - `try_variant_get`
  - `schema_of_json`
  - `schema_of_variant`
  - `regexp_extract_all`
  - `sentences`
  - `variant_get`
  - `variant_to_json`
  - `xpath`
  - `xpath_boolean`
  - `xpath_double`
  - `xpath_float`
  - `xpath_int`
  - `xpath_long`
  - `xpath_number`
  - `xpath_short`
  - `xpath_string`
  - `bitmap_construct_agg`
  - `bitmap_or_agg`
- Improved the following SQL functions ([#1524](https://github.com/lakehq/sail/pull/1524), [#1585](https://github.com/lakehq/sail/pull/1585), [#1603](https://github.com/lakehq/sail/pull/1603), [#1605](https://github.com/lakehq/sail/pull/1605), and [#1606](https://github.com/lakehq/sail/pull/1606)):
  - `array_compact`
  - `position`
  - `substring`
  - `substr`
  - `to_json`
- Added support for the `OR REPLACE` clause in the `CREATE TABLE ... AS SELECT ...` statement ([#1619](https://github.com/lakehq/sail/pull/1619)).
- Improved SQL statements for table introspection ([#1612](https://github.com/lakehq/sail/pull/1612)).
- Fixed an issue with JVM Spark Connect client compatibility ([#1549](https://github.com/lakehq/sail/pull/1549)).
- Fixed an issue with `PARTITIONED BY` handling for the `CREATE TABLE` statement ([#1589](https://github.com/lakehq/sail/pull/1589)).
- Fixed an issue with column qualifier loss after `withColumn()` on an aliased DataFrame ([#1614](https://github.com/lakehq/sail/pull/1614)).
- Fixed an issue with the `inferSchema` option in the CSV data source reader ([#1571](https://github.com/lakehq/sail/pull/1571)).
- Improved catalog error messages ([#1665](https://github.com/lakehq/sail/pull/1665) and [#1667](https://github.com/lakehq/sail/pull/1667)).

### Breaking Changes

The `runtime.enable_secondary` configuration option was removed ([#1575](https://github.com/lakehq/sail/pull/1575) and [#1627](https://github.com/lakehq/sail/pull/1627)). We now always use separate Tokio runtimes for compute and IO operations.

### Contributors

Huge thanks to [@davidlghellin](https://github.com/davidlghellin), [@tamirkifle](https://github.com/tamirkifle), [@wudihero2](https://github.com/wudihero2), [@kentkr](https://github.com/kentkr) (_first-time contributor_), and [@rafafrdz](https://github.com/rafafrdz) for your contributions!

## 0.5.3

_March 21, 2026_

- Added a CLI command to run PySpark scripts ([#1535](https://github.com/lakehq/sail/pull/1535)).
- Added a system table to expose the application configuration ([#1464](https://github.com/lakehq/sail/pull/1464)).
- Added support for emitting execution metrics on a configured interval ([#1465](https://github.com/lakehq/sail/pull/1465)).
- Added support for resolving the default table location using the database location ([#1492](https://github.com/lakehq/sail/pull/1492)).
- Improved Delta Lake integration ([#1346](https://github.com/lakehq/sail/pull/1346), [#1461](https://github.com/lakehq/sail/pull/1461), [#1477](https://github.com/lakehq/sail/pull/1477), [#1500](https://github.com/lakehq/sail/pull/1500), [#1504](https://github.com/lakehq/sail/pull/1504), [#1530](https://github.com/lakehq/sail/pull/1530), [#1532](https://github.com/lakehq/sail/pull/1532), and [#1534](https://github.com/lakehq/sail/pull/1534)).
- Improved Iceberg integration ([#1183](https://github.com/lakehq/sail/pull/1183) and [#1512](https://github.com/lakehq/sail/pull/1512)).
- Improved the internals of catalog management ([#1466](https://github.com/lakehq/sail/pull/1466), [#1471](https://github.com/lakehq/sail/pull/1471), and [#1479](https://github.com/lakehq/sail/pull/1479)).
- Added support for the following SQL functions ([#1470](https://github.com/lakehq/sail/pull/1470)):
  - `make_time`
  - `time_diff`
  - `time_trunc`
- Improved the following SQL functions ([#1517](https://github.com/lakehq/sail/pull/1517) and [#1536](https://github.com/lakehq/sail/pull/1536)):
  - `soundex`
  - `array_min`
  - `array_max`
- Added support for the `path` option when using the `save()` method in the Spark DataFrame writer ([#1533](https://github.com/lakehq/sail/pull/1533)).
- Improved namespace handling for catalog providers ([#1484](https://github.com/lakehq/sail/pull/1484)).
- Fixed an issue with `COUNT(DISTINCT *)` in SQL queries ([#1394](https://github.com/lakehq/sail/pull/1394)).
- Fixed an issue with non-literal expressions in window `RANGE` frame boundaries ([#1482](https://github.com/lakehq/sail/pull/1482)).
- Fixed issues with using SQL queries with Python data sources ([#1469](https://github.com/lakehq/sail/pull/1469)).
- Fixed an issue with the `saveAsTable()` method when using `mode="append"` for non-existing tables in the Spark DataFrame API ([#1525](https://github.com/lakehq/sail/pull/1525)).
- Fixed the SQL syntax for the `CREATE DATABASE` statement ([#1480](https://github.com/lakehq/sail/pull/1480)).
- Fixed an issue with large gRPC error messages ([#1488](https://github.com/lakehq/sail/pull/1488)).
- Fixed issues in the query planner ([#1473](https://github.com/lakehq/sail/pull/1473) and [#1483](https://github.com/lakehq/sail/pull/1483)).

### Contributors

Huge thanks to [@davidlghellin](https://github.com/davidlghellin) and [@tamirkifle](https://github.com/tamirkifle) for your contributions!

## 0.5.2

_March 2, 2026_

- Added support for the `TIME` data type for Spark 4.0 ([#1358](https://github.com/lakehq/sail/pull/1358)).
- Added writer support and improved reader support in the Python Data Source API ([#1378](https://github.com/lakehq/sail/pull/1378) and [#1438](https://github.com/lakehq/sail/pull/1438)).
- Added support for the JDBC data source ([#1379](https://github.com/lakehq/sail/pull/1379), [#1389](https://github.com/lakehq/sail/pull/1389), and [#1446](https://github.com/lakehq/sail/pull/1446)).
- Added support for the `SELECT * FROM <format>.<path>` SQL query syntax ([#1439](https://github.com/lakehq/sail/pull/1439)).
- Added support for the `IDENTIFIER` clause in SQL queries ([#1441](https://github.com/lakehq/sail/pull/1441)).
- Added support for passing DataFrames as arguments to SQL queries in PySpark ([#1426](https://github.com/lakehq/sail/pull/1426)).
- Improved Delta Lake integration ([#1352](https://github.com/lakehq/sail/pull/1352), [#1359](https://github.com/lakehq/sail/pull/1359), and [#1415](https://github.com/lakehq/sail/pull/1415)).
- Improved the join reorder optimizer ([#1248](https://github.com/lakehq/sail/pull/1248)).
- Added support for the following SQL functions ([#1358](https://github.com/lakehq/sail/pull/1358) and [#1398](https://github.com/lakehq/sail/pull/1398)):
  - `try_make_timestamp`
  - `try_make_timestamp_ltz`
  - `try_make_timestamp_ntz`
  - `st_asbinary`
  - `st_geomfromwkb`
  - `st_geogfromwkb`
- Improved the following SQL functions ([#1308](https://github.com/lakehq/sail/pull/1308), [#1358](https://github.com/lakehq/sail/pull/1358), [#1387](https://github.com/lakehq/sail/pull/1387), [#1390](https://github.com/lakehq/sail/pull/1390), [#1392](https://github.com/lakehq/sail/pull/1392), [#1393](https://github.com/lakehq/sail/pull/1393), and [#1408](https://github.com/lakehq/sail/pull/1408)):
  - `from_csv`
  - `trim`
  - `ltrim`
  - `rtrim`
  - `cast`
  - `parse_url`
  - `try_parse_url`
  - `hash`
  - `xxhash64`
  - `make_timestamp`
  - `make_timestamp_ltz`
  - `make_timestamp_ntz`
- Added SQL parsing support for the `DROP FUNCTION` statement ([#1433](https://github.com/lakehq/sail/pull/1433)).
- Improved ANSI mode division-by-zero handling in SQL queries ([#1304](https://github.com/lakehq/sail/pull/1304)).
- Fixed an issue with the `range` table function in SQL queries ([#1423](https://github.com/lakehq/sail/pull/1423)).
- Fixed an issue with struct field extraction in SQL queries ([#1386](https://github.com/lakehq/sail/pull/1386)).
- Fixed issues with start and end fields in the interval data type ([#1388](https://github.com/lakehq/sail/pull/1388)).

### Contributors

Huge thanks to [@tamirkifle](https://github.com/tamirkifle) (_first-time contributor_), [@davidlghellin](https://github.com/davidlghellin), [@santosh-d3vpl3x](https://github.com/santosh-d3vpl3x), [@zemin-piao](https://github.com/zemin-piao), [@james-willis](https://github.com/james-willis), and [@pomykalakyle](https://github.com/pomykalakyle) for your contributions!

## 0.5.1

_February 15, 2026_

- Added support for `DataFrame.mergeInto()` in the Spark DataFrame API ([#1273](https://github.com/lakehq/sail/pull/1273)).
- Added support for the `TABLESAMPLE` clause for SQL queries ([#1332](https://github.com/lakehq/sail/pull/1332)).
- Added support for the PySpark Python Data Source API and batch data reader ([#1291](https://github.com/lakehq/sail/pull/1291), [#1336](https://github.com/lakehq/sail/pull/1336), [#1353](https://github.com/lakehq/sail/pull/1353), and [#1374](https://github.com/lakehq/sail/pull/1374)).
- Added support for partition transforms in the Spark `DataFrameWriterV2` API ([#1307](https://github.com/lakehq/sail/pull/1307)).
- Added support for subquery expressions in the Spark DataFrame API ([#1289](https://github.com/lakehq/sail/pull/1289) and [#1356](https://github.com/lakehq/sail/pull/1356)).
- Added support for the `DESCRIBE TABLE` SQL statement ([#1364](https://github.com/lakehq/sail/pull/1364)).
- Added support for geospatial types for Spark 4.1 ([#1325](https://github.com/lakehq/sail/pull/1325)).
- Added support for duplicated CTE names with shadowing behavior ([#1331](https://github.com/lakehq/sail/pull/1331)).
- Added support for the `TRY_CAST` expression in SQL queries ([#1349](https://github.com/lakehq/sail/pull/1349)).
- Added support for the following SQL functions ([#1071](https://github.com/lakehq/sail/pull/1071), [#1264](https://github.com/lakehq/sail/pull/1264), [#1322](https://github.com/lakehq/sail/pull/1322), [#1323](https://github.com/lakehq/sail/pull/1323), [#1324](https://github.com/lakehq/sail/pull/1324), and [#1347](https://github.com/lakehq/sail/pull/1347)):
  - `percentile`
  - `monotonically_increasing_id`
  - `histogram_numeric`
  - `regexp_substr`
  - `format_number`
  - `format_string`
- Improved the following SQL functions ([#1204](https://github.com/lakehq/sail/pull/1204), [#1286](https://github.com/lakehq/sail/pull/1286), [#1327](https://github.com/lakehq/sail/pull/1327), [#1329](https://github.com/lakehq/sail/pull/1329), and [#1341](https://github.com/lakehq/sail/pull/1341)):
  - `sequence`
  - `ntile`
  - `concat`
  - `array_concat`
  - `concat_ws`
  - `date_diff`
  - `datediff`
  - `date_format`
  - `to_date`
  - `unix_timestamp`
  - `to_timestamp`
  - `try_to_timestamp`
  - `from_unixtime`
- Improved `ON` condition column resolution in semi joins and anti joins ([#1357](https://github.com/lakehq/sail/pull/1357)).
- Improved `DESCRIBE` SQL statement parsing ([#1366](https://github.com/lakehq/sail/pull/1366)).
- Improved the task stream logic in distributed query execution ([#1367](https://github.com/lakehq/sail/pull/1367)).

### Contributors

Huge thanks to [@davidlghellin](https://github.com/davidlghellin), [@pomykalakyle](https://github.com/pomykalakyle), [@santosh-d3vpl3x](https://github.com/santosh-d3vpl3x) (_first-time contributor_), [@james-willis](https://github.com/james-willis) (_first-time contributor_), and [@wudihero2](https://github.com/wudihero2) for your contributions!

## 0.5.0

_February 6, 2026_

- Redesigned the control plane for distributed query execution ([#1164](https://github.com/lakehq/sail/pull/1164), [#1242](https://github.com/lakehq/sail/pull/1242), [#1247](https://github.com/lakehq/sail/pull/1247), [#1265](https://github.com/lakehq/sail/pull/1265), and [#1280](https://github.com/lakehq/sail/pull/1280)).
- Added support for the system catalog ([#1216](https://github.com/lakehq/sail/pull/1216)).
- Added support for the AWS Glue catalog ([#1254](https://github.com/lakehq/sail/pull/1254) and [#1279](https://github.com/lakehq/sail/pull/1279)).
- Added support for the OneLake catalog ([#1217](https://github.com/lakehq/sail/pull/1217) and [#1228](https://github.com/lakehq/sail/pull/1228)).
- Added support for partition transforms for the Iceberg REST catalog ([#1269](https://github.com/lakehq/sail/pull/1269)).
- Added support for the `SHOW CATALOGS` and `USE CATALOG` SQL statements ([#1288](https://github.com/lakehq/sail/pull/1288)).
- Improved Delta Lake integration ([#1222](https://github.com/lakehq/sail/pull/1222)).
- Improved Iceberg integration ([#1169](https://github.com/lakehq/sail/pull/1169)).
- Added support for the `CREATE TABLE ... AS SELECT ...` (CTAS) statement ([#1236](https://github.com/lakehq/sail/pull/1236)).
- Added support for the `inferSchema` option for the CSV data source ([#1223](https://github.com/lakehq/sail/pull/1223)).
- Added support for `DataFrame.colRegex()` in the Spark DataFrame API ([#1243](https://github.com/lakehq/sail/pull/1243)).
- Added support for `StructType.toDDL()` in the Spark DataFrame API ([#1285](https://github.com/lakehq/sail/pull/1285)).
- Added support for the following SQL functions ([#1200](https://github.com/lakehq/sail/pull/1200), [#1206](https://github.com/lakehq/sail/pull/1206), [#1218](https://github.com/lakehq/sail/pull/1218), [#1253](https://github.com/lakehq/sail/pull/1253), [#1258](https://github.com/lakehq/sail/pull/1258), [#1263](https://github.com/lakehq/sail/pull/1263), [#1268](https://github.com/lakehq/sail/pull/1268), and [#1276](https://github.com/lakehq/sail/pull/1276)):
  - `percentile_disc`
  - `to_json`
  - `regex_extract`
  - `soundex`
  - `randstr`
  - `array_sort` (without the lambda argument)
  - `array_join`
  - `array_concat`
  - `try_url_decode`
- Improved the following SQL functions ([#1186](https://github.com/lakehq/sail/pull/1186), [#1187](https://github.com/lakehq/sail/pull/1187), [#1252](https://github.com/lakehq/sail/pull/1252), [#1256](https://github.com/lakehq/sail/pull/1256), [#1257](https://github.com/lakehq/sail/pull/1257), [#1260](https://github.com/lakehq/sail/pull/1260), [#1262](https://github.com/lakehq/sail/pull/1262), [#1277](https://github.com/lakehq/sail/pull/1277), and [#1282](https://github.com/lakehq/sail/pull/1282)):
  - `json_array_length`
  - `get_json_object`
  - `json_object_keys`
  - `first_value`
  - `last_value`
  - `skewness`
  - `kurtosis`
  - `collect_set`
  - `collect_list`
  - `max_by`
  - `min_by`
  - `count_if`
  - `arrays_zip`
  - `flatten`
- Added support for negation and the `signum` SQL function for interval data types ([#1275](https://github.com/lakehq/sail/pull/1275)).
- Fixed issues with the `Column.try_cast()` method in the Spark DataFrame API to handle invalid date and timestamp values correctly ([#1221](https://github.com/lakehq/sail/pull/1221)).
- Improved the `DataFrame.randomSplit()` method in the Spark DataFrame API to ensure deterministic order ([#1235](https://github.com/lakehq/sail/pull/1235)).
- Improved the join reorder optimizer ([#1234](https://github.com/lakehq/sail/pull/1234)).
- Added memory and disk configuration options ([#1311](https://github.com/lakehq/sail/pull/1311)).
- Added support for inferring default catalog when only one catalog is configured ([#1311](https://github.com/lakehq/sail/pull/1311)).

### Breaking Changes

- Python 3.9 is no longer supported since this version has reached its end-of-life (EOL) ([#1302](https://github.com/lakehq/sail/pull/1302)).
- The `SparkConnectServer.init_telemetry()` method was removed from the Python API ([#1302](https://github.com/lakehq/sail/pull/1302) and [#1319](https://github.com/lakehq/sail/pull/1319)). OpenTelemetry is now initialized automatically when the first `SparkConnectServer` instance is created, and OpenTelemetry shutdown is registered as a Python `atexit` handler.
- The `cluster.worker_stream_buffer` configuration option was renamed to `cluster.task_stream_buffer` ([#1309](https://github.com/lakehq/sail/pull/1309)).
- The `cluster.job_output_buffer` configuration option was removed since it is no longer needed ([#1316](https://github.com/lakehq/sail/pull/1316)).

### Contributors

Huge thanks to [@davidlghellin](https://github.com/davidlghellin), [@pomykalakyle](https://github.com/pomykalakyle), [@djouallah](https://github.com/djouallah) (_first-time contributor_), [@fafacao86](https://github.com/fafacao86) (_first-time contributor_), and [@wudihero2](https://github.com/wudihero2) (_first-time contributor_) for your contributions!

## 0.4.6

_January 13, 2026_

- Improved Delta Lake integration ([#1146](https://github.com/lakehq/sail/pull/1146), [#1159](https://github.com/lakehq/sail/pull/1159), [#1158](https://github.com/lakehq/sail/pull/1158), and [#1161](https://github.com/lakehq/sail/pull/1161)).
- Improved the internals for session management ([#1138](https://github.com/lakehq/sail/pull/1138)).
- Added support for reading CSV files with truncated rows ([#1185](https://github.com/lakehq/sail/pull/1185)).
- Added a configuration option for default parallelism ([#1198](https://github.com/lakehq/sail/pull/1198)).
- Added the `percentile_cont` SQL aggregate function ([#1188](https://github.com/lakehq/sail/pull/1188)).
- Added support for non-literal expressions for map extraction ([#1193](https://github.com/lakehq/sail/pull/1193)).
- Added support for wildcards in the `struct` SQL function ([#1197](https://github.com/lakehq/sail/pull/1197)).
- Fixed an issue with null value handling in the `map_concat` SQL function ([#1194](https://github.com/lakehq/sail/pull/1194)).
- Updated the PySpark compatibility checker example and function support status ([#1127](https://github.com/lakehq/sail/pull/1127)).
- Updated the TPC-H benchmark example ([#1179](https://github.com/lakehq/sail/pull/1179)).
- Added support for Spark 4.1.1 ([#1199](https://github.com/lakehq/sail/pull/1199)).

### Contributors

Huge thanks to [@davidlghellin](https://github.com/davidlghellin), [@keen85](https://github.com/keen85), and [@pomykalakyle](https://github.com/pomykalakyle) (_first-time contributor_) for your contributions!

## 0.4.5

_December 22, 2025_

- Added basic support for the Delta Lake merge operation ([#1093](https://github.com/lakehq/sail/pull/1093), [#1133](https://github.com/lakehq/sail/pull/1133), [#1139](https://github.com/lakehq/sail/pull/1139), and [#1144](https://github.com/lakehq/sail/pull/1144)).
- Improved distributed query execution ([#1128](https://github.com/lakehq/sail/pull/1128), [#1134](https://github.com/lakehq/sail/pull/1134), [#1135](https://github.com/lakehq/sail/pull/1135), and [#1137](https://github.com/lakehq/sail/pull/1137)).
- Improved Spark Connect server logic ([#1126](https://github.com/lakehq/sail/pull/1126) and [#1140](https://github.com/lakehq/sail/pull/1140)).
- Added support for removing sessions ([#1125](https://github.com/lakehq/sail/pull/1125)).
- Added support for metrics and checkpoints for Delta Lake ([#1136](https://github.com/lakehq/sail/pull/1136)).
- Improved OpenTelemetry metric reporting ([#1119](https://github.com/lakehq/sail/pull/1119)).
- Improved the following SQL functions ([#1105](https://github.com/lakehq/sail/pull/1105)):
  - `make_dt_interval`
  - `make_interval`
  - `hex`
  - `elt`
- Updated Parquet configuration options ([#1141](https://github.com/lakehq/sail/pull/1141)).
- Updated the Spark Connect protocol for Spark 4.1 ([#1145](https://github.com/lakehq/sail/pull/1145) and [#1148](https://github.com/lakehq/sail/pull/1148)).
- Fixed an issue with the `EXPLAIN` statement output ([#1147](https://github.com/lakehq/sail/pull/1147)).

### Contributors

Huge thanks to [@davidlghellin](https://github.com/davidlghellin) for your contributions!

## 0.4.4

_December 12, 2025_

- Improved Delta Lake and Iceberg integration ([#1098](https://github.com/lakehq/sail/pull/1098), [#1095](https://github.com/lakehq/sail/pull/1095), [#1108](https://github.com/lakehq/sail/pull/1108), [#1115](https://github.com/lakehq/sail/pull/1115), [#1109](https://github.com/lakehq/sail/pull/1109), and [#1117](https://github.com/lakehq/sail/pull/1117)).
- Added support for exporting logs, metrics, and traces to OpenTelemetry collectors ([#1097](https://github.com/lakehq/sail/pull/1097), [#1104](https://github.com/lakehq/sail/pull/1104), and [#1116](https://github.com/lakehq/sail/pull/1116)).
- Added a Python example for reporting Sail compatibility for PySpark code ([#1075](https://github.com/lakehq/sail/pull/1075)).
- Added support for customizing pod labels for Sail workers in Kubernetes deployments ([#1103](https://github.com/lakehq/sail/pull/1103)).
- Added support for the following SQL functions ([#1106](https://github.com/lakehq/sail/pull/1106)):
  - `shuffle`
  - `bitwise_not`
  - `format_string`
- Improved the output of the `EXPLAIN` statement ([#1110](https://github.com/lakehq/sail/pull/1110)).
- Fixed a few shuffle planning issues in distributed query execution ([#1111](https://github.com/lakehq/sail/pull/1111)).
- Fixed an issue with the `LIMIT` clause in distributed query execution ([#1121](https://github.com/lakehq/sail/pull/1121)).
- Improved the data source implementation ([#1099](https://github.com/lakehq/sail/pull/1099)).

### Contributors

Huge thanks to [@davidlghellin](https://github.com/davidlghellin), [@zemin-piao](https://github.com/zemin-piao), [@keen85](https://github.com/keen85) (_first-time contributor_), [@YichiZhang0613](https://github.com/YichiZhang0613) (_first-time contributor_), and [@gstvg](https://github.com/gstvg) (_first-time contributor_) for your contributions!

## 0.4.3

_November 26, 2025_

- Added schema evolution support for Iceberg ([#1048](https://github.com/lakehq/sail/pull/1048)).
- Improved the following SQL functions ([#1049](https://github.com/lakehq/sail/pull/1049), [#1056](https://github.com/lakehq/sail/pull/1056), [#1057](https://github.com/lakehq/sail/pull/1057), and [#1077](https://github.com/lakehq/sail/pull/1077)):
  - `max_by`
  - `min_by`
  - `signum`
  - `greatest`
  - `least`
  - `div`
- Added support for `EXPLAIN` in SQL statements ([#1078](https://github.com/lakehq/sail/pull/1078)).

### Contributors

Huge thanks to [@davidlghellin](https://github.com/davidlghellin) for your contributions!

## 0.4.2

_November 13, 2025_

- Added support for column mapping for Delta Lake ([#985](https://github.com/lakehq/sail/pull/985)).
- Added support for time travel for Iceberg ([#1039](https://github.com/lakehq/sail/pull/1039)).
- Added support for Unity Catalog ([#1005](https://github.com/lakehq/sail/pull/1005)).
- Improved Iceberg integration ([#1006](https://github.com/lakehq/sail/pull/1006), [#1009](https://github.com/lakehq/sail/pull/1009), and [#1042](https://github.com/lakehq/sail/pull/1042)).
- Added the `luhn_check` SQL function ([#909](https://github.com/lakehq/sail/pull/909)).
- Improved the following SQL functions ([#909](https://github.com/lakehq/sail/pull/909) and [#1024](https://github.com/lakehq/sail/pull/1024)):
  - `bit_count`
  - `bit_get`
  - `getbit`
  - `crc32`
  - `sha`
  - `sha1`
  - `expm1`
  - `pmod`
  - `width_bucket`
  - `bitmap_count`
  - `to_date`
- Added the `try_avg` SQL aggregate function ([#1012](https://github.com/lakehq/sail/pull/1012)).
- Added support for the `try_sum` and `try_avg` SQL aggregate functions in window expressions ([#1040](https://github.com/lakehq/sail/pull/1040)).

### Contributors

Huge thanks to [@davidlghellin](https://github.com/davidlghellin) for the contribution!

## 0.4.1

_November 2, 2025_

- Added support for writing partitioned Iceberg tables ([#1003](https://github.com/lakehq/sail/pull/1003)).
- Added the `try_sum` SQL aggregate function ([#960](https://github.com/lakehq/sail/pull/960)).
- Fixed a filter pushdown performance issue ([#1008](https://github.com/lakehq/sail/pull/1008)).

### Contributors

Huge thanks to [@davidlghellin](https://github.com/davidlghellin) for the contribution!

## 0.4.0

_October 29, 2025_

- Added basic support for reading and writing Iceberg tables ([#944](https://github.com/lakehq/sail/pull/944), [#987](https://github.com/lakehq/sail/pull/987), [#976](https://github.com/lakehq/sail/pull/976), [#994](https://github.com/lakehq/sail/pull/994), and [#997](https://github.com/lakehq/sail/pull/997)).
- Added support for the Iceberg REST catalog ([#961](https://github.com/lakehq/sail/pull/961), [#974](https://github.com/lakehq/sail/pull/974), [#993](https://github.com/lakehq/sail/pull/993), and [#995](https://github.com/lakehq/sail/pull/995)).
- Improved Delta Lake integration ([#921](https://github.com/lakehq/sail/pull/921)).
- Added support for multiple arguments for the `count_distinct` SQL function ([#957](https://github.com/lakehq/sail/pull/957)).
- Added guide for HDFS Kerberos authentication ([#992](https://github.com/lakehq/sail/pull/992)).
- Updated a few execution configuration options ([#975](https://github.com/lakehq/sail/pull/975)).
- Fixed a cost estimation issue with the join reorder optimizer ([#969](https://github.com/lakehq/sail/pull/969)).

### Contributors

Huge thanks to [@SparkApplicationMaster](https://github.com/SparkApplicationMaster), [@davidlghellin](https://github.com/davidlghellin), and [@zemin-piao](https://github.com/zemin-piao) (_first-time contributor_) for the contributions!

## 0.3.7

_October 3, 2025_

- Improved error reporting for the SQL parser ([#938](https://github.com/lakehq/sail/pull/938)).
- Added support for the `DataFrame.unpivot()` method in the Spark DataFrame API ([#948](https://github.com/lakehq/sail/pull/948)).

### Contributors

Huge thanks to [@SparkApplicationMaster](https://github.com/SparkApplicationMaster) for the continued contributions!

## 0.3.6

_September 30, 2025_

- Added support for the binary file format ([#853](https://github.com/lakehq/sail/pull/853)).
- Implemented an experimental join reorder physical optimizer using the DPhyp algorithm ([#810](https://github.com/lakehq/sail/pull/810) and [#917](https://github.com/lakehq/sail/pull/917)). This optimizer is not enabled by default but can be enabled via configuration options.
- Added support for file metadata caching to improve read performance for the Parquet data source ([#928](https://github.com/lakehq/sail/pull/928)).
- Added support for the PySpark UDF `applyInArrow()` method in the Spark DataFrame API for grouped and cogrouped data ([#886](https://github.com/lakehq/sail/pull/886) and [#887](https://github.com/lakehq/sail/pull/887)).
- Added support for time travel for Delta Lake ([#854](https://github.com/lakehq/sail/pull/854)).
- Added support for the delete operation for Delta Lake ([#856](https://github.com/lakehq/sail/pull/856)).
- Improved Delta Lake integration ([#848](https://github.com/lakehq/sail/pull/848) and [#916](https://github.com/lakehq/sail/pull/916)).
- Added support for the following SQL functions ([#820](https://github.com/lakehq/sail/pull/820), [#841](https://github.com/lakehq/sail/pull/841), [#824](https://github.com/lakehq/sail/pull/824), [#843](https://github.com/lakehq/sail/pull/843), [#835](https://github.com/lakehq/sail/pull/835), [#855](https://github.com/lakehq/sail/pull/855), [#859](https://github.com/lakehq/sail/pull/859), and [#860](https://github.com/lakehq/sail/pull/860)):
  - `elt`
  - `inline`
  - `inline_outer`
  - `try_parse_url`
  - `stack`
  - `make_dt_interval`
  - `version`
  - `months_between`
  - `user`
  - `session_user`
- Improved the following SQL functions ([#841](https://github.com/lakehq/sail/pull/841), [#847](https://github.com/lakehq/sail/pull/847), [#878](https://github.com/lakehq/sail/pull/878), [#920](https://github.com/lakehq/sail/pull/920), [#926](https://github.com/lakehq/sail/pull/926), and [#914](https://github.com/lakehq/sail/pull/914)):
  - `array`
  - `try_multiply`
  - `map_from_arrays`
  - `map_from_entries`
  - `approx_count_distinct`
- Added support for using all aggregate functions in window expressions ([#861](https://github.com/lakehq/sail/pull/861)).
- Fixed issues with sorting by aggregate expressions ([#915](https://github.com/lakehq/sail/pull/915)).
- Fixed issues with session key generation when the user ID is missing on the Windows platform ([#849](https://github.com/lakehq/sail/pull/849)).
- Continued the work for data streaming support ([#832](https://github.com/lakehq/sail/pull/832)).
- Added batch view creation endpoints in the MCP server ([#875](https://github.com/lakehq/sail/pull/875)).
- Added an example of using Kustomize with pod templates for Sail workers ([#833](https://github.com/lakehq/sail/pull/833)).
- Fixed input repartitioning issues for PySpark UDTFs ([#662](https://github.com/lakehq/sail/pull/662)).
- Fixed issues with the `DataFrame.replace()` method in the Spark DataFrame API ([#891](https://github.com/lakehq/sail/pull/891)).
- Added support for the `REAL` data type in the SQL parser ([#892](https://github.com/lakehq/sail/pull/892)).
- Fixed various literal parsing issues in the SQL parser ([#868](https://github.com/lakehq/sail/pull/868), [#872](https://github.com/lakehq/sail/pull/872), and [#873](https://github.com/lakehq/sail/pull/873)).
- Fixed issues with PySpark UDFs with no arguments ([#895](https://github.com/lakehq/sail/pull/895)).

### Contributors

Huge thanks to [@SparkApplicationMaster](https://github.com/SparkApplicationMaster), [@davidlghellin](https://github.com/davidlghellin), and [@rafafrdz](https://github.com/rafafrdz) for the continued contributions!

## 0.3.5

_September 5, 2025_

- Fixed issues with writing partitioned data to Delta Lake tables ([#837](https://github.com/lakehq/sail/pull/837)).
- Improved type inference for `NULL` map values in the `VALUES` SQL clause ([#829](https://github.com/lakehq/sail/pull/829)).

### Contributors

Huge thanks to [@SparkApplicationMaster](https://github.com/SparkApplicationMaster) for the continued contributions!

## 0.3.4

_September 3, 2025_

- Added support for the text file format ([#737](https://github.com/lakehq/sail/pull/737) and [#813](https://github.com/lakehq/sail/pull/813)).
- Added support for the Spark DataFrame streaming API and added a few data sources/sinks for testing purposes ([#751](https://github.com/lakehq/sail/pull/751)). This provides a foundation for streaming support in Sail but is not ready for general use yet.
- Improved the internals of the Delta Lake integration ([#768](https://github.com/lakehq/sail/pull/768) and [#794](https://github.com/lakehq/sail/pull/794)).
- Improved idle session handling ([#761](https://github.com/lakehq/sail/pull/761) and [#818](https://github.com/lakehq/sail/pull/818)).
- Fixed performance issues with the `DataFrame.show()` method in the Spark DataFrame API ([#790](https://github.com/lakehq/sail/pull/790)).
- Fixed issues with reading and writing compressed files ([#760](https://github.com/lakehq/sail/pull/760)).
- Fixed SQL parsing issues with negated predicates ([#776](https://github.com/lakehq/sail/pull/776)).
- Fixed issues with the `DataFrame.withColumnsRenamed()` method in the Spark DataFrame API ([#764](https://github.com/lakehq/sail/pull/764)).
- Fixed issues with the `DataFrame.withColumns()` method in the Spark DataFrame API ([#814](https://github.com/lakehq/sail/pull/814)).
- Added support for the following SQL functions ([#727](https://github.com/lakehq/sail/pull/727), [#682](https://github.com/lakehq/sail/pull/682), [#774](https://github.com/lakehq/sail/pull/774), [#777](https://github.com/lakehq/sail/pull/777), [#779](https://github.com/lakehq/sail/pull/779), [#787](https://github.com/lakehq/sail/pull/787), [#762](https://github.com/lakehq/sail/pull/762), [#795](https://github.com/lakehq/sail/pull/795), and [#798](https://github.com/lakehq/sail/pull/798)):
  - `try_mod`
  - `make_interval`
  - `map_entries`
  - `map_from_entries`
  - `map_concat`
  - `str_to_map`
  - `width_bucket`
  - `regexp_instr`
- Improved the following SQL functions ([#682](https://github.com/lakehq/sail/pull/682), [#767](https://github.com/lakehq/sail/pull/767), [#769](https://github.com/lakehq/sail/pull/769), [#777](https://github.com/lakehq/sail/pull/777), [#722](https://github.com/lakehq/sail/pull/722), [#785](https://github.com/lakehq/sail/pull/785), [#789](https://github.com/lakehq/sail/pull/789), [#795](https://github.com/lakehq/sail/pull/795), [#801](https://github.com/lakehq/sail/pull/801), and [#806](https://github.com/lakehq/sail/pull/806)):
  - `try_add`
  - `try_divide`
  - `try_multiply`
  - `try_subtract`
  - `nth_value`
  - `median`
  - `map`
  - `map_from_arrays`
  - `split`
  - `element_at`
  - `try_element_at`
  - `position`
  - `locate`
  - `get_json_object`
  - `json_object_keys`
  - `collect_list`
- Improved a few window functions to return the correct types of integers ([#765](https://github.com/lakehq/sail/pull/765)).
- Improved the implementation of array functions ([#786](https://github.com/lakehq/sail/pull/786)).
- Improved the implementation of string functions ([#798](https://github.com/lakehq/sail/pull/798)).

### Contributors

Huge thanks to [@SparkApplicationMaster](https://github.com/SparkApplicationMaster), [@davidlghellin](https://github.com/davidlghellin), and [@rafafrdz](https://github.com/rafafrdz) for the continued contributions!

## 0.3.3

_August 14, 2025_

- Fixed issues with physical planning to avoid performance degradation when querying Delta Lake tables ([#750](https://github.com/lakehq/sail/pull/750)).
- Fixed issues with the `Catalog.getTable()` method in the Spark DataFrame API ([#752](https://github.com/lakehq/sail/pull/752)).
- Added support for `NaN` values in `VALUES` ([#739](https://github.com/lakehq/sail/pull/739)).
- Fixed issues with the `parquet.bloom_filter_on_write` configuration option not being respected ([#735](https://github.com/lakehq/sail/pull/735)).
- Added support for the following SQL functions ([#670](https://github.com/lakehq/sail/pull/670) and [#725](https://github.com/lakehq/sail/pull/725)):
  - `try_to_number`
  - `convert_timezone`
  - `make_timestamp_ltz`
- Improved the following SQL functions ([#725](https://github.com/lakehq/sail/pull/725), [#730](https://github.com/lakehq/sail/pull/730), [#734](https://github.com/lakehq/sail/pull/734), [#743](https://github.com/lakehq/sail/pull/743), [#754](https://github.com/lakehq/sail/pull/754), and [#756](https://github.com/lakehq/sail/pull/756)):
  - `make_timestamp`
  - `from_utc_timestamp`
  - `to_utc_timestamp`
  - `skewness`
  - `kurtosis`
  - `ln`
  - `log`
  - `log10`
  - `log1p`
  - `log2`
  - `acos`
  - `acosh`
  - `asin`
  - `asinh`
  - `atan`
  - `atan2`
  - `atanh`
  - `cbrt`
  - `cos`
  - `cosh`
  - `cot`
  - `csc`
  - `degrees`
  - `exp`
  - `radians`
  - `sec`
  - `sin`
  - `sinh`
  - `sqrt`
  - `tan`
  - `tanh`
  - `json_array_length`
  - `map_contains_key`

### Contributors

Huge thanks to [@SparkApplicationMaster](https://github.com/SparkApplicationMaster) and [@rafafrdz](https://github.com/rafafrdz) for the continued contributions!

## 0.3.2

_August 8, 2025_

- Added support for reading and writing Delta Lake tables ([#578](https://github.com/lakehq/sail/pull/578), [#634](https://github.com/lakehq/sail/pull/634), [#677](https://github.com/lakehq/sail/pull/677), [#680](https://github.com/lakehq/sail/pull/680), [#716](https://github.com/lakehq/sail/issues/716), [#717](https://github.com/lakehq/sail/pull/717), and [#723](https://github.com/lakehq/sail/pull/723)).
- Added support for Azure storage services and Google Cloud Storage (GCS), and improved support for S3 ([#616](https://github.com/lakehq/sail/pull/616) and [#706](https://github.com/lakehq/sail/pull/706)).
- Added support for file listing cache and file statistics cache ([#709](https://github.com/lakehq/sail/pull/709) and [#712](https://github.com/lakehq/sail/pull/712)).
- Added support for the following SQL functions and operators ([#529](https://github.com/lakehq/sail/pull/529), [#580](https://github.com/lakehq/sail/pull/580), [#633](https://github.com/lakehq/sail/pull/633), [#645](https://github.com/lakehq/sail/pull/645), [#638](https://github.com/lakehq/sail/pull/638), [#654](https://github.com/lakehq/sail/pull/654), [#539](https://github.com/lakehq/sail/pull/539), [#661](https://github.com/lakehq/sail/pull/661), [#629](https://github.com/lakehq/sail/pull/629), [#676](https://github.com/lakehq/sail/pull/676), [#672](https://github.com/lakehq/sail/pull/672), [#635](https://github.com/lakehq/sail/pull/635), [#683](https://github.com/lakehq/sail/pull/683), [#702](https://github.com/lakehq/sail/pull/702), [#698](https://github.com/lakehq/sail/pull/698), [#708](https://github.com/lakehq/sail/pull/708), [#713](https://github.com/lakehq/sail/pull/713), and [#719](https://github.com/lakehq/sail/issues/719)):
  - `from_csv`
  - `bround`
  - `conv`
  - `csc`
  - `sec`
  - `bit_count`
  - `bit_get`
  - `getbit`
  - `shiftrightunsigned`
  - `>>>`
  - `~`
  - `array_insert`
  - `listagg`
  - `string_agg`
  - `parse_url`
  - `url_decode`
  - `url_encode`
  - `bitmap_bit_position`
  - `bitmap_bucket_number`
  - `bitmap_count`
  - `to_number`
  - `to_utc_timestamp`
  - `try_add`
  - `try_divide`
  - `try_multiply`
  - `try_subtract`
  - `monthname`
  - `arrays_zip`
  - `is_valid_utf8`
  - `try_validate_utf8`
  - `validate_utf8`
  - `make_valid_utf8`
- Added support for the `Column.try_cast()` method in the Spark DataFrame API ([#694](https://github.com/lakehq/sail/pull/694)).
- Improved the following SQL functions ([#609](https://github.com/lakehq/sail/pull/609), [#613](https://github.com/lakehq/sail/pull/613), [#619](https://github.com/lakehq/sail/pull/619), [#621](https://github.com/lakehq/sail/pull/621), [#623](https://github.com/lakehq/sail/pull/623), [#617](https://github.com/lakehq/sail/pull/617), [#640](https://github.com/lakehq/sail/pull/640), [#644](https://github.com/lakehq/sail/pull/644), [#642](https://github.com/lakehq/sail/pull/642), [#643](https://github.com/lakehq/sail/pull/643), [#647](https://github.com/lakehq/sail/pull/647), [#660](https://github.com/lakehq/sail/pull/660), [#666](https://github.com/lakehq/sail/pull/666), [#674](https://github.com/lakehq/sail/pull/674), and [#701](https://github.com/lakehq/sail/pull/701)):
  - `date_part`
  - `datepart`
  - `extract`
  - `nullifzero`
  - `zeroifnull`
  - `array_contains`
  - `array_position`
  - `array_append`
  - `array_prepend`
  - `array_size`
  - `cardinality`
  - `size`
  - `array_agg`
  - `collect_set`
  - `flatten`
  - `arrays_overlap`
  - `concat`
  - `map`
  - `ltrim`
  - `rtrim`
  - `trim`
  - `avg`
  - `to_unix_timestamp`
- Fixed issues with the `DataFrame.na.drop()` and `DataFrame.dropna()` methods in the Spark DataFrame API ([#693](https://github.com/lakehq/sail/pull/693)).
- Fixed issues with casting timestamp and interval values from and to numeric values ([#691](https://github.com/lakehq/sail/pull/691)).
- Fixed incorrect eager execution behavior of the `CASE` expression ([#649](https://github.com/lakehq/sail/pull/649)).
- Fixed issues with PySpark UDF and UDTF execution ([#652](https://github.com/lakehq/sail/pull/652) and [#658](https://github.com/lakehq/sail/pull/658)).
- Fixed issues with expression naming ([#668](https://github.com/lakehq/sail/pull/668) and [#685](https://github.com/lakehq/sail/pull/685)).
- Improved the implementation of SQL math functions ([#699](https://github.com/lakehq/sail/pull/699)).
- Improved the internals of catalog management, data reader, and data writer ([#592](https://github.com/lakehq/sail/pull/592), [#615](https://github.com/lakehq/sail/pull/615), [#628](https://github.com/lakehq/sail/pull/628), [#632](https://github.com/lakehq/sail/pull/632), [#681](https://github.com/lakehq/sail/pull/681), [#688](https://github.com/lakehq/sail/pull/688), [#705](https://github.com/lakehq/sail/pull/705), and [#707](https://github.com/lakehq/sail/pull/707)).

### Contributors

Shoutout to [@SparkApplicationMaster](https://github.com/SparkApplicationMaster) for contributions across bug fixes, features, and enhancements! Huge thanks to [@rafafrdz](https://github.com/rafafrdz), [@davidlghellin](https://github.com/davidlghellin), [@anhvdq](https://github.com/anhvdq) (_first-time contributor_), and [@jamesfricker](https://github.com/jamesfricker) (_first-time contributor_) for helping to further extend our parity with Spark SQL functions!

## 0.3.1

_July 7, 2025_

- Added support for the following SQL functions ([#570](https://github.com/lakehq/sail/pull/570), [#571](https://github.com/lakehq/sail/pull/571), [#582](https://github.com/lakehq/sail/pull/582), [#585](https://github.com/lakehq/sail/pull/585), and [#586](https://github.com/lakehq/sail/pull/586)):
  - `dayname`
  - `nullifzero`
  - `zeroifnull`
  - `split` (partial support)
  - `collect_set`
  - `count_if`
- Fixed issues with the `from_utc_timestamp` SQL function ([#596](https://github.com/lakehq/sail/pull/596)).
- Added support for the `DataFrame.sampleBy()` method in the Spark DataFrame API ([#547](https://github.com/lakehq/sail/pull/547)).
- Added support for the following SQL statements ([#588](https://github.com/lakehq/sail/pull/588)):
  - `SHOW COLUMNS`
  - `SHOW DATABASES`
  - `SHOW TABLES`
  - `SHOW VIEWS`
- Improved data source listing performance ([#579](https://github.com/lakehq/sail/pull/579)).
- Improved the internal logic of data source options ([#587](https://github.com/lakehq/sail/pull/587) and [#598](https://github.com/lakehq/sail/pull/598)).
- Updated gRPC server TCP and HTTP configuration ([#593](https://github.com/lakehq/sail/pull/593)).

### Contributors

Huge thanks to [@SparkApplicationMaster](https://github.com/SparkApplicationMaster) for the first contributions related to SQL functions!
Huge thanks to [@davidlghellin](https://github.com/davidlghellin) for the continued contributions related to the Spark DataFrame API!

## 0.3.0

_June 28, 2025_

The 0.3.0 release introduces support for Spark 4.0 in Sail, alongside the existing support for Spark 3.5. One of the most notable changes in Spark 4.0 is the new `pyspark-client` package, a lightweight PySpark client. When using Sail in your PySpark applications, you can now choose to install this client package, instead of the full `pyspark` package that includes all the JAR files.

Here is a summary of the new features and improvements in this release.

- Improved remote data access performance by caching object stores ([#515](https://github.com/lakehq/sail/pull/515)).
- Added support for data reader and writer configuration ([#466](https://github.com/lakehq/sail/pull/466) and [#535](https://github.com/lakehq/sail/pull/535)).
- Added support for the following SQL functions ([#527](https://github.com/lakehq/sail/pull/527)):
  - `crc32`
  - `sha`
  - `sha1`
- Fixed issues with casting integers to timestamps ([#533](https://github.com/lakehq/sail/pull/533)).
- Fixed issues with the `random` and `randn` SQL functions ([#530](https://github.com/lakehq/sail/pull/530)).
- Added support for the `DataFrame.sample()` method in the Spark DataFrame API ([#496](https://github.com/lakehq/sail/pull/496)).
- Added support for Spark 4.0 ([#467](https://github.com/lakehq/sail/pull/467), [#498](https://github.com/lakehq/sail/pull/498), and [#559](https://github.com/lakehq/sail/pull/559)).
- Updated the default value of a few configuration options ([#565](https://github.com/lakehq/sail/pull/565)).

### Breaking Changes

The `spark` "extra" has been removed from the `pysail` package. As a result, you can no longer use commands like `pip install pysail[spark]` to install Sail along with Spark. Instead, you must install the PySpark package separately in your Python environment.

This change allows you to freely choose the PySpark version when using Sail. Depending on your requirements, you can opt for either the `pyspark` package (Spark 3.5 or later) or the `pyspark-client` package (introduced in Spark 4.0).

### Contributors

We are thrilled by the growing interest from the community.
Huge thanks to [@rafafrdz](https://github.com/rafafrdz), [@davidlghellin](https://github.com/davidlghellin), [@lonless9](https://github.com/lonless9), and [@pimlie](https://github.com/pimlie) for making their first contributions to Sail!

## 0.2.6

_May 14, 2025_

- Improved temporal data type casting and display ([#448](https://github.com/lakehq/sail/pull/448)).
- Corrected the time unit for reading `INT96` timestamp data from Parquet files ([#444](https://github.com/lakehq/sail/pull/444)).
- Fixed issues with column metadata in the Spark DataFrame API ([#447](https://github.com/lakehq/sail/pull/447)).
- Added support for referring to aliased aggregation expressions in Spark SQL `GROUP BY` and `HAVING` clauses ([#456](https://github.com/lakehq/sail/pull/456)).
- Added support for more data formats and added directory listing endpoints in the MCP server ([#455](https://github.com/lakehq/sail/pull/455) and [#458](https://github.com/lakehq/sail/pull/458)).

## 0.2.5

_April 22, 2025_

- Corrected Spark session default time zone configuration and fixed various issues for timestamp data types ([#438](https://github.com/lakehq/sail/pull/438)).
- Improved object store setup and cluster mode task execution ([#432](https://github.com/lakehq/sail/pull/432)).

## 0.2.4

_April 10, 2025_

- Improved MCP server logging ([#421](https://github.com/lakehq/sail/pull/421)).
- Improved AWS S3 data access ([#426](https://github.com/lakehq/sail/pull/426)).
- Added support for AWS credential caching ([#430](https://github.com/lakehq/sail/pull/430)).
- Fixed issues with cluster mode task execution ([#429](https://github.com/lakehq/sail/pull/429)).
- Added support for `exceptAll()` and `tail()` in the Spark DataFrame API ([#417](https://github.com/lakehq/sail/pull/417)).

## 0.2.3

_March 21, 2025_

- Implemented MCP (Model Context Protocol) server ([#410](https://github.com/lakehq/sail/pull/410)).
- Added support for the `hf://` protocol for reading Hugging Face datasets ([#412](https://github.com/lakehq/sail/pull/412)).
- Added support for glob patterns in data source URLs ([#415](https://github.com/lakehq/sail/pull/415)).
- Added support for a few data reader and writer options for CSV files ([#414](https://github.com/lakehq/sail/pull/414)).
- Fixed a few issues with SQL temporary views ([#413](https://github.com/lakehq/sail/pull/413)).
- Improved task error reporting in cluster mode ([#409](https://github.com/lakehq/sail/pull/409)).

## 0.2.2

_March 6, 2025_

- Switched to the built-in SQL parser ([#338](https://github.com/lakehq/sail/pull/338), [#358](https://github.com/lakehq/sail/pull/358), [#359](https://github.com/lakehq/sail/pull/359), and [#376](https://github.com/lakehq/sail/pull/376)).
- Added support for the majority of Spark SQL syntax ([#378](https://github.com/lakehq/sail/pull/378), [#380](https://github.com/lakehq/sail/pull/380), [#382](https://github.com/lakehq/sail/pull/382), [#385](https://github.com/lakehq/sail/pull/385), [#387](https://github.com/lakehq/sail/pull/387), [#389](https://github.com/lakehq/sail/pull/389), and [#390](https://github.com/lakehq/sail/pull/390)).
- Expanded support for Spark SQL functions ([#364](https://github.com/lakehq/sail/pull/364), [#384](https://github.com/lakehq/sail/pull/384), and [#391](https://github.com/lakehq/sail/pull/391)).
- Fixed issues with `join()` in the Spark DataFrame API ([#392](https://github.com/lakehq/sail/pull/392)).
- Added support for `NATURAL JOIN` in Spark SQL ([#396](https://github.com/lakehq/sail/pull/396)).
- Fixed an issue with SQL window expressions ([#386](https://github.com/lakehq/sail/pull/386)).
- Fixed result parity issues with derived TPC-DS queries ([#393](https://github.com/lakehq/sail/pull/393)).

## 0.2.1

_January 15, 2025_

- Added support for SQL table functions and lateral views ([#326](https://github.com/lakehq/sail/pull/326) and [#327](https://github.com/lakehq/sail/pull/327)).
- Added support for PySpark UDTFs ([#329](https://github.com/lakehq/sail/pull/329)).
- Improved literal and data type support ([#317](https://github.com/lakehq/sail/pull/317), [#328](https://github.com/lakehq/sail/pull/328), [#330](https://github.com/lakehq/sail/pull/330), and [#339](https://github.com/lakehq/sail/pull/339)).
- Added support for `ANTI JOIN` and `SEMI JOIN` ([#337](https://github.com/lakehq/sail/pull/337)).
- Fixed a few PySpark UDF issues ([#343](https://github.com/lakehq/sail/pull/343)).
- Added support for nested fields in SQL ([#340](https://github.com/lakehq/sail/pull/340)).
- Added support for more queries in the derived TPC-DS benchmark ([#346](https://github.com/lakehq/sail/pull/346)).
- Added support for more datetime functions ([#349](https://github.com/lakehq/sail/pull/349)).

## 0.2.0

_December 3, 2024_

We are excited to announce the first Sail release with the distributed processing capability. Spark SQL and DataFrame queries can now run on Kubernetes, powered by the Sail distributed compute engine. We also introduced a new Sail CLI and a configuration mechanism that will serve as the entrypoint for all Sail features moving forward.

We continued extending coverage for Spark SQL functions and the Spark DataFrame API. The changes are listed below.

- Added support for the following DataFrame and SQL functions ([#278](https://github.com/lakehq/sail/pull/278) and [#305](https://github.com/lakehq/sail/pull/305)).
  - `DataFrame.crosstab`
  - `DataFrame.replace`
  - `DataFrame.to`
  - `reverse`
  - `aes_decrypt`
  - `aes_encrypt`
  - `try_aes_decrypt`
  - `base64`
  - `unbase64`
  - `weekofyear`
- Added support for `mapInPandas()` and `mapInArrow()` for Spark DataFrames ([#310](https://github.com/lakehq/sail/pull/310)).
- Added support for `applyInPandas()` for grouped and co-grouped Spark DataFrames ([#313](https://github.com/lakehq/sail/pull/313)).

### Breaking Changes

This release comes with the new Sail CLI, and the way to launch the Spark Connect server and PySpark shell is different from the 0.1.x versions. Please refer to the [Getting Started](/introduction/getting-started/) page for the updated instructions.

## 0.1.7

_November 1, 2024_

- Expanded support for Spark DataFrame functions ([#268](https://github.com/lakehq/sail/pull/268) and [#261](https://github.com/lakehq/sail/pull/261)).
  Added full parity and coverage for the following DataFrame and SQL functions.
  - `DataFrame.summary`
  - `DataFrame.describe`
  - `DataFrame.corr`
  - `DataFrame.cov`
  - `DataFrame.stat`
  - `DataFrame.drop`
  - `corr`
  - `regr_avgx`
- Fixed most issues with `ORDER BY` in the derived TPC-DS benchmark, bringing total coverage to 74 out of the 99 queries ([#261](https://github.com/lakehq/sail/pull/261)).

We also made significant changes to the Sail internals to support **distributed processing**. We are targeting the 0.2.0 release in the next few weeks for an MVP (minimum viable product) of this exciting feature. Please stay tuned! If you are interested in the ongoing work, you can follow [#246](https://github.com/lakehq/sail/issues/246) in our GitHub repository to get the latest updates!

## 0.1.6

_October 23, 2024_

- Added support for `UNION` by name ([#253](https://github.com/lakehq/sail/pull/253)).
- Fixed a few issues with column references ([#254](https://github.com/lakehq/sail/pull/254) and [#257](https://github.com/lakehq/sail/pull/257)).

## 0.1.5

_October 17, 2024_

- Expanded support for Spark SQL syntax and functions ([#239](https://github.com/lakehq/sail/pull/239) and [#247](https://github.com/lakehq/sail/pull/247)).
  Added full parity and coverage for the following SQL functions.
  - `current_catalog`
  - `current_database`
  - `current_schema`
  - `hash`
  - `hex`
  - `unhex`
  - `xxhash64`
  - `unix_timestamp`
- Fixed a few issues with `JOIN` ([#250](https://github.com/lakehq/sail/pull/250)).

## 0.1.4

_October 03, 2024_

- Enabled Avro in DataFusion ([#234](https://github.com/lakehq/sail/pull/234)).
- Expanded support for Spark SQL syntax and functions ([#213](https://github.com/lakehq/sail/pull/213) and [#207](https://github.com/lakehq/sail/pull/207)).
  Added full parity and coverage for the following SQL functions.
  - `array`
  - `date_format`
  - `get_json_object`
  - `json_array_length`
  - `overlay`
  - `replace`
  - `split_part`
  - `to_date`
  - `any_value`
  - `approx_count_distinct`
  - `current_timezone`
  - `first_value`
  - `greatest`
  - `last`
  - `last_value`
  - `least`
  - `map_contains_key`
  - `map_keys`
  - `map_values`
  - `min_by`
  - `substr`
  - `sum_distinct`
- Added support for HDFS ([#196](https://github.com/lakehq/sail/pull/196)).
- Added support for parsing value prefixes followed by whitespace ([#218](https://github.com/lakehq/sail/pull/218) and [lakehq/sqlparser-rs#6](https://github.com/lakehq/sqlparser-rs/pull/6)).
- Added basic support for Python UDAFs ([#214](https://github.com/lakehq/sail/pull/214)).

### Contributors

Huge thanks to our first community contributor, [@skewballfox](https://github.com/skewballfox) for adding support for HDFS!!

## 0.1.3

_September 18, 2024_

- Added support for column positions in `GROUP BY` and `ORDER BY` ([#205](https://github.com/lakehq/sail/pull/205)).
- Expanded support for `INSERT` statements ([#195](https://github.com/lakehq/sail/pull/195)).
- Fixed issues with Spark configuration ([#192](https://github.com/lakehq/sail/pull/192)).
- Expanded support for `CREATE` and `REPLACE` statements ([#183](https://github.com/lakehq/sail/pull/183)).
- Added support for `GROUPING SETS` aggregation ([#184](https://github.com/lakehq/sail/pull/184/files)).
- Integrated [fastrace](https://github.com/fast/fastrace) for more performant logging and tracing ([#166](https://github.com/lakehq/sail/pull/166)).
- Enabled gzip and zstd compression in Tonic ([#166](https://github.com/lakehq/sail/pull/166)).

## 0.1.2

_September 10, 2024_

- Fixed issues with aggregation queries.
- Extended support for SQL functions.
- Added support for temporary views and global temporary views.

## 0.1.1

_September 03, 2024_

- Extended support for SQL statements and SQL functions.
- Fixed a performance issue for the PySpark DataFrame `show()` method.

## 0.1.0

_August 29, 2024_

This is the first Sail release.
