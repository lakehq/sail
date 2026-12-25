# SPDX-License-Identifier: Apache-2.0

@function(nullability)
Feature: Output schema nullability and nested containsNull parity across UDFs, UDAFs, and HOFs

  Rule: Non-nullable scalar UDFs declare nullable = false

    Scenario: non-nullable scalar UDFs over non-null and nullable inputs
      When query
        """
        SELECT
          hash(c) AS h,
          monotonically_increasing_id() AS mono_id,
          spark_partition_id() AS part_id,
          version() AS ver,
          current_timestamp() AS cur_ts,
          now() AS now_ts,
          schema_of_csv('1,abc') AS csv_schema,
          schema_of_json('{"a": 1}') AS json_schema,
          uuid() AS u,
          rand() AS r,
          randn() AS rn
        FROM VALUES (1), (CAST(NULL AS INT)) AS t(c)
        """
      Then query schema
        """
        root
         |-- h: integer (nullable = false)
         |-- mono_id: long (nullable = false)
         |-- part_id: integer (nullable = false)
         |-- ver: string (nullable = false)
         |-- cur_ts: timestamp (nullable = false)
         |-- now_ts: timestamp (nullable = false)
         |-- csv_schema: string (nullable = false)
         |-- json_schema: string (nullable = false)
         |-- u: string (nullable = false)
         |-- r: double (nullable = false)
         |-- rn: double (nullable = false)
        """

    @spark-4
    Scenario: Spark 4 non-nullable scalar UDFs declare nullable = false
      When query
        """
        SELECT
          is_variant_null(CAST(NULL AS VARIANT)) AS ivn_null,
          is_variant_null(parse_json('null')) AS ivn_json_null,
          randstr(4) AS rs
        FROM VALUES (1), (CAST(NULL AS INT)) AS t(c)
        """
      Then query schema
        """
        root
         |-- ivn_null: boolean (nullable = false)
         |-- ivn_json_null: boolean (nullable = false)
         |-- rs: string (nullable = false)
        """

    @spark-4.1
    Scenario: Current temporal functions emit non-null literal types
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT
          localtimestamp() AS lts,
          current_time() AS ct6,
          current_time(0) AS ct0,
          current_time(9) AS ct9,
          localtime AS lt
        FROM range(0)
        """
      Then query schema
        """
        root
         |-- lts: timestamp_ntz (nullable = false)
         |-- ct6: time(6) (nullable = false)
         |-- ct0: time(0) (nullable = false)
         |-- ct9: time(9) (nullable = false)
         |-- lt: time(6) (nullable = false)
        """

    @sail-only
    Scenario: random_poisson is non-nullable even with nullable lambda
      When query
        """
        SELECT random_poisson(c) AS rp
        FROM VALUES (CAST(1.5 AS DOUBLE)), (CAST(NULL AS DOUBLE)) AS t(c)
        """
      Then query schema
        """
        root
         |-- rp: long (nullable = false)
        """

  Rule: Input-nullable scalar UDFs follow input nullability

    Scenario: from_csv follows input nullability
      When query
        """
        SELECT
          from_csv(CAST(id AS STRING), 'a INT') AS nn,
          from_csv(CASE WHEN id = 0 THEN NULL ELSE CAST(id AS STRING) END, 'a INT') AS nl
        FROM range(2)
        """
      Then query schema
        """
        root
         |-- nn: struct (nullable = false)
         |    |-- a: integer (nullable = true)
         |-- nl: struct (nullable = true)
         |    |-- a: integer (nullable = true)
        """

    Scenario: to_number follows input nullability while try_to_number stays nullable
      When query
        """
        SELECT
          to_number(CAST(id AS STRING), '9') AS strict_nn,
          to_number(CASE WHEN id = 0 THEN NULL ELSE CAST(id AS STRING) END, '9') AS strict_nl,
          try_to_number(CAST(id AS STRING), '9') AS try_nn
        FROM range(2)
        """
      Then query schema
        """
        root
         |-- strict_nn: decimal(1,0) (nullable = false)
         |-- strict_nl: decimal(1,0) (nullable = true)
         |-- try_nn: decimal(1,0) (nullable = true)
        """

    @spark-4
    Scenario: Variant scalar UDFs follow Spark nullability rules
      When query
        """
        SELECT
          parse_json(CAST(id AS STRING)) AS pj_nn,
          parse_json(CASE WHEN id = 0 THEN NULL ELSE CAST(id AS STRING) END) AS pj_nl,
          try_parse_json(CAST(id AS STRING)) AS tpj_nn,
          to_variant_object(named_struct('a', id)) AS tvo_nn,
          to_variant_object(CASE WHEN id = 0 THEN NULL ELSE named_struct('a', id) END) AS tvo_nl,
          CAST(id AS VARIANT) AS cast_int_nn,
          CAST(CAST(id AS STRING) AS VARIANT) AS cast_str_nn,
          CAST(CASE WHEN id = 0 THEN NULL ELSE id END AS VARIANT) AS cast_int_nl,
          schema_of_variant(parse_json(CAST(id AS STRING))) AS sov_nn,
          schema_of_variant(try_parse_json(CAST(id AS STRING))) AS sov_nl
        FROM range(2)
        """
      Then query schema
        """
        root
         |-- pj_nn: variant (nullable = false)
         |-- pj_nl: variant (nullable = true)
         |-- tpj_nn: variant (nullable = true)
         |-- tvo_nn: variant (nullable = false)
         |-- tvo_nl: variant (nullable = true)
         |-- cast_int_nn: variant (nullable = false)
         |-- cast_str_nn: variant (nullable = true)
         |-- cast_int_nl: variant (nullable = true)
         |-- sov_nn: string (nullable = false)
         |-- sov_nl: string (nullable = true)
        """

    @spark-4.1
    Scenario: Geo scalar UDFs follow input nullability
      When query
        """
        WITH wkb AS (
          SELECT
            X'0101000000000000000000F03F0000000000000040' AS nn,
            CASE WHEN id = 0 THEN NULL ELSE X'0101000000000000000000F03F0000000000000040' END AS nl
          FROM range(2)
        )
        SELECT
          st_geomfromwkb(nn) AS geom_nn,
          st_geomfromwkb(nl) AS geom_nl,
          st_geogfromwkb(nn) AS geog_nn,
          st_geogfromwkb(nl) AS geog_nl,
          st_asbinary(st_geomfromwkb(nn)) AS bin_nn,
          st_asbinary(st_geomfromwkb(nl)) AS bin_nl
        FROM wkb
        """
      Then query schema
        """
        root
         |-- geom_nn: geometry (nullable = false)
         |-- geom_nl: geometry (nullable = true)
         |-- geog_nn: geography (nullable = false)
         |-- geog_nl: geography (nullable = true)
         |-- bin_nn: binary (nullable = false)
         |-- bin_nl: binary (nullable = true)
        """

    Scenario: base64 codecs follow input nullability
      When query
        """
        WITH s AS (
          SELECT
            CAST(id AS STRING) AS nn,
            CASE WHEN id = 0 THEN NULL ELSE CAST(id AS STRING) END AS nl
          FROM range(2)
        )
        SELECT
          base64(nn) AS b64_nn,
          base64(nl) AS b64_nl,
          unbase64(base64(nn)) AS ub64_nn,
          unbase64(base64(nl)) AS ub64_nl
        FROM s
        """
      Then query schema
        """
        root
         |-- b64_nn: string (nullable = false)
         |-- b64_nl: string (nullable = true)
         |-- ub64_nn: binary (nullable = false)
         |-- ub64_nl: binary (nullable = true)
        """

    @spark-4.3
    Scenario: base32 codecs follow input nullability
      When query
        """
        WITH s AS (
          SELECT
            CAST(id AS STRING) AS nn,
            CASE WHEN id = 0 THEN NULL ELSE CAST(id AS STRING) END AS nl
          FROM range(2)
        )
        SELECT
          to_base32(nn) AS b32_nn,
          to_base32(nl) AS b32_nl,
          from_base32(to_base32(nn)) AS ub32_nn,
          from_base32(to_base32(nl)) AS ub32_nl
        FROM s
        """
      Then query schema
        """
        root
         |-- b32_nn: string (nullable = false)
         |-- b32_nl: string (nullable = true)
         |-- ub32_nn: binary (nullable = false)
         |-- ub32_nl: binary (nullable = true)
        """

    Scenario: datetime, formatting, binary, and numeric unary UDFs follow Spark nullability
      When query
        """
        WITH d AS (
          SELECT
            id,
            CASE WHEN id = 0 THEN NULL ELSE id END AS id_nl,
            TIMESTAMP'2024-01-02 03:04:05' AS ts_nn,
            CASE WHEN id = 0 THEN NULL ELSE TIMESTAMP'2024-01-02 03:04:05' END AS ts_nl,
            INTERVAL '5' SECOND AS dur_nn,
            CASE WHEN id = 0 THEN NULL ELSE INTERVAL '5' SECOND END AS dur_nl
          FROM range(2)
        )
        SELECT
          make_ym_interval() AS ym_zero,
          make_ym_interval(CAST(id AS INT), 1) AS ym_nn,
          make_ym_interval(CAST(id_nl AS INT), 1) AS ym_nl,
          date_format(ts_nn, 'yyyy-MM-dd') AS df_ts_nn,
          date_format(ts_nl, 'yyyy-MM-dd') AS df_ts_nl,
          date_format('2024-01-02', 'yyyy-MM-dd') AS df_str,
          bin(id) AS bin_int_nn,
          bin(id_nl) AS bin_int_nl,
          bin(CAST(id AS DOUBLE)) AS bin_dbl,
          to_char(id, '999') AS tc_int_nn,
          to_char(id_nl, '999') AS tc_int_nl,
          to_char(CAST(id AS DOUBLE), '999') AS tc_dbl,
          to_binary(base64(CAST(id AS STRING)), 'base64') AS tb_b64_nn,
          to_binary(base64(CAST(id_nl AS STRING)), 'base64') AS tb_b64_nl,
          to_binary(CAST(id AS STRING), 'hex') AS tb_hex,
          abs(id) AS abs_nn,
          abs(id_nl) AS abs_nl,
          -id AS neg_nn,
          -id_nl AS neg_nl,
          try_to_timestamp(id) AS try_ts_num,
          extract(second FROM dur_nn) AS sec_dur_nn,
          extract(second FROM dur_nl) AS sec_dur_nl
        FROM d
        """
      Then query schema
        """
        root
         |-- ym_zero: interval year to month (nullable = false)
         |-- ym_nn: interval year to month (nullable = false)
         |-- ym_nl: interval year to month (nullable = true)
         |-- df_ts_nn: string (nullable = false)
         |-- df_ts_nl: string (nullable = true)
         |-- df_str: string (nullable = true)
         |-- bin_int_nn: string (nullable = false)
         |-- bin_int_nl: string (nullable = true)
         |-- bin_dbl: string (nullable = true)
         |-- tc_int_nn: string (nullable = false)
         |-- tc_int_nl: string (nullable = true)
         |-- tc_dbl: string (nullable = true)
         |-- tb_b64_nn: binary (nullable = false)
         |-- tb_b64_nl: binary (nullable = true)
         |-- tb_hex: binary (nullable = true)
         |-- abs_nn: long (nullable = false)
         |-- abs_nl: long (nullable = true)
         |-- neg_nn: long (nullable = false)
         |-- neg_nl: long (nullable = true)
         |-- try_ts_num: timestamp (nullable = false)
         |-- sec_dur_nn: decimal(8,6) (nullable = false)
         |-- sec_dur_nl: decimal(8,6) (nullable = true)
        """

    Scenario: array struct field access and exists/forall HOFs follow Spark nullability
      When query
        """
        WITH src AS (
          SELECT
            array(named_struct('a', id, 'b', CASE WHEN id = 0 THEN NULL ELSE id END)) AS arr_nn,
            CASE WHEN id = 0 THEN NULL ELSE array(named_struct('a', id)) END AS arr_nl,
            array(id, id + 1) AS nums_nn,
            CASE WHEN id = 0 THEN NULL ELSE array(id) END AS nums_nl,
            array(id, CAST(NULL AS BIGINT)) AS nums_elem_nl
          FROM range(2)
        )
        SELECT
          arr_nn.a AS field_nn,
          arr_nn.b AS field_elem_nl,
          arr_nl.a AS field_arr_nl,
          exists(nums_nn, x -> x > 0) AS exists_nn,
          exists(nums_nl, x -> x > 0) AS exists_arr_nl,
          exists(nums_elem_nl, x -> x > 0) AS exists_pred_nl,
          forall(nums_nn, x -> x >= 0) AS forall_nn,
          forall(nums_nl, x -> x >= 0) AS forall_arr_nl,
          forall(nums_elem_nl, x -> x >= 0) AS forall_pred_nl
        FROM src
        """
      Then query schema
        """
        root
         |-- field_nn: array (nullable = false)
         |    |-- element: long (containsNull = false)
         |-- field_elem_nl: array (nullable = false)
         |    |-- element: long (containsNull = true)
         |-- field_arr_nl: array (nullable = true)
         |    |-- element: long (containsNull = false)
         |-- exists_nn: boolean (nullable = false)
         |-- exists_arr_nl: boolean (nullable = true)
         |-- exists_pred_nl: boolean (nullable = true)
         |-- forall_nn: boolean (nullable = false)
         |-- forall_arr_nl: boolean (nullable = true)
         |-- forall_pred_nl: boolean (nullable = true)
        """

  Rule: Nested containsNull and valueContainsNull parity matches Spark

    Scenario: array_compact, split, sentences, and array_intersect nested containsNull
      When query
        """
        WITH src AS (
          SELECT
            array(id, CAST(NULL AS BIGINT)) AS a_nl,
            array(id, id + 1) AS a_nn,
            CAST(id AS STRING) AS s_nn
          FROM range(2)
        )
        SELECT
          array_compact(a_nl) AS compacted,
          split(s_nn, ',') AS parts,
          sentences(s_nn) AS sents,
          array_intersect(a_nl, a_nn) AS inter_one_nn,
          array_intersect(a_nl, a_nl) AS inter_both_nl
        FROM src
        """
      Then query schema
        """
        root
         |-- compacted: array (nullable = false)
         |    |-- element: long (containsNull = false)
         |-- parts: array (nullable = false)
         |    |-- element: string (containsNull = false)
         |-- sents: array (nullable = true)
         |    |-- element: array (containsNull = false)
         |    |    |-- element: string (containsNull = false)
         |-- inter_one_nn: array (nullable = false)
         |    |-- element: long (containsNull = false)
         |-- inter_both_nl: array (nullable = false)
         |    |-- element: long (containsNull = true)
        """

    Scenario: percentile and percentile_disc array forms set containsNull = false
      When query
        """
        SELECT
          percentile(id, array(0.25, 0.75)) AS p_cont,
          percentile_disc(array(0.25, 0.75)) WITHIN GROUP (ORDER BY id) AS p_disc
        FROM range(4)
        """
      Then query schema
        """
        root
         |-- p_cont: array (nullable = true)
         |    |-- element: double (containsNull = false)
         |-- p_disc: array (nullable = true)
         |    |-- element: double (containsNull = false)
        """

    Scenario: map_from_arrays, map_from_entries, and map_entries preserve nested nullability
      When query
        """
        WITH src AS (
          SELECT
            array(CAST(id AS INT)) AS ks_nn,
            array(CAST(id AS STRING)) AS vs_nn,
            array(CASE WHEN id = 0 THEN NULL ELSE CAST(id AS STRING) END) AS vs_elem_nl,
            CASE WHEN id = 0 THEN NULL ELSE array(CAST(id AS INT)) END AS ks_nl,
            array(named_struct('k', CAST(id AS INT), 'v', CAST(id AS STRING))) AS entries_nn,
            array(CASE WHEN id = 0 THEN NULL ELSE named_struct('k', CAST(id AS INT), 'v', CAST(id AS STRING)) END) AS entries_elem_nl
          FROM range(2)
        )
        SELECT
          map_from_arrays(ks_nn, vs_nn) AS mfa_nn,
          map_from_arrays(ks_nn, vs_elem_nl) AS mfa_val_nl,
          map_from_arrays(ks_nl, vs_nn) AS mfa_outer_nl,
          map_from_entries(entries_nn) AS mfe_nn,
          map_from_entries(entries_elem_nl) AS mfe_outer_nl,
          map_entries(map('a', CAST(1 AS INT))) AS me_nn
        FROM src
        """
      Then query schema
        """
        root
         |-- mfa_nn: map (nullable = false)
         |    |-- key: integer
         |    |-- value: string (valueContainsNull = false)
         |-- mfa_val_nl: map (nullable = false)
         |    |-- key: integer
         |    |-- value: string (valueContainsNull = true)
         |-- mfa_outer_nl: map (nullable = true)
         |    |-- key: integer
         |    |-- value: string (valueContainsNull = false)
         |-- mfe_nn: map (nullable = false)
         |    |-- key: integer
         |    |-- value: string (valueContainsNull = false)
         |-- mfe_outer_nl: map (nullable = true)
         |    |-- key: integer
         |    |-- value: string (valueContainsNull = false)
         |-- me_nn: array (nullable = false)
         |    |-- element: struct (containsNull = false)
         |    |    |-- key: string (nullable = false)
         |    |    |-- value: integer (nullable = false)
        """

    Scenario: posexplode declares pos non-nullable and col matching element nullability
      When query
        """
        SELECT posexplode(array(1, CAST(NULL AS INT)))
        """
      Then query schema
        """
        root
         |-- pos: integer (nullable = false)
         |-- col: integer (nullable = true)
        """

    Scenario: posexplode on non-null elements declares both pos and col non-nullable
      When query
        """
        SELECT posexplode(array(1, 2))
        """
      Then query schema
        """
        root
         |-- pos: integer (nullable = false)
         |-- col: integer (nullable = false)
        """

  Rule: Non-nullable UDAFs vs nullable UDAFs match Spark nullability

    Scenario: non-nullable UDAFs declare nullable = false
      When query
        """
        WITH base AS (
          SELECT
            id,
            bitmap_construct_agg(bitmap_bit_position(id)) OVER () AS bm,
            hll_sketch_agg(id) OVER () AS hll,
            theta_sketch_agg(id) OVER () AS th
          FROM range(3)
        )
        SELECT
          regr_count(CAST(id AS DOUBLE), CAST(id AS DOUBLE)) AS rc,
          bitmap_construct_agg(bitmap_bit_position(id)) AS bmc,
          bitmap_or_agg(bm) AS bmo,
          bitmap_and_agg(bm) AS bma,
          hll_sketch_agg(id) AS hsa,
          hll_union_agg(hll) AS hua,
          theta_sketch_agg(id) AS tsa,
          theta_union_agg(th) AS tua,
          theta_intersection_agg(th) AS tia,
          count_min_sketch(id, 0.1d, 0.95d, 42) AS cms
        FROM base
        """
      Then query schema
        """
        root
         |-- rc: long (nullable = false)
         |-- bmc: binary (nullable = false)
         |-- bmo: binary (nullable = false)
         |-- bma: binary (nullable = false)
         |-- hsa: binary (nullable = false)
         |-- hua: binary (nullable = false)
         |-- tsa: binary (nullable = false)
         |-- tua: binary (nullable = false)
         |-- tia: binary (nullable = false)
         |-- cms: binary (nullable = false)
        """

    @spark-4
    Scenario: schema_of_variant_agg declares nullable = false
      When query
        """
        SELECT schema_of_variant_agg(parse_json(CAST(id AS STRING))) AS sova
        FROM range(3)
        """
      Then query schema
        """
        root
         |-- sova: string (nullable = false)
        """

    Scenario: grouping_id declares nullable = false
      When query
        """
        SELECT grouping_id() AS gid
        FROM range(2)
        GROUP BY ROLLUP(id)
        """
      Then query schema
        """
        root
         |-- gid: long (nullable = false)
        """

    Scenario: nullable UDAFs stay nullable even over non-nullable inputs
      When query
        """
        SELECT
          first(id) AS f,
          last(id) AS l,
          min(id) AS mn,
          max(id) AS mx,
          avg(id) AS av,
          try_avg(id) AS tav,
          mode(id) AS md,
          max_by(id, id) AS mxb,
          min_by(id, id) AS mnb,
          regr_slope(CAST(id AS DOUBLE), CAST(id AS DOUBLE)) AS rs,
          percentile(id, 0.5) AS pct,
          approx_percentile(id, 0.5) AS apct,
          bool_and(id >= 0) AS ba,
          bool_or(id >= 0) AS bo,
          kurtosis(id) AS kurt,
          skewness(id) AS skew
        FROM range(3)
        """
      Then query schema
        """
        root
         |-- f: long (nullable = true)
         |-- l: long (nullable = true)
         |-- mn: long (nullable = true)
         |-- mx: long (nullable = true)
         |-- av: double (nullable = true)
         |-- tav: double (nullable = true)
         |-- md: long (nullable = true)
         |-- mxb: long (nullable = true)
         |-- mnb: long (nullable = true)
         |-- rs: double (nullable = true)
         |-- pct: double (nullable = true)
         |-- apct: long (nullable = true)
         |-- ba: boolean (nullable = true)
         |-- bo: boolean (nullable = true)
         |-- kurt: double (nullable = true)
         |-- skew: double (nullable = true)
        """

    @spark-4.2
    Scenario: vector aggregates stay nullable with non-null elements
      When query
        """
        SELECT
          vector_avg(array(CAST(id AS FLOAT))) AS vavg,
          vector_sum(array(CAST(id AS FLOAT))) AS vsum
        FROM range(3)
        """
      Then query schema
        """
        root
         |-- vavg: array (nullable = true)
         |    |-- element: float (containsNull = false)
         |-- vsum: array (nullable = true)
         |    |-- element: float (containsNull = false)
        """

    @sail-only
    Scenario: product stays nullable over non-nullable inputs
      When query
        """
        SELECT product(id + 1) AS prod
        FROM range(3)
        """
      Then query schema
        """
        root
         |-- prod: double (nullable = true)
        """
