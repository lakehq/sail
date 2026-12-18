# SPDX-License-Identifier: Apache-2.0

Feature: Non-nullable UDAFs return non-null defaults on empty inputs and empty window frames

  Rule: Empty table inputs produce non-null defaults matching Spark

    Scenario: grouping_id over empty table with empty grouping set returns 0
      When query
        """
        SELECT grouping_id() AS gid
        FROM (SELECT id FROM range(2) WHERE 1 = 0) AS empty_t
        GROUP BY GROUPING SETS (())
        """
      Then query result
        | gid |
        | 0   |

    Scenario: regr_count over empty table returns 0
      When query
        """
        SELECT regr_count(CAST(id AS DOUBLE), CAST(id AS DOUBLE)) AS rc
        FROM range(3)
        WHERE 1 = 0
        """
      Then query result
        | rc |
        | 0  |

    @spark-4
    Scenario: schema_of_variant_agg over empty table returns VOID
      When query
        """
        SELECT schema_of_variant_agg(parse_json(CAST(id AS STRING))) AS sova
        FROM range(3)
        WHERE 1 = 0
        """
      Then query result
        | sova |
        | VOID |

    Scenario: bitmap aggregates over empty table return full 4KB default bitmaps
      When query
        """
        SELECT
          length(bmc) AS bmc_len,
          substring(hex(bmc), 1, 8) AS bmc_head,
          bitmap_count(bmc) AS bmc_cnt,
          length(bmo) AS bmo_len,
          substring(hex(bmo), 1, 8) AS bmo_head,
          bitmap_count(bmo) AS bmo_cnt,
          length(bma) AS bma_len,
          substring(hex(bma), 1, 8) AS bma_head,
          bitmap_count(bma) AS bma_cnt
        FROM (
          SELECT
            bitmap_construct_agg(bitmap_bit_position(id)) AS bmc,
            bitmap_or_agg(CAST(NULL AS BINARY)) AS bmo,
            bitmap_and_agg(CAST(NULL AS BINARY)) AS bma
          FROM range(3)
          WHERE 1 = 0
        ) AS t
        """
      Then query result
        | bmc_len | bmc_head | bmc_cnt | bmo_len | bmo_head | bmo_cnt | bma_len | bma_head | bma_cnt |
        | 4096    | 00000000 | 0       | 4096    | 00000000 | 0       | 4096    | FFFFFFFF | 32768   |

    @function(sketch)
    Scenario: HLL, theta, and count_min_sketch over empty table return valid non-null empty sketches
      When query
        """
        WITH empty_sketches AS (
          SELECT
            hll_sketch_agg(id, 14) AS hll14,
            hll_union_agg(CAST(NULL AS BINARY)) AS hll_u,
            theta_sketch_agg(id) AS theta_s,
            theta_union_agg(CAST(NULL AS BINARY)) AS theta_u,
            count_min_sketch(id, 0.1d, 0.95d, 42) AS cms
          FROM range(3)
          WHERE 1 = 0
        ),
        non_empty AS (
          SELECT hll_sketch_agg(id, 14) AS hll14_ne FROM range(1)
        )
        SELECT
          hll14 IS NOT NULL AS hll14_nn,
          hll_sketch_estimate(hll14) AS hll14_est,
          hll_sketch_estimate(hll_union(hll14, hll14_ne, false)) AS hll14_union_est,
          hll_u IS NOT NULL AS hllu_nn,
          hll_sketch_estimate(hll_u) AS hllu_est,
          theta_s IS NOT NULL AS thetas_nn,
          theta_sketch_estimate(theta_s) AS thetas_est,
          theta_u IS NOT NULL AS thetau_nn,
          theta_sketch_estimate(theta_u) AS thetau_est,
          cms IS NOT NULL AS cms_nn,
          length(cms) > 0 AS cms_nonempty
        FROM empty_sketches CROSS JOIN non_empty
        """
      Then query result
        | hll14_nn | hll14_est | hll14_union_est | hllu_nn | hllu_est | thetas_nn | thetas_est | thetau_nn | thetau_est | cms_nn | cms_nonempty |
        | true     | 0         | 1               | true    | 0        | true      | 0          | true      | 0          | true   | true         |

    @function(sketch)
    Scenario: empty hll_sketch_agg(col, 14) rejects strict union with lgConfigK = 12
      When query
        """
        WITH empty_k14 AS (
          SELECT hll_sketch_agg(id, 14) AS s FROM range(3) WHERE 1 = 0
        ),
        non_empty_k12 AS (
          SELECT hll_sketch_agg(id, 12) AS s FROM range(1)
        )
        SELECT hll_union(empty_k14.s, non_empty_k12.s, false)
        FROM empty_k14 CROSS JOIN non_empty_k12
        """
      Then query error (HLL_UNION_DIFFERENT_LG_K|different lgConfigK)

    @function(sketch)
    Scenario: theta_intersection_agg over empty table errors cleanly
      When query
        """
        SELECT theta_intersection_agg(b)
        FROM (SELECT CAST(NULL AS BINARY) AS b WHERE 1 = 0) AS t
        """
      Then query error (infinite set|without any non-null input sketches)

  Rule: Empty window frames invoke non-null defaults without emitting NULL

    Scenario: regr_count and bitmap aggregates over an empty leading window frame
      When query
        """
        WITH src AS (
          SELECT
            id,
            CAST(id + 1 AS BIGINT) AS pos,
            bitmap_construct_agg(bitmap_bit_position(id + 1)) OVER (PARTITION BY id) AS bm
          FROM range(3)
        ),
        win AS (
          SELECT
            id,
            regr_count(CAST(pos AS DOUBLE), CAST(pos AS DOUBLE)) OVER w AS rc,
            bitmap_construct_agg(bitmap_bit_position(pos)) OVER w AS bmc,
            bitmap_or_agg(bm) OVER w AS bmo,
            bitmap_and_agg(bm) OVER w AS bma
          FROM src
          WINDOW w AS (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)
        )
        SELECT
          id,
          rc,
          length(bmc) AS bmc_len,
          bitmap_count(bmc) AS bmc_cnt,
          length(bmo) AS bmo_len,
          bitmap_count(bmo) AS bmo_cnt,
          length(bma) AS bma_len,
          substring(hex(bma), 1, 4) AS bma_head,
          bitmap_count(bma) AS bma_cnt
        FROM win
        ORDER BY id
        """
      Then query result ordered
        | id | rc | bmc_len | bmc_cnt | bmo_len | bmo_cnt | bma_len | bma_head | bma_cnt |
        | 0  | 0  | 4096    | 0       | 4096    | 0       | 4096    | FFFF     | 32768   |
        | 1  | 1  | 4096    | 1       | 4096    | 1       | 4096    | 0100     | 1       |
        | 2  | 2  | 4096    | 2       | 4096    | 2       | 4096    | 0000     | 0       |

    @function(sketch)
    Scenario: hll_sketch_agg with custom lgConfigK = 14 over an empty window frame preserves lgConfigK
      When query
        """
        WITH win AS (
          SELECT
            id,
            hll_sketch_agg(id, 14) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS hll14
          FROM range(3)
        ),
        ref AS (
          SELECT hll_sketch_agg(id, 14) AS ref14 FROM VALUES (99) AS t(id)
        )
        SELECT
          id,
          hll14 IS NOT NULL AS non_null,
          hll_sketch_estimate(hll14) AS est,
          hll_sketch_estimate(hll_union(hll14, ref14, false)) AS union_with_k14
        FROM win CROSS JOIN ref
        ORDER BY id
        """
      Then query result ordered
        | id | non_null | est | union_with_k14 |
        | 0  | true     | 0   | 1              |
        | 1  | true     | 1   | 2              |
        | 2  | true     | 2   | 3              |

    @function(sketch)
    Scenario: empty window frame hll_sketch_agg(col, 14) rejects strict union with lgConfigK = 12
      When query
        """
        WITH win AS (
          SELECT
            id,
            hll_sketch_agg(id, 14) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS hll14
          FROM range(2)
        ),
        ref12 AS (
          SELECT hll_sketch_agg(id, 12) AS s12 FROM VALUES (99) AS t(id)
        )
        SELECT hll_union(hll14, s12, false)
        FROM win CROSS JOIN ref12
        WHERE id = 0
        """
      Then query error (HLL_UNION_DIFFERENT_LG_K|different lgConfigK)

    @function(sketch)
    Scenario: hll_union_agg, theta_sketch_agg, and theta_union_agg over an empty window frame return valid empty sketches
      When query
        """
        WITH src AS (
          SELECT
            id,
            hll_sketch_agg(id) OVER (PARTITION BY id) AS hll_row,
            theta_sketch_agg(id) OVER (PARTITION BY id) AS th_row
          FROM range(3)
        ),
        win AS (
          SELECT
            id,
            hll_union_agg(hll_row) OVER w AS hua,
            theta_sketch_agg(id) OVER w AS tsa,
            theta_union_agg(th_row) OVER w AS tua
          FROM src
          WINDOW w AS (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)
        )
        SELECT
          id,
          hua IS NOT NULL AS hua_nn,
          hll_sketch_estimate(hua) AS hua_est,
          tsa IS NOT NULL AS tsa_nn,
          theta_sketch_estimate(tsa) AS tsa_est,
          tua IS NOT NULL AS tua_nn,
          theta_sketch_estimate(tua) AS tua_est
        FROM win
        ORDER BY id
        """
      Then query result ordered
        | id | hua_nn | hua_est | tsa_nn | tsa_est | tua_nn | tua_est |
        | 0  | true   | 0       | true   | 0       | true   | 0       |
        | 1  | true   | 1       | true   | 1       | true   | 1       |
        | 2  | true   | 2       | true   | 2       | true   | 2       |

    @function(sketch)
    Scenario: count_min_sketch over an empty window frame matches the exact empty sketch for bound (eps, confidence, seed)
      When query
        """
        WITH empty_ref AS (
          SELECT count_min_sketch(id, 0.1d, 0.95d, 42) AS empty_cms
          FROM range(3)
          WHERE 1 = 0
        ),
        win AS (
          SELECT
            id,
            count_min_sketch(id, 0.1d, 0.95d, 42) OVER (
              ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
            ) AS cms
          FROM range(3)
        )
        SELECT
          id,
          cms IS NOT NULL AS non_null,
          hex(cms) = hex(empty_cms) AS matches_empty
        FROM win CROSS JOIN empty_ref
        ORDER BY id
        """
      Then query result ordered
        | id | non_null | matches_empty |
        | 0  | true     | true          |
        | 1  | true     | false         |
        | 2  | true     | false         |

    @function(sketch)
    Scenario: theta_intersection_agg over an empty window frame errors cleanly instead of returning NULL
      When query
        """
        WITH src AS (
          SELECT
            id,
            theta_sketch_agg(id) OVER (PARTITION BY id) AS th_row
          FROM range(2)
        )
        SELECT
          theta_intersection_agg(th_row) OVER (
            ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
          ) AS tia
        FROM src
        """
      Then query error (infinite set|without any non-null input sketches)
