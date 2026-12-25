# SPDX-License-Identifier: Apache-2.0

Feature: nth_value IGNORE NULLS, co-located mixed ASC/DESC collect_list, and TIME(p) metadata preservation

  Rule: nth_value honors IGNORE NULLS and RESPECT NULLS across forward and reversed window frames
    Scenario: nth_value IGNORE NULLS and RESPECT NULLS over forward and reversed partitions
      When query
        """
        WITH src AS (
          SELECT /*+ REPARTITION(2, grp) */ grp, id, v
          FROM VALUES
            ('a', 1, CAST(NULL AS STRING)),
            ('a', 2, 'x'),
            ('a', 3, CAST(NULL AS STRING)),
            ('a', 4, 'y'),
            ('a', 5, 'z'),
            ('b', 1, 'p'),
            ('b', 2, CAST(NULL AS STRING)),
            ('b', 3, 'q')
          AS t(grp, id, v)
        )
        SELECT
          grp,
          id,
          nth_value(v, 2) IGNORE NULLS OVER (
            PARTITION BY grp ORDER BY id ASC
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
          ) AS nth2_asc_ignore,
          nth_value(v, 2) RESPECT NULLS OVER (
            PARTITION BY grp ORDER BY id ASC
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
          ) AS nth2_asc_respect,
          nth_value(v, 2) IGNORE NULLS OVER (
            PARTITION BY grp ORDER BY id DESC
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
          ) AS nth2_desc_ignore
        FROM src
        ORDER BY grp, id
        """
      Then query result ordered
        | grp | id | nth2_asc_ignore | nth2_asc_respect | nth2_desc_ignore |
        | a   | 1  | NULL            | NULL             | y                |
        | a   | 2  | NULL            | x                | y                |
        | a   | 3  | NULL            | x                | y                |
        | a   | 4  | y               | x                | y                |
        | a   | 5  | y               | x                | NULL             |
        | b   | 1  | NULL            | NULL             | p                |
        | b   | 2  | NULL            | NULL             | NULL             |
        | b   | 3  | q               | NULL             | NULL             |

    Scenario: nth_value rejects non-positive offset
      When query
        """
        SELECT nth_value(x, 0) OVER (ORDER BY x) FROM VALUES (1), (2) AS t(x)
        """
      Then query error VALUE_OUT_OF_RANGE

    Scenario: nth_value rejects non-foldable volatile offset
      When query
        """
        SELECT nth_value(x, CAST(rand() * 10 AS INT) + 1) OVER (ORDER BY x)
        FROM VALUES (1), (2) AS t(x)
        """
      Then query error NON_FOLDABLE_INPUT

  Rule: collect_list honors reversed window execution when ASC and DESC windows share a SELECT
    Scenario: Co-located collect_list ASC and DESC sliding frames preserve element ordering
      When query
        """
        WITH src AS (
          SELECT /*+ REPARTITION(2, grp) */ grp, k, v
          FROM VALUES
            ('g1', 1, 10),
            ('g1', 2, 20),
            ('g1', 3, 30),
            ('g2', 1, 100),
            ('g2', 2, 200)
          AS t(grp, k, v)
        )
        SELECT
          grp,
          k,
          CAST(collect_list(v) OVER (
            PARTITION BY grp ORDER BY k ASC
            ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING
          ) AS STRING) AS asc_list,
          CAST(collect_list(v) OVER (
            PARTITION BY grp ORDER BY k DESC
            ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING
          ) AS STRING) AS desc_list
        FROM src
        ORDER BY grp, k
        """
      Then query result ordered
        | grp | k | asc_list     | desc_list    |
        | g1  | 1 | [10, 20]     | [20, 10]     |
        | g1  | 2 | [10, 20, 30] | [30, 20, 10] |
        | g1  | 3 | [20, 30]     | [30, 20]     |
        | g2  | 1 | [100, 200]   | [200, 100]   |
        | g2  | 2 | [100, 200]   | [200, 100]   |

  Rule: Conditional, array, map, and window functions preserve widest TIME(p) precision metadata
    @spark-4.1
    Scenario: Conditional and collection functions merge and preserve TIME(p) precision without child metadata mismatch
      Given config spark.sql.timeType.enabled = true
      When query
        """
        WITH t AS (
          SELECT
            id,
            CAST(TIME '12:34:56.12' AS TIME(2)) AS t2,
            CAST(TIME '12:34:56.1234' AS TIME(4)) AS t4,
            TIME '12:34:56.123456' AS t6,
            TIME '12:34:56.1234567' AS t7,
            TIME '12:34:56.123456789' AS t9
          FROM VALUES (1), (2) AS v(id)
        )
        SELECT
          typeof(coalesce(t2, t4)) AS coal_2_4,
          typeof(coalesce(t2, t6)) AS coal_2_6,
          typeof(coalesce(t2, t7)) AS coal_2_7,
          typeof(coalesce(t6, t7)) AS coal_6_7,
          typeof(coalesce(CAST(NULL AS TIME(2)), NULL)) AS coal_2_null,
          typeof(greatest(t2, t4)) AS gr_2_4,
          typeof(greatest(t2, t7)) AS gr_2_7,
          typeof(greatest(t6, t7)) AS gr_6_7,
          typeof(greatest(t2, NULL)) AS gr_2_null,
          typeof(greatest(t2, CAST(NULL AS VOID))) AS gr_2_void,
          typeof(least(t4, t7)) AS le_4_7,
          typeof(least(t2, CAST(NULL AS VOID))) AS le_2_void,
          typeof(nullif(t2, t6)) AS nif_2_6,
          typeof(nullif(t2, t7)) AS nif_2_7,
          typeof(CASE WHEN id = 1 THEN t2 ELSE t4 END) AS case_2_4,
          typeof(CASE WHEN id = 1 THEN t2 ELSE t7 END) AS case_2_7,
          typeof(if(id = 1, t2, NULL)) AS if_2_null,
          typeof(array(t6, t7)) AS arr_6_7,
          typeof(array_append(array(t2), t4)) AS app_2_4,
          typeof(array_append(array(t2), t7)) AS app_2_7,
          typeof(array_append(array(t6), t7)) AS app_6_7,
          typeof(array_append(array(t2), NULL)) AS app_2_null,
          typeof(array_append(array(array(t2)), NULL)) AS app_nest_2_null,
          typeof(array_prepend(array(t2), t7)) AS prep_2_7,
          typeof(array_prepend(array(t2), NULL)) AS prep_2_null,
          typeof(array_prepend(array(array(t2)), NULL)) AS prep_nest_2_null,
          typeof(concat(array(t2), array(t4))) AS conc_2_4,
          typeof(concat(array(t2), array(t7))) AS conc_2_7,
          typeof(array_union(array(t2), array(t7))) AS uni_2_7,
          typeof(array_except(array(t2), array(t4))) AS exc_2_4,
          typeof(array_intersect(array(t2), array(t7))) AS inter_2_7,
          typeof(array_distinct(array(t2, t2))) AS dist_2,
          typeof(array_remove(array(t2), t4)) AS rem_2_4,
          typeof(array_remove(array(t2), NULL)) AS rem_2_null,
          typeof(array_repeat(t2, 2)) AS rep_2,
          typeof(sort_array(array(t2, t2))) AS sort_2,
          typeof(reverse(array(t2, t2))) AS rev_2,
          typeof(slice(array(t2, t2), 1, 1)) AS sl_2,
          typeof(flatten(array(array(t2), array(t4)))) AS flat_2_4,
          typeof(map_keys(map(t2, id))) AS mk_2,
          typeof(map_values(map(id, t4))) AS mv_4,
          typeof(map_concat(map(id, t2), map(id + 10, t4))) AS mc_2_4,
          typeof(element_at(array(t2), 1)) AS el_2,
          typeof(nth_value(t2, 1) IGNORE NULLS OVER (ORDER BY id)) AS win_nth_2,
          typeof(collect_list(t2) OVER (ORDER BY id DESC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)) AS win_cl_2
        FROM t
        WHERE id = 1
        """
      Then query result
        | coal_2_4 | coal_2_6 | coal_2_7 | coal_6_7 | coal_2_null | gr_2_4  | gr_2_7  | gr_6_7  | gr_2_null | gr_2_void | le_4_7  | le_2_void | nif_2_6 | nif_2_7 | case_2_4 | case_2_7 | if_2_null | arr_6_7       | app_2_4       | app_2_7       | app_6_7       | app_2_null    | app_nest_2_null       | prep_2_7      | prep_2_null   | prep_nest_2_null      | conc_2_4      | conc_2_7      | uni_2_7       | exc_2_4       | inter_2_7     | dist_2        | rem_2_4       | rem_2_null    | rep_2         | sort_2        | rev_2         | sl_2          | flat_2_4      | mk_2          | mv_4          | mc_2_4            | el_2    | win_nth_2 | win_cl_2      |
        | time(4)  | time(6)  | time(7)  | time(7)  | time(2)     | time(4) | time(7) | time(7) | time(2)   | time(2)   | time(7) | time(2)   | time(2) | time(2) | time(4)  | time(7)  | time(2)   | array<time(7)> | array<time(4)> | array<time(7)> | array<time(7)> | array<time(2)> | array<array<time(2)>> | array<time(7)> | array<time(2)> | array<array<time(2)>> | array<time(4)> | array<time(7)> | array<time(7)> | array<time(4)> | array<time(7)> | array<time(2)> | array<time(4)> | array<time(2)> | array<time(2)> | array<time(2)> | array<time(2)> | array<time(2)> | array<time(4)> | array<time(2)> | array<time(4)> | map<int,time(4)> | time(2) | time(2)   | array<time(2)> |

    @spark-4.1
    Scenario: coalesce with TIME(6), untyped NULL, and a fallible fallback short-circuits lazily
      Given config spark.sql.timeType.enabled = true
      When query
        """
        SELECT CAST(coalesce(t6, CAST(NULL AS VOID), CAST(raise_error('boom') AS TIME)) AS STRING) AS res
        FROM (SELECT TIME '12:34:56.123456' AS t6 FROM VALUES (1) AS v(id))
        """
      Then query result
        | res             |
        | 12:34:56.123456 |
