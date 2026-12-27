# SPDX-License-Identifier: Apache-2.0

Feature: SPARK-60315 3-valued logic ANSI short-circuiting and guarded filter/join pushdown
  Validates left-to-right fallibility barriers across scans, joins, aggregations,
  windows, projections, unnest, and extensions, together with Spark 4.4+ SPARK-60315
  3-valued-logic short-circuiting where only FALSE stops AND and only TRUE stops OR.

  Rule: Left-to-right fallibility barrier prevents unsafe filter and join-key pushdown

    Scenario: INNER JOIN and LEFT JOIN keep fallible WHERE equalities above earlier ON filters
      Given config spark.sql.ansi.enabled = true
      When query
        """
        WITH
          l(id, a, s, d) AS (VALUES (1, 10, '100', DATE '2024-01-01'), (2, -10, 'not-an-int', DATE '2024-01-02')),
          r(id, b, x, s, d, ok, ok2) AS (
            VALUES
              (1, 5, 100, '2024-01-01', DATE '2024-01-01', true, false),
              (2, 5, 200, 'not-a-date', DATE '2024-01-02', false, true)
          ),
          m(id, ok) AS (VALUES (1, true), (2, false))
        SELECT
          (SELECT count(*) FROM l JOIN r ON l.id = r.id AND l.a + r.b > 0 WHERE CAST(l.s AS INT) = r.x) AS inner_int_cnt,
          (SELECT count(*) FROM l JOIN r ON l.id = r.id AND l.a + r.b > 0 WHERE CAST(r.s AS DATE) = l.d) AS inner_date_cnt,
          (SELECT count(*) FROM l LEFT JOIN r ON l.id = r.id AND l.a + r.b > 0 WHERE CAST(r.s AS DATE) = l.d) AS left_date_cnt,
          (SELECT count(*) FROM l JOIN m ON l.id = m.id AND m.ok JOIN r ON l.id = r.id WHERE CAST(l.s AS INT) = r.x) AS multi_join_cnt,
          (SELECT count(*) FROM l JOIN r ON l.id = r.id WHERE (r.ok AND CAST(l.s AS INT) = 100) OR (r.ok2 AND l.id = 2)) AS or_join_cnt,
          (SELECT count(*) FROM VALUES (1, '100'), (2, 'bad_false'), (3, 'bad_unmatched') AS lj_l(id, s) LEFT JOIN VALUES (1, true), (2, false) AS lj_r(id, ok) ON lj_l.id = lj_r.id WHERE lj_r.ok AND CAST(lj_l.s AS INT) = 100) AS left_guard_cnt
        """
      Then query result
        | inner_int_cnt | inner_date_cnt | left_date_cnt | multi_join_cnt | or_join_cnt | left_guard_cnt |
        | 1             | 1              | 1             | 1              | 2           | 1              |

    Scenario: Projection, Aggregate HAVING, Window, Unnest, Extension, Subquery, and simplify_predicates respect fallibility barrier
      Given config spark.sql.ansi.enabled = true
      When query
        """
        WITH
          t(id, x, s, arr) AS (
            VALUES
              (1, 1, '2', array(1)),
              (2, 0, 'bad', array(1))
          ),
          ok_ids(y) AS (VALUES (1))
        SELECT
          (SELECT count(*) FROM t WHERE x > 0 AND x = 1 AND CAST(s AS INT) = 2) AS simp_cnt,
          (SELECT count(*) FROM t WHERE EXISTS (SELECT 1 FROM ok_ids WHERE y = t.id) AND x = 1 AND CAST(s AS INT) = 2) AS subq_cnt,
          (SELECT count(*) FROM (SELECT id, x, s FROM t WHERE x = 1) p WHERE CAST(s AS INT) = 2) AS proj_cnt,
          (SELECT count(*) FROM (SELECT id, min(x) AS mx, min(s) AS ms FROM t GROUP BY id HAVING min(x) = 1) a WHERE CAST(ms AS INT) = 2) AS agg_cnt,
          (SELECT count(*) FROM (SELECT id, x, s, row_number() OVER (ORDER BY id) AS rn FROM t) w WHERE rn = 1 AND CAST(s AS INT) = 2) AS win_cnt,
          (SELECT count(*) FROM t LATERAL VIEW explode(arr) e AS elem WHERE x = 1 AND CAST(s AS INT) = 2) AS unnest_cnt,
          (SELECT count(*) FROM (SELECT id, x, s, spark_partition_id() AS pid FROM t) ext WHERE pid >= 0 AND x = 1 AND CAST(s AS INT) = 2) AS ext_cnt
        """
      Then query result
        | simp_cnt | subq_cnt | proj_cnt | agg_cnt | win_cnt | unnest_cnt | ext_cnt |
        | 1        | 1        | 1        | 1       | 1       | 1          | 1       |

    Scenario: TableScan filter barrier prevents fallible cast from overtaking earlier filter on Parquet scan
      Given variable location for temporary directory fallibility_parquet_scan
      Given final statement
        """
        DROP TABLE IF EXISTS fallibility_parquet_scan
        """
      Given config spark.sql.ansi.enabled = true
      Given statement template
        """
        CREATE TABLE fallibility_parquet_scan (x INT, s STRING)
        USING parquet
        LOCATION {{ location.sql }}
        """
      Given statement
        """
        INSERT INTO fallibility_parquet_scan VALUES (1, '2'), (2, 'not-an-int')
        """
      When query
        """
        SELECT x, CAST(s AS INT) AS v
        FROM fallibility_parquet_scan
        WHERE x = 1 AND CAST(s AS INT) = 2
        """
      Then query result
        | x | v |
        | 1 | 2 |

    Scenario: ANSI TIMESTAMP_LTZ <-> TIMESTAMP_NTZ overflow, OR short-circuit, to_timestamp, and convert_timezone are guarded on filtered-out rows
      Given config spark.sql.session.timeZone = +05:30
      Given config spark.sql.ansi.enabled = true
      When query
        """
        WITH t(id, ts1, ts2, ntz1, ntz2, s, tz) AS (
          VALUES
            (1, timestamp_micros(0), timestamp_micros(0), TIMESTAMP_NTZ '2024-01-15 10:00:00', TIMESTAMP_NTZ '2024-01-15 10:00:00', '2024-01-15', 'UTC'),
            (2, timestamp_micros(9223372036854775807L), timestamp_micros(0), TIMESTAMP_NTZ '-290308-12-21 19:59:05.224192', TIMESTAMP_NTZ '2024-01-15 10:00:00', 'not-a-date', 'Not/AZone')
        )
        SELECT
          (SELECT count(*) FROM t WHERE id = 1 AND CAST(ts1 AS TIMESTAMP_NTZ) = CAST(ts2 AS TIMESTAMP_NTZ)) AS ltz_to_ntz_cnt,
          (SELECT count(*) FROM t WHERE id = 1 AND CAST(ntz1 AS TIMESTAMP) = CAST(ntz2 AS TIMESTAMP)) AS ntz_to_ltz_cnt,
          (SELECT count(*) FROM t WHERE id = 1 AND to_timestamp(s, 'yyyy-MM-dd') IS NOT NULL) AS to_ts_cnt,
          (SELECT count(*) FROM t WHERE id = 1 AND convert_timezone(tz, 'UTC', TIMESTAMP_NTZ '2024-01-15 10:00:00') IS NOT NULL) AS ctz_cnt,
          (SELECT count(*) FROM t WHERE id = 2 OR CAST(s AS DATE) IS NOT NULL) AS or_sc_cnt
        """
      Then query result
        | ltz_to_ntz_cnt | ntz_to_ltz_cnt | to_ts_cnt | ctz_cnt | or_sc_cnt |
        | 1              | 1              | 1         | 1       | 2         |

    @spark-4.1
    Scenario: Fallibility barrier guards make_time, time_from_seconds, and TIME interval subtraction on filtered-out rows
      Given config spark.sql.timeType.enabled = true
      Given config spark.sql.ansi.enabled = true
      When query
        """
        WITH t(id, h, sec, tm) AS (
          VALUES
            (1, 10, 60, TIME '10:00:00'),
            (2, 25, -1, TIME '00:00:00')
        )
        SELECT
          (SELECT count(*) FROM t WHERE id = 1 AND make_time(h, 0, 0) IS NOT NULL) AS mt_cnt,
          (SELECT count(*) FROM t WHERE id = 1 AND time_from_seconds(sec) IS NOT NULL) AS tfs_cnt,
          (SELECT count(*) FROM t WHERE id = 1 AND (tm - INTERVAL '1' HOUR) >= TIME '00:00:00') AS tsub_cnt
        """
      Then query result
        | mt_cnt | tfs_cnt | tsub_cnt |
        | 1      | 1       | 1        |

  Rule: SPARK-60315 3-valued logic evaluates fallible RHS on NULL guards while short-circuiting FALSE (AND) and TRUE (OR)

    @sail-only
    Scenario: SELECT, WHERE, CASE WHEN, IF, and AGG FILTER short-circuit on FALSE (AND) / TRUE (OR) when NULL rows have valid RHS
      Given config spark.sql.ansi.enabled = true
      When query
        """
        WITH t(id, g, s, x) AS (
          VALUES
            (1, true, '10', 2),
            (2, false, 'bad_on_false', 0),
            (3, CAST(NULL AS BOOLEAN), '20', 5),
            (4, CAST(NULL AS BOOLEAN), '-5', 5)
        )
        SELECT
          id,
          g AND CAST(s AS INT) > 0 AS val_and,
          (NOT g) OR CAST(s AS INT) > 0 AS val_or,
          CASE WHEN g AND CAST(s AS INT) > 0 THEN 1 ELSE 0 END AS case_and,
          IF(g AND 10 / x > 0, 1, 0) AS if_div
        FROM t
        ORDER BY id
        """
      Then query result ordered
        | id | val_and | val_or | case_and | if_div |
        | 1  | true    | true   | 1        | 1      |
        | 2  | false   | true   | 0        | 0      |
        | 3  | NULL    | true   | 0        | 0      |
        | 4  | false   | NULL   | 0        | 0      |
      When query
        """
        WITH t(id, g, s) AS (
          VALUES
            (1, true, '10'),
            (2, false, 'bad_on_false'),
            (3, CAST(NULL AS BOOLEAN), '20')
        )
        SELECT
          (SELECT collect_list(id) FROM t WHERE g AND CAST(s AS INT) > 0) AS where_ids,
          (SELECT sum(id) FILTER (WHERE g AND CAST(s AS INT) > 0) FROM t) AS filt_sum
        """
      Then query result
        | where_ids | filt_sum |
        | [1]       | 1        |

    @sail-only
    Scenario Outline: SPARK-60315 raises ANSI error on NULL AND fallible and NULL OR fallible across <context>
      Given config spark.sql.ansi.enabled = true
      When query
        """
        <sql>
        """
      Then query error (?i)(CAST_INVALID_INPUT|cannot cast)

      Examples:
        | context          | sql                                                                                                                                                                       |
        | SELECT AND       | SELECT g AND CAST(s AS INT) > 0 FROM VALUES (1, true, '10'), (2, false, 'bad_on_false'), (3, CAST(NULL AS BOOLEAN), 'bad_on_null') AS t(id, g, s)                         |
        | SELECT OR        | SELECT g OR CAST(s AS INT) > 0 FROM VALUES (false, '10'), (true, 'bad_true'), (CAST(NULL AS BOOLEAN), 'bad_null') AS t(g, s)                                              |
        | WHERE AND        | SELECT id FROM VALUES (1, true, '10'), (2, false, 'bad_on_false'), (3, CAST(NULL AS BOOLEAN), 'bad_on_null') AS t(id, g, s) WHERE g AND CAST(s AS INT) > 0                |
        | CASE WHEN AND    | SELECT CASE WHEN g AND CAST(s AS INT) > 0 THEN 1 ELSE 0 END FROM VALUES (1, true, '10'), (2, false, 'bad_on_false'), (3, CAST(NULL AS BOOLEAN), 'bad_on_null') AS t(id, g, s) |
        | AGG FILTER       | SELECT sum(id) FILTER (WHERE g AND CAST(s AS INT) > 0) FROM VALUES (1, true, '10'), (2, false, 'bad_on_false'), (3, CAST(NULL AS BOOLEAN), 'bad_on_null') AS t(id, g, s)  |
        | JOIN ON residual | SELECT a.id FROM VALUES (1, true), (2, false), (3, CAST(NULL AS BOOLEAN)) AS a(id, g) LEFT JOIN VALUES (1, '10'), (2, 'bad_on_false'), (3, 'bad_on_null') AS t(id, s) ON a.id = t.id AND a.g AND CAST(t.s AS INT) > 0 |

    @sail-only
    Scenario: Chained 3-conjunct nullable guards (g1 AND g2 AND fallible) preserve 3VL without exponential plan blowup
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT
          id,
          g1 AND g2 AND CAST(s AS INT) > 0 AS res
        FROM VALUES
          (1, CAST(NULL AS BOOLEAN), false, 'bad_when_g2_false'),
          (2, false, CAST(NULL AS BOOLEAN), 'bad_when_g1_false'),
          (3, true, true, '42'),
          (4, CAST(NULL AS BOOLEAN), true, '42'),
          (5, CAST(NULL AS BOOLEAN), true, '-1')
        AS t(id, g1, g2, s)
        ORDER BY id
        """
      Then query result ordered
        | id | res   |
        | 1  | false |
        | 2  | false |
        | 3  | true  |
        | 4  | NULL  |
        | 5  | false |
      When query
        """
        SELECT g1 AND g2 AND CAST(s AS INT) > 0
        FROM VALUES
          (CAST(NULL AS BOOLEAN), false, 'bad_ok'),
          (CAST(NULL AS BOOLEAN), CAST(NULL AS BOOLEAN), 'bad_on_both_null')
        AS t(g1, g2, s)
        """
      Then query error (?i)(CAST_INVALID_INPUT|cannot cast)
      When query
        """
        SELECT id
        FROM VALUES
          (1, true, '10', true, 2),
          (2, CAST(NULL AS BOOLEAN), 'bad_before_false_conjunct', false, 0)
        AS t(id, g1_nullable, s, g2_false, x)
        WHERE g1_nullable AND CAST(s AS INT) > 0 AND g2_false AND 1 / x > 0
        """
      Then query error (?i)(CAST_INVALID_INPUT|cannot cast)

    Scenario: Decimal overflow and partial scalar functions short-circuit on FALSE guards under ANSI mode
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT
          id,
          flag AND (d * d > 0) AS dec_ok,
          flag AND (length(bin(dbl)) > 0) AS bin_ok,
          flag AND (elt(idx, 'a', 'b') = 'a') AS elt_ok,
          flag AND (round(tiny_v, -1) >= 0) AS round_ok,
          flag AND (url_decode(enc) = 'a') AS url_dec_ok,
          flag AND (make_ym_interval(yrs) IS NOT NULL) AS ym_ok,
          flag AND (date_trunc(unit_s, TIMESTAMP '2024-01-01 00:00:00') IS NOT NULL) AS dtrunc_ok
        FROM VALUES
          (1, false, CAST('100000000000000000000' AS DECIMAL(38, 0)), CAST(1e100 AS DOUBLE), 0, 127Y, '%ZZ', 2147483647, 'bad_unit'),
          (2, true, CAST('2' AS DECIMAL(38, 0)), CAST(5.0 AS DOUBLE), 1, 12Y, 'a', 1, 'YEAR')
        AS t(id, flag, d, dbl, idx, tiny_v, enc, yrs, unit_s)
        ORDER BY id
        """
      Then query result ordered
        | id | dec_ok | bin_ok | elt_ok | round_ok | url_dec_ok | ym_ok | dtrunc_ok |
        | 1  | false  | false  | false  | false    | false      | false | false     |
        | 2  | true   | true   | true   | true     | true       | true  | true      |

    Scenario: Upstream bitwise, math, string, and extreme-date functions short-circuit on FALSE guards under ANSI mode
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT
          id,
          flag AND (bit_get(5, bit_pos) = 1Y) AS bit_ok,
          flag AND (pow(pow_base, pow_exp) > 0.0D) AS pow_ok,
          flag AND (split_part(csv_s, ',', part_num) = 'a') AS split_ok,
          flag AND (substr(str_s, 1, sub_len) = 'ab') AS substr_ok,
          flag AND (trunc(date_from_unix_date(min_d), 'WEEK') IS NOT NULL) AS trunc_ok,
          flag AND (last_day(date_from_unix_date(max_d)) IS NOT NULL) AS lday_ok
        FROM VALUES
          (1, false, -1, 0.0D, -1.0D, 'a,b', 0, 'abcd', -1, -2147483648, 2147483647),
          (2, true, 0, 2.0D, 3.0D, 'a,b', 1, 'abcd', 2, 19723, 19723)
        AS t(id, flag, bit_pos, pow_base, pow_exp, csv_s, part_num, str_s, sub_len, min_d, max_d)
        ORDER BY id
        """
      Then query result ordered
        | id | bit_ok | pow_ok | split_ok | substr_ok | trunc_ok | lday_ok |
        | 1  | false  | false  | false    | false     | false    | false   |
        | 2  | true   | true   | true     | true      | true     | true    |

    @sail-only
    Scenario: Literal-argument fallible functions and multi-char mask short-circuit on FALSE guards under ANSI mode
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT
          flag AND (bit_get(5, -1) = 1Y) AS bit_lit,
          flag AND (pow(0.0D, -1.0D) > 0.0D) AS pow_lit,
          flag AND (split_part('a,b', ',', 0) = 'a') AS split_lit,
          flag AND (substr('abcd', 1, -1) = 'ab') AS substr_lit,
          flag AND (trunc(date_from_unix_date(-2147483648), 'WEEK') IS NOT NULL) AS trunc_lit,
          flag AND (last_day(date_from_unix_date(2147483647)) IS NOT NULL) AS lday_lit,
          flag AND (mask(s, 'XX') IS NOT NULL) AS mask_bad
        FROM VALUES
          (false, 'Abc123')
        AS t(flag, s)
        """
      Then query result
        | bit_lit | pow_lit | split_lit | substr_lit | trunc_lit | lday_lit | mask_bad |
        | false   | false   | false     | false      | false     | false    | false    |

    Scenario: Fallible outer WHERE pushed through GROUP BY, Window, UNION ALL, or DISTINCT stays guarded by inner WHERE
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT s, cnt FROM (
          SELECT s, count(*) AS cnt
          FROM VALUES ('not_an_int'), ('42') AS t(s)
          WHERE s LIKE '4%'
          GROUP BY s
        ) a
        WHERE CAST(a.s AS INT) > 0
        """
      Then query result
        | s  | cnt |
        | 42 | 1   |
      When query
        """
        SELECT s, rn FROM (
          SELECT s, row_number() OVER (PARTITION BY s ORDER BY s) AS rn
          FROM VALUES ('not_an_int'), ('42') AS t(s)
          WHERE s LIKE '4%'
        ) w
        WHERE CAST(w.s AS INT) > 0
        """
      Then query result
        | s  | rn |
        | 42 | 1  |
      When query
        """
        SELECT s FROM (
          SELECT s FROM VALUES ('not_an_int'), ('42') AS t1(s) WHERE s LIKE '4%'
          UNION ALL
          SELECT s FROM VALUES ('10') AS t2(s) WHERE s LIKE '1%'
        ) u
        WHERE CAST(u.s AS INT) > 0
        ORDER BY s
        """
      Then query result ordered
        | s  |
        | 10 |
        | 42 |
      When query
        """
        SELECT s FROM (
          SELECT DISTINCT s
          FROM VALUES ('not_an_int'), ('42') AS t(s)
          WHERE s LIKE '4%'
        ) d
        WHERE CAST(d.s AS INT) > 0
        """
      Then query result
        | s  |
        | 42 |

    Scenario: Decimal division and modulo pre-scaling overflow short-circuits on FALSE guards in ANSI and non-ANSI modes
      Given config spark.sql.ansi.enabled = true
      When query
        """
        SELECT
          id,
          flag AND (d / CAST('2.00000' AS DECIMAL(10, 5))) > 0 AS div_lit_ok,
          flag AND (d % CAST('2.00000' AS DECIMAL(10, 5))) > 0 AS mod_lit_ok,
          flag AND (d2 > 0 AND (d / d2) > 0) AS div_col_ok
        FROM VALUES
          (1, false, CAST('99999999999999999999999999999999999999' AS DECIMAL(38, 0)), CAST('0.01' AS DECIMAL(10, 2))),
          (2, true, CAST('3' AS DECIMAL(38, 0)), CAST('1.00' AS DECIMAL(10, 2)))
        AS t(id, flag, d, d2)
        ORDER BY id
        """
      Then query result ordered
        | id | div_lit_ok | mod_lit_ok | div_col_ok |
        | 1  | false      | false      | false      |
        | 2  | true       | true       | true       |
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT
          id,
          flag AND (d / CAST('2.00000' AS DECIMAL(10, 5))) > 0 AS div_lit_ok,
          flag AND (d % CAST('2.00000' AS DECIMAL(10, 5))) > 0 AS mod_lit_ok,
          flag AND (d2 > 0 AND (d / d2) > 0) AS div_col_ok
        FROM VALUES
          (1, false, CAST('99999999999999999999999999999999999999' AS DECIMAL(38, 0)), CAST('0.01' AS DECIMAL(10, 2))),
          (2, true, CAST('3' AS DECIMAL(38, 0)), CAST('1.00' AS DECIMAL(10, 2)))
        AS t(id, flag, d, d2)
        ORDER BY id
        """
      Then query result ordered
        | id | div_lit_ok | mod_lit_ok | div_col_ok |
        | 1  | false      | false      | false      |
        | 2  | true       | true       | true       |

    @sail-only
    Scenario: Non-ANSI fallible datetime, formatting, width_bucket, and pad functions short-circuit on FALSE guards
      Given config spark.sql.ansi.enabled = false
      When query
        """
        SELECT
          id,
          flag AND (unix_timestamp('2024-01-01', dt_fmt) IS NOT NULL) AS ut_ok,
          flag AND (to_char(CAST(42 AS DECIMAL(10, 0)), num_fmt) IS NOT NULL) AS tc_ok,
          flag AND (next_day(date_from_unix_date(max_d), 'MON') IS NOT NULL) AS nd_ok,
          flag AND (width_bucket(5.0D, 0.0D, 10.0D, nb) >= 0) AS wb_ok,
          flag AND (length(lpad('a', pad_len, 'x')) >= 0) AS lpad_ok,
          flag AND (length(rpad('a', pad_len, 'x')) >= 0) AS rpad_ok
        FROM VALUES
          (1, false, 'BAD_PATTERN', 'INVALID', 2147483647, 9223372036854775807L, 2147483648L),
          (2, true, 'yyyy-MM-dd', '999', 19723, 5L, 4L)
        AS t(id, flag, dt_fmt, num_fmt, max_d, nb, pad_len)
        ORDER BY id
        """
      Then query result ordered
        | id | ut_ok | tc_ok | nd_ok | wb_ok | lpad_ok | rpad_ok |
        | 1  | false | false | false | false | false   | false   |
        | 2  | true  | true  | true  | true  | true    | true    |
