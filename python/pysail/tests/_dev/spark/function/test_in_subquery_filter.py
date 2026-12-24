# SPDX-License-Identifier: Apache-2.0

# SQL fragments come from fixed test parameters.
# ruff: noqa: S608

import pyspark.sql.functions as F  # noqa: N812
import pytest


@pytest.fixture(scope="module")
def membership_views(spark):
    left = [(0, 1, 10), (1, 2, 20), (2, 3, 30), (3, 4, 40), (4, None, 10), (5, 1, None), (6, None, None)]
    right = [(1, 10), (1, 10), (2, 21), (None, 20), (2, None)]
    spark.createDataFrame(left, "id INT, k INT, v INT").createOrReplaceTempView("in_outer")
    spark.createDataFrame(right, "k INT, v INT").createOrReplaceTempView("in_inner")
    try:
        yield
    finally:
        spark.catalog.dropTempView("in_outer")
        spark.catalog.dropTempView("in_inner")


@pytest.mark.parametrize(
    ("predicate", "ids"),
    [
        pytest.param("{included}", [0, 1, 5], id="direct-in"),
        pytest.param("{excluded}", [], id="direct-not-in"),
        pytest.param("NOT {included}", [], id="direct-negation"),
        pytest.param("id = 2 OR {included}", [0, 1, 2, 5], id="or-in"),
        pytest.param("id = 2 OR {excluded}", [2], id="or-not-in"),
        pytest.param("{included} IS NULL", [], id="is-null"),
        pytest.param("{included} IS NOT NULL", list(range(7)), id="is-not-null"),
        pytest.param("false <=> {included}", [2, 3, 4, 6], id="reversed-null-safe-comparison"),
        pytest.param("{included} <=> CAST(NULL AS BOOLEAN)", [], id="null-safe-null"),
        pytest.param("{included} IS FALSE", [2, 3, 4, 6], id="is-false"),
        pytest.param("{included} = false", [], id="ordinary-equality"),
        pytest.param("{included} = (1 = 2)", [], id="folded-equality"),
        pytest.param("((1 = 2) = {included}) <=> false", list(range(7)), id="nested-folded-equality"),
        pytest.param("{included} != true", [], id="ordinary-inequality"),
        pytest.param("{excluded} = false", [0, 1, 5], id="ordinary-negated-equality"),
        pytest.param("{excluded} IS NULL", [], id="not-in-is-null"),
        pytest.param("{excluded} <=> false", list(range(7)), id="not-in-null-safe-false"),
        pytest.param("coalesce({included}, true)", [0, 1, 5], id="coalesce"),
        pytest.param("NOT CAST({included} AS BOOLEAN)", [], id="negated-identity-cast"),
        pytest.param("NOT IF(1 = 1, {included}, false)", [], id="negated-identity-if"),
        pytest.param("NOT coalesce({included}, NULL)", [], id="negated-identity-coalesce"),
        pytest.param("NOT coalesce(CAST(NULL AS BOOLEAN), {included})", [], id="negated-identity-typed-null"),
        pytest.param("NOT coalesce({included}, false)", [2, 3, 4, 6], id="negated-coalesce"),
        pytest.param("CASE WHEN id >= 0 THEN {included} ELSE false END <=> false", [2, 3, 4, 6], id="case"),
        pytest.param("id > 0 AND {included} <=> false", [2, 3, 4, 6], id="and-null-sensitive"),
        pytest.param("id = 0 OR {included} <=> false", [0, 2, 3, 4, 6], id="or-null-sensitive"),
        pytest.param(
            "(o.k IN (SELECT r.k FROM in_inner r WHERE r.v <= o.v)) <=> false",
            [1, 2, 3, 4, 5, 6],
            id="correlated-in",
        ),
        pytest.param(
            "(o.k NOT IN (SELECT r.k FROM in_inner r WHERE r.v <= o.v)) <=> false",
            [0, 1, 2, 3, 4],
            id="correlated-not-in",
        ),
        pytest.param("(o.k IN (SELECT r.k FROM in_inner r WHERE false)) <=> false", list(range(7)), id="empty-in"),
        pytest.param("(o.k NOT IN (SELECT r.k FROM in_inner r WHERE false)) <=> false", [], id="empty-not-in"),
        pytest.param(
            "(o.k IN (SELECT count(*) FROM in_inner r WHERE false)) <=> false",
            list(range(7)),
            id="empty-global-aggregate",
        ),
        pytest.param(
            "(o.k IN (SELECT count(*) FROM in_inner r WHERE r.v = o.v)) <=> false",
            list(range(7)),
            id="correlated-aggregate",
        ),
        pytest.param(
            "(o.k IN (SELECT sum(r.k) FROM in_inner r WHERE r.v = o.v HAVING count(*) > 0)) <=> false",
            list(range(7)),
            id="correlated-having",
        ),
        pytest.param("(o.k > 0) IS NULL", [4, 6], id="nullable-boolean-control"),
        pytest.param("({included} = false) <=> false", list(range(7)), id="nested-equality"),
        pytest.param("({excluded} != true) <=> false", [2, 3, 4, 6], id="nested-inequality"),
        pytest.param("(NOT ({included} = (1 = 1))) <=> false", list(range(7)), id="negated-folded-true"),
        pytest.param("(NOT ({included} = false)) <=> false", [2, 3, 4, 6], id="negated-folded-false"),
        pytest.param("(NOT {included}) <=> false", list(range(7)), id="value-negation"),
        pytest.param("(NOT NOT {included}) <=> false", [2, 3, 4, 6], id="double-negation"),
        pytest.param("(NOT ({included} OR id = 2)) <=> false", list(range(7)), id="negated-or"),
        pytest.param("(NOT ({included} AND id = 0)) <=> false", [0], id="negated-and"),
        pytest.param("{included} <=> (o.k > 0)", [0, 1, 5], id="nullable-boolean-comparison"),
        pytest.param("({included} IN (SELECT false)) <=> false", [0, 1, 5], id="nested-in"),
    ],
)
@pytest.mark.usefixtures("membership_views")
def test_scalar_in_filter_contexts(spark, predicate, ids):
    # RewritePredicateSubquery runs after Boolean simplification in Spark 4.2:
    # ordinary equality to false becomes NOT IN, while nullable <=> false does not.
    predicate = predicate.format(
        included="(o.k IN (SELECT r.k FROM in_inner r))",
        excluded="(o.k NOT IN (SELECT r.k FROM in_inner r))",
    )
    result = spark.sql(f"SELECT id FROM in_outer o WHERE {predicate} ORDER BY id")
    assert [row.id for row in result.collect()] == ids


def test_aliased_in_subquery_under_not(spark):
    frame = spark.range(2)
    member = F.expr("id IN (SELECT CAST(NULL AS BIGINT))")
    assert frame.filter(~member.alias("member")).collect() == []


def test_in_subquery_conditional_ignores_branch_aliases(spark):
    frame = spark.range(2)
    member = F.expr("id IN (SELECT CAST(NULL AS BIGINT))")
    conditional = F.when(F.col("id") == 0, member.alias("first")).otherwise(member.alias("second", metadata={"n": 1}))
    assert frame.filter(~conditional).collect() == []


@pytest.mark.parametrize(
    ("conditional", "expected"),
    [
        ("IF(k IS NOT NULL, {member}, true)", []),
        ("IF(k IS NULL, false, {member})", []),
        ("IF(k > 0, {member}, {member})", []),
        ("IF(k > 0, k >= 0 AND {member}, k >= 0 AND {member})", []),
        ("CASE WHEN k > 0 THEN k >= 0 AND {member} ELSE k >= 0 AND {member} END", []),
        ("IF(k > 0, k >= 0 AND {member}, k >= 2 AND {member})", [0, 2]),
        ("CASE WHEN k = 0 THEN {member} ELSE {member} END", []),
        ("CASE WHEN k > 0 THEN {member} WHEN false THEN true ELSE {member} END", []),
        ("CASE WHEN CAST(NULL AS BOOLEAN) THEN true WHEN k > 0 THEN {member} ELSE {member} END", []),
        ("CASE WHEN k > 0 THEN {member} WHEN true THEN {member} ELSE true END", [0, 2]),
        ("CASE WHEN k > 0 THEN {member} WHEN true THEN {member} END", [0, 2]),
        ("CASE WHEN k = 0 THEN {member} WHEN k = 1 THEN {member} ELSE {member} END", []),
        ("IF(k > 0, {member}, k IN (SELECT 2))", [0, 2]),
    ],
)
def test_in_subquery_conditional(spark, conditional, expected):
    predicate = conditional.format(member="k IN (SELECT v FROM VALUES (1), (CAST(NULL AS INT)) r(v))")
    result = spark.sql(f"SELECT k FROM VALUES (0), (1), (2) t(k) WHERE NOT {predicate} ORDER BY k")
    assert [row.k for row in result.collect()] == expected


@pytest.mark.parametrize(
    "subquery",
    [
        pytest.param("SELECT v FROM rhs WHERE {predicate}", id="plain"),
        pytest.param("SELECT DISTINCT v FROM rhs WHERE {predicate}", id="distinct"),
        pytest.param(
            "SELECT r.v FROM (SELECT v FROM rhs WHERE {predicate}) r CROSS JOIN (VALUES (1), (2)) t(n)",
            id="derived-join",
        ),
        pytest.param(
            "SELECT r.v FROM (VALUES (1), (2)) t(n) JOIN (SELECT * FROM rhs WHERE {predicate}) r ON r.g = t.n",
            id="derived-right-join-input",
        ),
    ],
)
@pytest.mark.parametrize(
    ("then_filter", "else_filter", "expected"),
    [
        pytest.param("o.g = 1", "o.g = 1", [3, 4], id="same-outer-binding"),
        pytest.param("rhs.g = 1 AND o.g = 1", "rhs.g = 1 AND o.g = 1", [3, 4], id="separate-inner-filter"),
        pytest.param("o.g = 1", "o.other = 1", [0, 1, 2, 3, 4], id="different-outer-bindings"),
        pytest.param("rhs.g = o.g", "rhs.g = o.g", [0, 2, 3, 4], id="distinct-inner-bindings"),
    ],
)
def test_correlated_in_subquery_conditional(spark, subquery, then_filter, else_filter, expected):
    then_query = subquery.format(predicate=then_filter)
    else_query = subquery.format(predicate=else_filter)
    result = spark.sql(f"""
        WITH rhs(g, v) AS (VALUES (1, 1), (1, CAST(NULL AS INT)), (1, CAST(NULL AS INT)), (2, 2))
        SELECT k FROM VALUES (0, 1, 2), (1, 1, 2), (2, 1, 2), (3, 2, 1), (4, 3, 2) o(k, g, other)
        WHERE NOT IF(o.k = 0, o.k IN ({then_query}), o.k IN ({else_query}))
        ORDER BY k
    """)
    assert [row.k for row in result.collect()] == expected
