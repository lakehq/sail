// SPDX-License-Identifier: Apache-2.0

#![allow(clippy::panic)]

//! Behavior tests for the tuple sketch functions. The semantics follow Spark 4.2.0
//! (`tuplesketch.sql` and its golden output): estimates and theta values are DOUBLE, the summary
//! is not scaled by theta, and theta sketch keys get the identity summary of the mode. Spark 4.1.4
//! does not have these functions, so the values come from the Spark source, not a live probe.

use std::sync::Arc;

use SummaryKind::{Double, Integer};
use TupleSketchOp::*;
use datafusion::arrow::array::{ArrayRef, Float64Array, Int32Array, StringArray};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::prelude::{DataFrame, Expr, SessionContext, col, lit};
use datafusion_common::{Result, ScalarValue};
use datafusion_expr::{AggregateUDF, ScalarUDF};
use sail_function::aggregate::theta_sketch::ThetaSketchAgg;
use sail_function::aggregate::tuple_sketch::{TupleIntersectionAgg, TupleSketchAgg, TupleUnionAgg};
use sail_function::scalar::misc::tuple_sketch::{TupleSketchOp, TupleSketchScalar};
use sail_function::sketch::SummaryKind;

fn f(op: TupleSketchOp, kind: SummaryKind, args: Vec<Expr>) -> Expr {
    Arc::new(ScalarUDF::from(TupleSketchScalar::new(op, kind))).call(args)
}

fn agg(kind: SummaryKind, args: Vec<Expr>) -> Expr {
    Arc::new(AggregateUDF::from(TupleSketchAgg::new(kind))).call(args)
}

/// One row with the sketches `a` (keys 1, 2) and `b` (keys 2, 3). Every value is `1.0`, except
/// that key 2 has the value 5.0 in `a`. A theta sketch of the keys of `b` is the column `t`.
async fn two_sketches(kind: SummaryKind, extra: Vec<Expr>) -> Result<DataFrame> {
    let k_a: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), Some(2), None, None]));
    let k_b: ArrayRef = Arc::new(Int32Array::from(vec![None, None, Some(2), Some(3)]));
    let v: ArrayRef = Arc::new(Float64Array::from(vec![1.0, 5.0, 1.0, 1.0]));
    let batch = RecordBatch::try_from_iter(vec![("ka", k_a), ("kb", k_b), ("v", v)])?;
    let mut a_args = vec![col("ka"), col("v")];
    let mut b_args = vec![col("kb"), col("v")];
    a_args.extend(extra.clone());
    b_args.extend(extra);
    let theta = Arc::new(AggregateUDF::from(ThetaSketchAgg::new())).call(vec![col("kb")]);
    SessionContext::new().read_batch(batch)?.aggregate(
        vec![],
        vec![
            agg(kind, a_args).alias("a"),
            agg(kind, b_args).alias("b"),
            theta.alias("t"),
        ],
    )
}

async fn value(df: DataFrame, e: Expr) -> Result<ScalarValue> {
    let batches = df.select(vec![e])?.collect().await?;
    ScalarValue::try_from_array(batches[0].column(0), 0)
}

async fn long(df: DataFrame, e: Expr) -> Result<i64> {
    match value(df, e).await? {
        ScalarValue::Int64(Some(v)) => Ok(v),
        other => panic!("expected a BIGINT, got {other:?}"),
    }
}

/// The estimate of a sketch. It must be a DOUBLE, as in Spark; the value is exact while the sketch
/// is not in estimation mode, so it is rounded here to compare with counts.
async fn estimate_of(df: DataFrame, e: Expr) -> Result<i64> {
    Ok(double(df, e).await?.round() as i64)
}

async fn double(df: DataFrame, e: Expr) -> Result<f64> {
    match value(df, e).await? {
        ScalarValue::Float64(Some(v)) => Ok(v),
        other => panic!("expected a DOUBLE, got {other:?}"),
    }
}

fn est(kind: SummaryKind, sketch: Expr) -> Expr {
    f(Estimate, kind, vec![sketch])
}

fn total(kind: SummaryKind, sketch: Expr) -> Expr {
    f(Summary, kind, vec![sketch])
}

#[tokio::test]
async fn sketch_agg_counts_keys_and_sums_summaries() -> Result<()> {
    let df = two_sketches(Double, vec![]).await?;
    assert_eq!(estimate_of(df.clone(), est(Double, col("a"))).await?, 2);
    assert_eq!(estimate_of(df.clone(), est(Double, col("b"))).await?, 2);
    // a: key 1 has 1.0 and key 2 has 5.0.
    assert_eq!(double(df.clone(), total(Double, col("a"))).await?, 6.0);
    assert_eq!(double(df, total(Double, col("b"))).await?, 2.0);
    Ok(())
}

#[tokio::test]
async fn summary_modes() -> Result<()> {
    for (mode, a_total) in [("sum", 6.0), ("min", 1.0), ("max", 5.0), ("alwaysone", 2.0)] {
        // The same mode is used for the aggregate and for reading the summary.
        let df = two_sketches(Double, vec![lit(12_i32), lit(mode)]).await?;
        let read = f(Summary, Double, vec![col("a"), lit(mode)]);
        assert_eq!(double(df, read).await?, a_total, "{mode}");
    }
    Ok(())
}

#[tokio::test]
async fn same_key_summaries_combine_by_mode() -> Result<()> {
    let k: ArrayRef = Arc::new(Int32Array::from(vec![7, 7, 7]));
    let v: ArrayRef = Arc::new(Float64Array::from(vec![2.0, 3.0, 4.0]));
    for (mode, expected) in [("sum", 9.0), ("min", 2.0), ("max", 4.0), ("alwaysone", 1.0)] {
        let batch = RecordBatch::try_from_iter(vec![("k", k.clone()), ("v", v.clone())])?;
        let df = SessionContext::new().read_batch(batch)?.aggregate(
            vec![],
            vec![agg(Double, vec![col("k"), col("v"), lit(12_i32), lit(mode)]).alias("s")],
        )?;
        let read = f(Summary, Double, vec![col("s"), lit(mode)]);
        assert_eq!(double(df.clone(), read).await?, expected, "{mode}");
        assert_eq!(estimate_of(df, est(Double, col("s"))).await?, 1);
    }
    Ok(())
}

#[tokio::test]
async fn union_intersection_difference() -> Result<()> {
    let df = two_sketches(Double, vec![]).await?;
    let (a, b) = (col("a"), col("b"));
    // Union: keys 1, 2, 3 and key 2 has 5.0 + 1.0.
    let union = f(Union, Double, vec![a.clone(), b.clone()]);
    assert_eq!(
        estimate_of(df.clone(), est(Double, union.clone())).await?,
        3
    );
    assert_eq!(double(df.clone(), total(Double, union)).await?, 8.0);
    // Intersection: key 2 only.
    let both = f(Intersection, Double, vec![a.clone(), b.clone()]);
    assert_eq!(estimate_of(df.clone(), est(Double, both.clone())).await?, 1);
    assert_eq!(double(df.clone(), total(Double, both)).await?, 6.0);
    // a minus b: key 1 only, with its own summary.
    let diff = f(Difference, Double, vec![a.clone(), b.clone()]);
    assert_eq!(estimate_of(df.clone(), est(Double, diff.clone())).await?, 1);
    assert_eq!(double(df.clone(), total(Double, diff)).await?, 1.0);
    // The optional lgNomEntries and mode.
    let union = f(
        Union,
        Double,
        vec![a.clone(), b.clone(), lit(10_i32), lit("max")],
    );
    assert_eq!(
        double(df.clone(), f(Summary, Double, vec![union, lit("max")])).await?,
        5.0
    );
    let both = f(Intersection, Double, vec![a, b, lit("min")]);
    assert_eq!(
        double(df, f(Summary, Double, vec![both, lit("min")])).await?,
        1.0
    );
    Ok(())
}

#[tokio::test]
async fn theta_value_and_theta_variants() -> Result<()> {
    let df = two_sketches(Double, vec![]).await?;
    // The sampling rate of a sketch that is not in estimation mode is 1.0, as a DOUBLE.
    assert_eq!(
        double(df.clone(), f(Theta, Double, vec![col("a")])).await?,
        1.0
    );
    // t is the theta sketch of the keys of b (2 and 3).
    let union = f(UnionTheta, Double, vec![col("a"), col("t")]);
    assert_eq!(
        estimate_of(df.clone(), est(Double, union.clone())).await?,
        3
    );
    // Theta keys get the identity summary (0 for sum): 1.0 + 5.0 for a, and nothing for key 3.
    assert_eq!(double(df.clone(), total(Double, union)).await?, 6.0);
    let both = f(IntersectionTheta, Double, vec![col("a"), col("t")]);
    assert_eq!(estimate_of(df.clone(), est(Double, both.clone())).await?, 1);
    // The intersection keeps the summary of the tuple sketch (key 2 has 5.0 in a).
    assert_eq!(double(df.clone(), total(Double, both)).await?, 5.0);
    let diff = f(DifferenceTheta, Double, vec![col("a"), col("t")]);
    assert_eq!(estimate_of(df.clone(), est(Double, diff.clone())).await?, 1);
    assert_eq!(double(df, total(Double, diff)).await?, 1.0);
    Ok(())
}

/// The cases of Spark's golden test: a tuple sketch of `(1, 1.5), (2, 2.5)` and a theta sketch
/// of the keys 3 and 4. The theta keys get +infinity for `min` and -infinity for `max`, so the
/// summary of the union is the smallest (largest) value of the tuple sketch.
#[tokio::test]
async fn union_theta_uses_the_identity_of_the_mode() -> Result<()> {
    let k: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), Some(2), None, None]));
    let t: ArrayRef = Arc::new(Int32Array::from(vec![None, None, Some(3), Some(4)]));
    let v: ArrayRef = Arc::new(Float64Array::from(vec![1.5, 2.5, 0.0, 0.0]));
    for (mode, expected) in [("min", 1.5), ("max", 2.5), ("sum", 4.0), ("alwaysone", 4.0)] {
        let batch =
            RecordBatch::try_from_iter(vec![("k", k.clone()), ("t", t.clone()), ("v", v.clone())])?;
        let theta = Arc::new(AggregateUDF::from(ThetaSketchAgg::new())).call(vec![col("t")]);
        let df = SessionContext::new().read_batch(batch)?.aggregate(
            vec![],
            vec![
                agg(Double, vec![col("k"), col("v"), lit(12_i32), lit(mode)]).alias("a"),
                theta.alias("t"),
            ],
        )?;
        let union = f(
            UnionTheta,
            Double,
            vec![col("a"), col("t"), lit(12_i32), lit(mode)],
        );
        assert_eq!(
            estimate_of(df.clone(), est(Double, union.clone())).await?,
            4
        );
        let read = f(Summary, Double, vec![union, lit(mode)]);
        assert_eq!(double(df, read).await?, expected, "{mode}");
    }
    Ok(())
}

#[tokio::test]
async fn integer_summaries() -> Result<()> {
    let df = two_sketches(Integer, vec![]).await?;
    assert_eq!(estimate_of(df.clone(), est(Integer, col("a"))).await?, 2);
    // The integer summary is a BIGINT; 5.0 is read as the INT 5.
    assert_eq!(long(df.clone(), total(Integer, col("a"))).await?, 6);
    let union = f(Union, Integer, vec![col("a"), col("b")]);
    assert_eq!(
        estimate_of(df.clone(), est(Integer, union.clone())).await?,
        3
    );
    assert_eq!(long(df.clone(), total(Integer, union)).await?, 8);
    let diff = f(DifferenceTheta, Integer, vec![col("a"), col("t")]);
    assert_eq!(estimate_of(df, est(Integer, diff)).await?, 1);
    Ok(())
}

#[tokio::test]
async fn string_keys_and_empty_input() -> Result<()> {
    let keys: ArrayRef = Arc::new(StringArray::from(vec![
        Some("x"),
        Some("y"),
        Some("x"),
        Some(""),
        None,
    ]));
    let vals: ArrayRef = Arc::new(Float64Array::from(vec![1.0; 5]));
    let batch = RecordBatch::try_from_iter(vec![("k", keys), ("v", vals)])?;
    let ctx = SessionContext::new();
    let df = ctx.read_batch(batch)?.aggregate(
        vec![],
        vec![agg(Double, vec![col("k"), col("v")]).alias("s")],
    )?;
    // Empty strings and NULLs are not keys: x and y remain, x counted twice.
    assert_eq!(estimate_of(df.clone(), est(Double, col("s"))).await?, 2);
    assert_eq!(double(df, total(Double, col("s"))).await?, 3.0);
    // No rows: an empty sketch.
    let none = ctx
        .read_batch(RecordBatch::try_from_iter(vec![
            (
                "k",
                Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
            ),
            (
                "v",
                Arc::new(Float64Array::from(Vec::<f64>::new())) as ArrayRef,
            ),
        ])?)?
        .aggregate(
            vec![],
            vec![agg(Double, vec![col("k"), col("v")]).alias("s")],
        )?;
    assert_eq!(estimate_of(none, est(Double, col("s"))).await?, 0);
    Ok(())
}

#[tokio::test]
async fn aggregates_merge_sketches() -> Result<()> {
    // Sketches of keys {1,2}, {2,3} and {2} in separate rows, merged by union and intersection.
    let mk = |keys: Vec<i32>| -> Result<DataFrame> {
        let n = keys.len();
        let batch = RecordBatch::try_from_iter(vec![
            ("k", Arc::new(Int32Array::from(keys)) as ArrayRef),
            ("v", Arc::new(Float64Array::from(vec![1.0; n])) as ArrayRef),
        ])?;
        SessionContext::new().read_batch(batch)?.aggregate(
            vec![],
            vec![agg(Double, vec![col("k"), col("v")]).alias("s")],
        )
    };
    let mut batches = Vec::new();
    for keys in [vec![1, 2], vec![2, 3], vec![2]] {
        batches.extend(mk(keys)?.collect().await?);
    }
    let ctx = SessionContext::new();
    let schema = batches[0].schema();
    let table = ctx.read_batches(batches)?;
    let _ = schema;
    let union = Arc::new(AggregateUDF::from(TupleUnionAgg::new(Double))).call(vec![col("s")]);
    let both = Arc::new(AggregateUDF::from(TupleIntersectionAgg::new(Double))).call(vec![col("s")]);
    let merged = table.aggregate(vec![], vec![union.alias("u"), both.alias("i")])?;
    assert_eq!(estimate_of(merged.clone(), est(Double, col("u"))).await?, 3);
    assert_eq!(double(merged.clone(), total(Double, col("u"))).await?, 5.0);
    assert_eq!(estimate_of(merged.clone(), est(Double, col("i"))).await?, 1);
    assert_eq!(double(merged, total(Double, col("i"))).await?, 3.0);
    Ok(())
}

#[tokio::test]
async fn nulls_and_errors() -> Result<()> {
    let df = two_sketches(Double, vec![]).await?;
    let null_sketch = lit(ScalarValue::Binary(None));
    assert!(
        value(df.clone(), est(Double, null_sketch.clone()))
            .await?
            .is_null()
    );
    assert!(
        value(df.clone(), f(Union, Double, vec![col("a"), null_sketch]))
            .await?
            .is_null()
    );
    let bad = lit(ScalarValue::Binary(Some(vec![1, 2, 3])));
    let message = value(df.clone(), est(Double, bad))
        .await
        .err()
        .map(|e| e.to_string());
    assert!(message.is_some_and(|m| m.contains("invalid tuple sketch")));
    let bad_mode = f(Summary, Double, vec![col("a"), lit("median")]);
    let message = value(df.clone(), bad_mode)
        .await
        .err()
        .map(|e| e.to_string());
    assert!(message.is_some_and(|m| m.contains("alwaysone")));
    let bad_lg = f(Union, Double, vec![col("a"), col("b"), lit(3_i32)]);
    let message = value(df.clone(), bad_lg).await.err().map(|e| e.to_string());
    assert!(message.is_some_and(|m| m.contains("lgNomEntries")));
    // A non-binary sketch is rejected when planning.
    assert!(df.select(vec![est(Double, lit(1_i32))]).is_err());
    Ok(())
}

#[tokio::test]
async fn estimation_mode_summary_is_not_scaled() -> Result<()> {
    // 50,000 distinct keys with lgNomEntries = 10: the estimate is close, the theta value is
    // below 1, and (unlike the estimate) the summary only covers the retained entries.
    let n = 50_000;
    let keys: ArrayRef = Arc::new(Int32Array::from((0..n).collect::<Vec<i32>>()));
    let vals: ArrayRef = Arc::new(Float64Array::from(vec![2.0; n as usize]));
    let batch = RecordBatch::try_from_iter(vec![("k", keys), ("v", vals)])?;
    let df = SessionContext::new().read_batch(batch)?.aggregate(
        vec![],
        vec![agg(Double, vec![col("k"), col("v"), lit(10_i32)]).alias("s")],
    )?;
    let estimate = double(df.clone(), est(Double, col("s"))).await?;
    assert!(
        (estimate - f64::from(n)).abs() / f64::from(n) < 0.15,
        "estimate {estimate}"
    );
    let theta = double(df.clone(), f(Theta, Double, vec![col("s")])).await?;
    assert!(theta > 0.0 && theta < 1.0, "theta {theta}");
    let sum = double(df.clone(), total(Double, col("s"))).await?;
    let retained = double(df, f(Summary, Double, vec![col("s"), lit("alwaysone")])).await?;
    assert_eq!(sum, 2.0 * retained);
    assert!(retained < f64::from(n) / 2.0, "retained {retained}");
    // The estimate is the retained count divided by theta.
    assert!((estimate - retained / theta).abs() < 1e-6 * estimate);
    Ok(())
}
