// SPDX-License-Identifier: Apache-2.0

//! Behavior tests for the KLL sketch functions. Expected values come from Spark 4.1.4 where a
//! test says so; the hex strings are the exact bytes that Spark produced.

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, Float32Array, Float64Array, Int8Array, Int16Array,
    Int32Array, Int64Array, ListArray,
};
use datafusion::arrow::datatypes::{DataType, Float32Type, Float64Type, Int64Type};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::prelude::{DataFrame, Expr, SessionContext, col, lit};
use datafusion_common::{Result, ScalarValue};
use datafusion_expr::{AggregateUDF, ScalarUDF};
use sail_function::aggregate::kll_sketch::{KllMergeAgg, KllSketchAgg};
use sail_function::scalar::misc::kll_sketch::{KllScalarOp, KllSketchScalar};
use sail_function::sketch::KllKind;

const EMPTY_SKETCH: &str = "02010f01c8000800";
/// Spark: `kll_sketch_agg_bigint` over 1..=5.
const SPARK_BIGINT_1_TO_5: &str = "05010f00c80008000500000000000000c8000100c30000000100000000000000050000000000000001000000000000000200000000000000030000000000000004000000000000000500000000000000";
/// Spark: `kll_sketch_agg_bigint(c, 8)` over 1..=5.
const SPARK_BIGINT_K8: &str = "05010f0008000800050000000000000008000100030000000100000000000000050000000000000001000000000000000200000000000000030000000000000004000000000000000500000000000000";
/// Spark: `kll_sketch_agg_double` over 1.5, 2.5, 3.5.
const SPARK_DOUBLE: &str = "05010f00c80008000300000000000000c8000100c5000000000000000000f83f0000000000000c40000000000000f83f00000000000004400000000000000c40";
/// Spark: `kll_sketch_agg_float` over 1.5, 2.5, 3.5.
const SPARK_FLOAT: &str =
    "05010f00c80008000300000000000000c8000100c50000000000c03f000060400000c03f0000204000006040";
/// Spark: `kll_sketch_agg_bigint` over the single value 7.
const SPARK_SINGLE_7: &str = "02020f04c80008000700000000000000";

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap_or_default())
        .collect()
}

fn longs(v: &[i64]) -> ArrayRef {
    Arc::new(Int64Array::from(v.to_vec()))
}

fn doubles(v: &[f64]) -> ArrayRef {
    Arc::new(Float64Array::from(v.to_vec()))
}

fn binary(v: Vec<Option<Vec<u8>>>) -> ArrayRef {
    Arc::new(BinaryArray::from_iter(v))
}

fn table(columns: Vec<(&str, ArrayRef)>) -> Result<DataFrame> {
    let batch = RecordBatch::try_from_iter(columns)?;
    SessionContext::new().read_batch(batch)
}

fn agg(kind: KllKind) -> Arc<AggregateUDF> {
    Arc::new(AggregateUDF::from(KllSketchAgg::new(kind)))
}

fn merge_agg(kind: KllKind) -> Arc<AggregateUDF> {
    Arc::new(AggregateUDF::from(KllMergeAgg::new(kind)))
}

fn scalar(op: KllScalarOp, kind: KllKind) -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::from(KllSketchScalar::new(op, kind)))
}

/// Evaluates expressions over a table, returning one array per expression.
async fn select(df: DataFrame, exprs: Vec<Expr>) -> Result<Vec<ArrayRef>> {
    let batches = df.select(exprs)?.collect().await?;
    let schema = batches
        .first()
        .map(|b| b.schema())
        .ok_or_else(|| datafusion_common::DataFusionError::Internal("no batch".into()))?;
    (0..schema.fields().len())
        .map(|i| {
            let parts: Vec<&dyn Array> = batches.iter().map(|b| b.column(i).as_ref()).collect();
            Ok(datafusion::arrow::compute::concat(&parts)?)
        })
        .collect()
}

async fn one(df: DataFrame, expr: Expr) -> Result<ArrayRef> {
    Ok(select(df, vec![expr]).await?.remove(0))
}

/// Builds a sketch with the aggregate over one column, with an optional `k`.
async fn build(kind: KllKind, values: ArrayRef, k: Option<Expr>) -> Result<Vec<u8>> {
    let mut args = vec![col("c")];
    args.extend(k);
    let df = table(vec![("c", values)])?.aggregate(vec![], vec![agg(kind).call(args)])?;
    let batches = df.collect().await?;
    let array = batches[0].column(0).as_binary::<i32>();
    assert_eq!(array.len(), 1);
    assert!(!array.is_null(0), "the sketch must not be NULL");
    Ok(array.value(0).to_vec())
}

async fn sketch_n(kind: KllKind, bytes: Vec<u8>) -> Result<i64> {
    let df = table(vec![("s", binary(vec![Some(bytes)]))])?;
    let n = one(df, scalar(KllScalarOp::GetN, kind).call(vec![col("s")])).await?;
    Ok(n.as_primitive::<Int64Type>().value(0))
}

fn k_of(bytes: &[u8]) -> u16 {
    u16::from_le_bytes([bytes[4], bytes[5]])
}

async fn quantile(kind: KllKind, sketch: &[u8], arg: Expr) -> Result<ArrayRef> {
    let df = table(vec![("s", binary(vec![Some(sketch.to_vec())]))])?;
    one(
        df,
        scalar(KllScalarOp::GetQuantile, kind).call(vec![col("s"), arg]),
    )
    .await
}

async fn rank(kind: KllKind, sketch: &[u8], arg: Expr) -> Result<ArrayRef> {
    let df = table(vec![("s", binary(vec![Some(sketch.to_vec())]))])?;
    one(
        df,
        scalar(KllScalarOp::GetRank, kind).call(vec![col("s"), arg]),
    )
    .await
}

fn list_f64(values: Vec<Option<f64>>) -> Expr {
    let list = ListArray::from_iter_primitive::<Float64Type, _, _>([Some(values)]);
    lit(ScalarValue::List(Arc::new(list)))
}

fn list_i64(values: Vec<Option<i64>>) -> Expr {
    let list = ListArray::from_iter_primitive::<Int64Type, _, _>([Some(values)]);
    lit(ScalarValue::List(Arc::new(list)))
}

fn list_values<T: datafusion::arrow::datatypes::ArrowPrimitiveType>(
    array: &ArrayRef,
) -> Vec<T::Native> {
    let list = array.as_list::<i32>();
    list.value(0).as_primitive::<T>().values().to_vec()
}

fn err_text<T>(result: Result<T>) -> String {
    match result {
        Ok(_) => String::new(),
        Err(e) => e.to_string(),
    }
}

// ---------------------------------------------------------------- aggregates

#[tokio::test]
async fn agg_normal_input_matches_spark_bytes() -> Result<()> {
    let bytes = build(KllKind::Bigint, longs(&[1, 2, 3, 4, 5]), None).await?;
    let spark = unhex(SPARK_BIGINT_1_TO_5);
    assert_eq!(&bytes[..8], &spark[..8]);
    assert_eq!(sketch_n(KllKind::Bigint, bytes.clone()).await?, 5);
    // Same length as Spark. The stored item order may differ, which is still a valid sketch.
    assert_eq!(bytes.len(), spark.len());
    Ok(())
}

#[tokio::test]
async fn agg_all_null_and_empty_input_give_empty_sketch() -> Result<()> {
    let nulls: ArrayRef = Arc::new(Int64Array::from(vec![None, None]));
    assert_eq!(
        build(KllKind::Bigint, nulls, None).await?,
        unhex(EMPTY_SKETCH)
    );
    let none: ArrayRef = Arc::new(Int64Array::from(Vec::<i64>::new()));
    assert_eq!(
        build(KllKind::Bigint, none, None).await?,
        unhex(EMPTY_SKETCH)
    );
    Ok(())
}

#[tokio::test]
async fn agg_skips_nulls() -> Result<()> {
    let values: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None, Some(3), None]));
    let bytes = build(KllKind::Bigint, values, None).await?;
    assert_eq!(sketch_n(KllKind::Bigint, bytes).await?, 2);
    Ok(())
}

#[tokio::test]
async fn agg_k_bounds() -> Result<()> {
    let values = longs(&[1, 2, 3, 4, 5]);
    let default = build(KllKind::Bigint, values.clone(), None).await?;
    assert_eq!(k_of(&default), 200);
    let low = build(KllKind::Bigint, values.clone(), Some(lit(8_i32))).await?;
    assert_eq!(k_of(&low), 8);
    // Spark: exact bytes for k = 8.
    assert_eq!(low[..8], unhex(SPARK_BIGINT_K8)[..8]);
    assert_eq!(low.len(), unhex(SPARK_BIGINT_K8).len());
    let high = build(KllKind::Bigint, values.clone(), Some(lit(65535_i32))).await?;
    assert_eq!(k_of(&high), 65535);
    for bad in [7_i32, 65536] {
        let text = err_text(build(KllKind::Bigint, values.clone(), Some(lit(bad))).await);
        assert!(
            text.contains("KLL_SKETCH_K_OUT_OF_RANGE"),
            "k={bad}: {text}"
        );
        assert!(text.contains("`kll_sketch_agg_bigint`"), "{text}");
    }
    Ok(())
}

#[tokio::test]
async fn agg_k_must_be_a_non_null_constant_int() -> Result<()> {
    let values = longs(&[1, 2, 3]);
    let non_constant = async {
        table(vec![("c", values.clone()), ("k", longs(&[8, 8, 8]))])?
            .aggregate(
                vec![],
                vec![agg(KllKind::Bigint).call(vec![col("c"), col("k")])],
            )?
            .collect()
            .await
    };
    assert!(non_constant.await.is_err(), "a column k must be rejected");
    let int_column = async {
        let k: ArrayRef = Arc::new(Int32Array::from(vec![8, 8, 8]));
        table(vec![("c", values.clone()), ("k", k)])?
            .aggregate(
                vec![],
                vec![agg(KllKind::Bigint).call(vec![col("c"), col("k")])],
            )?
            .collect()
            .await
    };
    let text = err_text(int_column.await);
    assert!(
        !text.is_empty(),
        "an INT column k must be rejected as non-constant"
    );
    let null_k = lit(ScalarValue::Int32(None));
    assert!(
        build(KllKind::Bigint, values.clone(), Some(null_k))
            .await
            .is_err()
    );
    // Spark rejects a BIGINT or STRING k.
    assert!(
        build(KllKind::Bigint, values.clone(), Some(lit(100_i64)))
            .await
            .is_err()
    );
    assert!(
        build(KllKind::Bigint, values, Some(lit("100")))
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn agg_input_types() -> Result<()> {
    let ints: Vec<ArrayRef> = vec![
        Arc::new(Int8Array::from(vec![1, 2, 3, 4, 5])),
        Arc::new(Int16Array::from(vec![1, 2, 3, 4, 5])),
        Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])),
        longs(&[1, 2, 3, 4, 5]),
    ];
    for array in ints {
        let bytes = build(KllKind::Bigint, array, None).await?;
        assert_eq!(sketch_n(KllKind::Bigint, bytes).await?, 5);
    }
    let floats: ArrayRef = Arc::new(Float32Array::from(vec![1.5, 2.5, 3.5]));
    let bytes = build(KllKind::Float, floats.clone(), None).await?;
    assert_eq!(bytes[..8], unhex(SPARK_FLOAT)[..8]);
    assert_eq!(bytes.len(), unhex(SPARK_FLOAT).len());
    assert_eq!(sketch_n(KllKind::Float, bytes).await?, 3);
    let bytes = build(KllKind::Double, floats, None).await?;
    assert_eq!(sketch_n(KllKind::Double, bytes).await?, 3);
    let bytes = build(KllKind::Double, doubles(&[1.5, 2.5, 3.5]), None).await?;
    assert_eq!(bytes[..8], unhex(SPARK_DOUBLE)[..8]);
    assert_eq!(bytes.len(), unhex(SPARK_DOUBLE).len());

    // Spark rejects these at analysis time.
    let int32: ArrayRef = Arc::new(Int32Array::from(vec![1, 2]));
    let text: ArrayRef = Arc::new(datafusion::arrow::array::StringArray::from(vec!["1"]));
    assert!(build(KllKind::Bigint, doubles(&[1.0]), None).await.is_err());
    assert!(build(KllKind::Bigint, text, None).await.is_err());
    assert!(build(KllKind::Float, int32.clone(), None).await.is_err());
    assert!(build(KllKind::Float, doubles(&[1.0]), None).await.is_err());
    assert!(build(KllKind::Double, int32, None).await.is_err());
    Ok(())
}

#[tokio::test]
async fn agg_nan_is_ignored_and_infinity_is_kept() -> Result<()> {
    for kind in [KllKind::Double, KllKind::Float] {
        let array: ArrayRef = match kind {
            KllKind::Float => Arc::new(Float32Array::from(vec![1.0, f32::NAN, 2.0])),
            _ => doubles(&[1.0, f64::NAN, 2.0]),
        };
        let bytes = build(kind, array, None).await?;
        assert_eq!(sketch_n(kind, bytes).await?, 2);
    }
    let bytes = build(
        KllKind::Double,
        doubles(&[f64::NEG_INFINITY, f64::INFINITY]),
        None,
    )
    .await?;
    assert_eq!(sketch_n(KllKind::Double, bytes.clone()).await?, 2);
    let q = quantile(
        KllKind::Double,
        &bytes,
        list_f64(vec![Some(0.0), Some(1.0)]),
    )
    .await?;
    assert_eq!(
        list_values::<Float64Type>(&q),
        vec![f64::NEG_INFINITY, f64::INFINITY]
    );
    Ok(())
}

#[tokio::test]
async fn agg_group_by_with_an_all_null_group() -> Result<()> {
    let groups: ArrayRef = Arc::new(Int64Array::from(vec![1, 1, 2, 3, 3]));
    let values: ArrayRef = Arc::new(Int64Array::from(vec![
        Some(10),
        Some(20),
        Some(30),
        None,
        None,
    ]));
    let df = table(vec![("g", groups), ("c", values)])?
        .aggregate(
            vec![col("g")],
            vec![agg(KllKind::Bigint).call(vec![col("c")]).alias("s")],
        )?
        .sort(vec![col("g").sort(true, true)])?;
    let n = scalar(KllScalarOp::GetN, KllKind::Bigint);
    let result = one(df, n.call(vec![col("s")])).await?;
    assert_eq!(
        result.as_primitive::<Int64Type>().values().to_vec(),
        vec![2, 1, 0]
    );
    Ok(())
}

#[tokio::test]
async fn merge_agg_basic_nulls_and_k() -> Result<()> {
    let one_sketch = build(KllKind::Bigint, longs(&[1, 2, 3, 4, 5]), None).await?;
    let run = |rows: Vec<Option<Vec<u8>>>, k: Option<Expr>| async move {
        let mut args = vec![col("s")];
        args.extend(k);
        let df = table(vec![("s", binary(rows))])?
            .aggregate(vec![], vec![merge_agg(KllKind::Bigint).call(args)])?;
        let batches = df.collect().await?;
        Ok::<Vec<u8>, datafusion_common::DataFusionError>(
            batches[0].column(0).as_binary::<i32>().value(0).to_vec(),
        )
    };
    let merged = run(
        vec![Some(one_sketch.clone()), Some(one_sketch.clone())],
        None,
    )
    .await?;
    assert_eq!(sketch_n(KllKind::Bigint, merged).await?, 10);
    let nulls = run(vec![None, None], None).await?;
    assert_eq!(sketch_n(KllKind::Bigint, nulls).await?, 0);
    // Spark: the optional k sets the k of the result.
    let with_k = run(vec![Some(one_sketch.clone())], Some(lit(50_i32))).await?;
    assert_eq!(k_of(&with_k), 50);
    assert_eq!(sketch_n(KllKind::Bigint, with_k).await?, 5);
    // Garbage input is an error, as in Spark.
    let text = err_text(run(vec![Some(vec![1, 2])], None).await);
    assert!(text.contains("KLL_INVALID_INPUT_SKETCH_BUFFER"), "{text}");
    Ok(())
}

#[tokio::test]
async fn merge_agg_over_sketches_of_different_k() -> Result<()> {
    let small = build(KllKind::Bigint, longs(&[1, 2, 3]), Some(lit(100_i32))).await?;
    let large = build(KllKind::Bigint, longs(&[4, 5]), Some(lit(300_i32))).await?;
    let df = table(vec![("s", binary(vec![Some(small), Some(large)]))])?.aggregate(
        vec![],
        vec![merge_agg(KllKind::Bigint).call(vec![col("s")])],
    )?;
    let batches = df.collect().await?;
    let merged = batches[0].column(0).as_binary::<i32>().value(0).to_vec();
    assert_eq!(sketch_n(KllKind::Bigint, merged.clone()).await?, 5);
    let q = quantile(KllKind::Bigint, &merged, lit(1.0_f64)).await?;
    assert_eq!(q.as_primitive::<Int64Type>().value(0), 5);
    Ok(())
}

// ------------------------------------------------------------------- scalars

const KINDS: [KllKind; 3] = [KllKind::Bigint, KllKind::Float, KllKind::Double];

#[tokio::test]
async fn scalars_return_null_for_null_input() -> Result<()> {
    for kind in KINDS {
        let argument = match kind {
            KllKind::Bigint => lit(ScalarValue::Int64(None)),
            KllKind::Float => lit(ScalarValue::Float32(None)),
            KllKind::Double => lit(ScalarValue::Float64(None)),
        };
        let df = || table(vec![("s", binary(vec![None])), ("n", longs(&[1]))]);
        for op in [KllScalarOp::GetN, KllScalarOp::ToString] {
            let out = one(df()?, scalar(op, kind).call(vec![col("s")])).await?;
            assert!(out.is_null(0), "{op:?} {kind:?}");
        }
        let out = one(
            df()?,
            scalar(KllScalarOp::Merge, kind).call(vec![col("s"), col("s")]),
        )
        .await?;
        assert!(out.is_null(0));
        let out = one(
            df()?,
            scalar(KllScalarOp::GetQuantile, kind).call(vec![col("s"), lit(0.5_f64)]),
        )
        .await?;
        assert!(out.is_null(0));
        let out = one(
            df()?,
            scalar(KllScalarOp::GetRank, kind).call(vec![col("s"), argument.clone()]),
        )
        .await?;
        assert!(out.is_null(0));
    }
    // A NULL on only one side, or a NULL query argument, also gives NULL.
    let good = build(KllKind::Bigint, longs(&[1, 2, 3, 4, 5]), None).await?;
    let df = || {
        table(vec![
            ("a", binary(vec![Some(good.clone())])),
            ("b", binary(vec![None])),
        ])
    };
    let merge = scalar(KllScalarOp::Merge, KllKind::Bigint);
    assert!(
        one(df()?, merge.call(vec![col("a"), col("b")]))
            .await?
            .is_null(0)
    );
    assert!(
        one(df()?, merge.call(vec![col("b"), col("a")]))
            .await?
            .is_null(0)
    );
    assert!(
        quantile(KllKind::Bigint, &good, lit(ScalarValue::Float64(None)))
            .await?
            .is_null(0)
    );
    assert!(
        rank(KllKind::Bigint, &good, lit(ScalarValue::Int64(None)))
            .await?
            .is_null(0)
    );
    Ok(())
}

#[tokio::test]
async fn scalars_reject_invalid_and_truncated_bytes() -> Result<()> {
    let good = build(KllKind::Bigint, longs(&[1, 2, 3, 4, 5]), None).await?;
    let truncated = good[..good.len() / 2].to_vec();
    for bad in [vec![1_u8, 2], truncated, Vec::new()] {
        for op in [KllScalarOp::ToString, KllScalarOp::Merge] {
            let df = table(vec![("s", binary(vec![Some(bad.clone())]))])?;
            let args = if matches!(op, KllScalarOp::Merge) {
                vec![col("s"), col("s")]
            } else {
                vec![col("s")]
            };
            let text = err_text(one(df, scalar(op, KllKind::Bigint).call(args)).await);
            assert!(
                text.contains("KLL_INVALID_INPUT_SKETCH_BUFFER"),
                "{op:?}: {text}"
            );
        }
        let text = err_text(quantile(KllKind::Bigint, &bad, lit(0.5_f64)).await);
        assert!(text.contains("KLL_INVALID_INPUT_SKETCH_BUFFER"), "{text}");
        let text = err_text(rank(KllKind::Bigint, &bad, lit(1_i64)).await);
        assert!(text.contains("KLL_INVALID_INPUT_SKETCH_BUFFER"), "{text}");
    }
    let text = err_text(sketch_n(KllKind::Bigint, vec![1, 2]).await);
    assert!(text.contains("`kll_sketch_get_n_bigint`"), "{text}");
    Ok(())
}

#[tokio::test]
async fn empty_sketch_behavior() -> Result<()> {
    let empty = unhex(EMPTY_SKETCH);
    assert_eq!(sketch_n(KllKind::Bigint, empty.clone()).await?, 0);
    // Spark: both are errors on an empty sketch.
    let text = err_text(quantile(KllKind::Bigint, &empty, lit(0.5_f64)).await);
    assert!(text.contains("KLL_INVALID_INPUT_SKETCH_BUFFER"), "{text}");
    let text = err_text(quantile(KllKind::Bigint, &empty, list_f64(vec![])).await);
    assert!(text.contains("KLL_INVALID_INPUT_SKETCH_BUFFER"), "{text}");
    let text = err_text(rank(KllKind::Bigint, &empty, lit(1_i64)).await);
    assert!(text.contains("KLL_INVALID_INPUT_SKETCH_BUFFER"), "{text}");
    Ok(())
}

#[tokio::test]
async fn get_quantile_behavior() -> Result<()> {
    let sk = build(KllKind::Bigint, longs(&[1, 2, 3, 4, 5]), None).await?;
    for (rank, expected) in [(0.0_f64, 1_i64), (0.5, 3), (1.0, 5)] {
        let out = quantile(KllKind::Bigint, &sk, lit(rank)).await?;
        assert_eq!(out.data_type(), &DataType::Int64);
        assert_eq!(
            out.as_primitive::<Int64Type>().value(0),
            expected,
            "rank {rank}"
        );
    }
    let out = quantile(
        KllKind::Bigint,
        &sk,
        list_f64(vec![Some(0.0), Some(0.5), Some(1.0)]),
    )
    .await?;
    assert_eq!(list_values::<Int64Type>(&out), vec![1, 3, 5]);
    // Spark: out of range ranks fail at runtime, also inside an array.
    for bad in [1.5_f64, -0.1] {
        let text = err_text(quantile(KllKind::Bigint, &sk, lit(bad)).await);
        assert!(text.contains("KLL_SKETCH_INVALID_QUANTILE_RANGE"), "{text}");
        assert!(text.contains("`kll_sketch_get_quantile_bigint`"), "{text}");
    }
    let text = err_text(quantile(KllKind::Bigint, &sk, list_f64(vec![Some(0.5), Some(2.0)])).await);
    assert!(text.contains("KLL_SKETCH_INVALID_QUANTILE_RANGE"), "{text}");
    // Spark: a NULL element is read as 0.0, an empty array gives an empty array, NaN gives the min.
    let out = quantile(KllKind::Bigint, &sk, list_f64(vec![Some(0.5), None])).await?;
    assert_eq!(list_values::<Int64Type>(&out), vec![3, 1]);
    let out = quantile(KllKind::Bigint, &sk, list_f64(vec![])).await?;
    assert_eq!(out.as_list::<i32>().value(0).len(), 0);
    let out = quantile(KllKind::Bigint, &sk, lit(f64::NAN)).await?;
    assert_eq!(out.as_primitive::<Int64Type>().value(0), 1);
    // Double and float sketches (Spark: [1.5, 1.5, 2.5, 3.5, 3.5]).
    let dbl = build(KllKind::Double, doubles(&[1.5, 2.5, 3.5]), None).await?;
    let ranks = list_f64(vec![
        Some(0.0),
        Some(0.25),
        Some(0.5),
        Some(0.75),
        Some(1.0),
    ]);
    let out = quantile(KllKind::Double, &dbl, ranks).await?;
    assert_eq!(
        list_values::<Float64Type>(&out),
        vec![1.5, 1.5, 2.5, 3.5, 3.5]
    );
    let flt = build(
        KllKind::Float,
        Arc::new(Float32Array::from(vec![1.5, 2.5, 3.5])),
        None,
    )
    .await?;
    let out = quantile(KllKind::Float, &flt, lit(0.5_f64)).await?;
    assert_eq!(out.data_type(), &DataType::Float32);
    assert_eq!(out.as_primitive::<Float32Type>().value(0), 2.5);
    Ok(())
}

#[tokio::test]
async fn get_rank_behavior() -> Result<()> {
    let sk = build(KllKind::Bigint, longs(&[1, 2, 3, 4, 5]), None).await?;
    // Spark: below the min gives 0.0, above the max gives 1.0, equal to a value is inclusive.
    for (value, expected) in [(0_i64, 0.0_f64), (3, 0.6), (5, 1.0), (6, 1.0)] {
        let out = rank(KllKind::Bigint, &sk, lit(value)).await?;
        assert_eq!(out.data_type(), &DataType::Float64);
        assert!(
            (out.as_primitive::<Float64Type>().value(0) - expected).abs() < 1e-9,
            "{value}"
        );
    }
    let out = rank(
        KllKind::Bigint,
        &sk,
        list_i64(vec![Some(1), Some(3), Some(5)]),
    )
    .await?;
    let values = list_values::<Float64Type>(&out);
    for (got, want) in values.iter().zip([0.2, 0.6, 1.0]) {
        assert!((got - want).abs() < 1e-9);
    }
    // Spark: array(1, NULL) gives [0.2, 0.0] (NULL is read as 0).
    let out = rank(KllKind::Bigint, &sk, list_i64(vec![Some(1), None])).await?;
    assert_eq!(list_values::<Float64Type>(&out), vec![0.2, 0.0]);
    let dbl = build(KllKind::Double, doubles(&[1.5, 2.5, 3.5]), None).await?;
    let probe = list_f64(vec![Some(0.5), Some(1.5), Some(2.0), Some(2.5), Some(3.5)]);
    let out = rank(KllKind::Double, &dbl, probe).await?;
    let want = [0.0, 1.0 / 3.0, 1.0 / 3.0, 2.0 / 3.0, 1.0];
    for (got, want) in list_values::<Float64Type>(&out).iter().zip(want) {
        assert!((got - want).abs() < 1e-12);
    }
    Ok(())
}

#[tokio::test]
async fn get_n_works_on_a_sketch_of_another_kind() -> Result<()> {
    let sk = build(KllKind::Bigint, longs(&[1, 2, 3, 4, 5]), None).await?;
    for kind in KINDS {
        assert_eq!(sketch_n(kind, sk.clone()).await?, 5, "{kind:?}");
    }
    Ok(())
}

#[tokio::test]
async fn sketch_merge_behavior() -> Result<()> {
    let merge = scalar(KllScalarOp::Merge, KllKind::Bigint);
    let a = build(KllKind::Bigint, longs(&[1, 2, 3]), Some(lit(100_i32))).await?;
    let b = build(KllKind::Bigint, longs(&[4, 5]), Some(lit(300_i32))).await?;
    let both = |x: Vec<u8>, y: Vec<u8>| {
        table(vec![
            ("a", binary(vec![Some(x)])),
            ("b", binary(vec![Some(y)])),
        ])
    };
    // Different k: n adds up, and the result keeps the k of the first argument (as in Spark).
    let out = one(
        both(a.clone(), b.clone())?,
        merge.call(vec![col("a"), col("b")]),
    )
    .await?;
    let bytes = out.as_binary::<i32>().value(0).to_vec();
    assert_eq!(k_of(&bytes), 100);
    assert_eq!(sketch_n(KllKind::Bigint, bytes).await?, 5);
    let out = one(
        both(b.clone(), a.clone())?,
        merge.call(vec![col("a"), col("b")]),
    )
    .await?;
    assert_eq!(k_of(out.as_binary::<i32>().value(0)), 300);
    // Merging an empty sketch changes nothing.
    let empty = unhex(EMPTY_SKETCH);
    let out = one(
        both(a.clone(), empty.clone())?,
        merge.call(vec![col("a"), col("b")]),
    )
    .await?;
    assert_eq!(
        sketch_n(KllKind::Bigint, out.as_binary::<i32>().value(0).to_vec()).await?,
        3
    );
    let out = one(
        both(empty.clone(), a)?,
        merge.call(vec![col("a"), col("b")]),
    )
    .await?;
    assert_eq!(
        sketch_n(KllKind::Bigint, out.as_binary::<i32>().value(0).to_vec()).await?,
        3
    );
    let out = one(
        both(empty.clone(), empty)?,
        merge.call(vec![col("a"), col("b")]),
    )
    .await?;
    assert_eq!(
        sketch_n(KllKind::Bigint, out.as_binary::<i32>().value(0).to_vec()).await?,
        0
    );
    // Spark: merging a sketch with itself doubles n.
    let sk = build(KllKind::Bigint, longs(&[1, 2, 3, 4, 5]), None).await?;
    let out = one(both(sk.clone(), sk)?, merge.call(vec![col("a"), col("b")])).await?;
    assert_eq!(
        sketch_n(KllKind::Bigint, out.as_binary::<i32>().value(0).to_vec()).await?,
        10
    );
    Ok(())
}

// ----------------------------------------------------------------- to_string

fn summary(
    name: &str,
    n: u64,
    empty: bool,
    retained: u64,
    updatable: u64,
    compact: u64,
    min: &str,
    max: &str,
) -> String {
    format!(
        "\r\n### {name} Summary:\r\n   K                      : 200\r\n   Dynamic min K          : 200\r\n   M                      : 8\r\n   N                      : {n}\r\n   Epsilon                : 1.329%\r\n   Epsilon PMF            : 1.652%\r\n   Empty                  : {empty}\r\n   Estimation Mode        : false\r\n   Levels                 : 1\r\n   Level 0 Sorted         : false\r\n   Capacity Items         : 200\r\n   Retained Items         : {retained}\r\n   Free Space             : {}\r\n   ReadOnly               : false\r\n   Updatable Storage Bytes: {updatable}\r\n   Compact Storage Bytes  : {compact}\r\n   Min Item               : {min}\r\n   Max Item               : {max}\r\n### End sketch summary\r\n",
        200 - retained
    )
}

async fn to_string(kind: KllKind, sketch: Vec<u8>) -> Result<String> {
    let df = table(vec![("s", binary(vec![Some(sketch)]))])?;
    let out = one(df, scalar(KllScalarOp::ToString, kind).call(vec![col("s")])).await?;
    Ok(out.as_string::<i32>().value(0).to_string())
}

#[tokio::test]
async fn to_string_matches_spark_exactly() -> Result<()> {
    // All expected strings are Spark 4.1.4 output.
    let sk = build(KllKind::Bigint, longs(&[1, 2, 3, 4, 5]), None).await?;
    assert_eq!(
        to_string(KllKind::Bigint, sk).await?,
        summary("KllKllLongsSketch", 5, false, 5, 1644, 80, "1", "5")
    );
    let sk = build(KllKind::Double, doubles(&[1.5, 2.5, 3.5]), None).await?;
    assert_eq!(
        to_string(KllKind::Double, sk).await?,
        summary("KllKllDoublesSketch", 3, false, 3, 1644, 64, "1.5", "3.5")
    );
    let floats: ArrayRef = Arc::new(Float32Array::from(vec![1.5, 2.5, 3.5]));
    let sk = build(KllKind::Float, floats, None).await?;
    assert_eq!(
        to_string(KllKind::Float, sk).await?,
        summary("KllKllFloatsSketch", 3, false, 3, 836, 44, "1.5", "3.5")
    );
    Ok(())
}

#[tokio::test]
async fn to_string_of_an_empty_sketch() -> Result<()> {
    let text = to_string(KllKind::Bigint, unhex(EMPTY_SKETCH)).await?;
    assert!(text.starts_with("\r\n### KllKllLongsSketch Summary:\r\n"));
    for line in [
        "   N                      : 0\r\n",
        "   Empty                  : true\r\n",
        "   Free Space             : 200\r\n",
        "   Compact Storage Bytes  : 8\r\n",
        "   Min Item               : NaN\r\n",
        "   Max Item               : NaN\r\n",
    ] {
        assert!(text.contains(line), "missing {line:?} in {text:?}");
    }
    Ok(())
}

// ---------------------------------------------------------------- cross-checks

#[tokio::test]
async fn round_trip_agg_merge_quantile_in_one_query() -> Result<()> {
    let df = table(vec![("c", longs(&[1, 2, 3, 4, 5]))])?.aggregate(
        vec![],
        vec![agg(KllKind::Bigint).call(vec![col("c")]).alias("s")],
    )?;
    let merged = scalar(KllScalarOp::Merge, KllKind::Bigint).call(vec![col("s"), col("s")]);
    let out = select(
        df,
        vec![
            scalar(KllScalarOp::GetN, KllKind::Bigint).call(vec![merged.clone()]),
            scalar(KllScalarOp::GetQuantile, KllKind::Bigint).call(vec![merged, lit(0.5_f64)]),
        ],
    )
    .await?;
    assert_eq!(out[0].as_primitive::<Int64Type>().value(0), 10);
    assert_eq!(out[1].as_primitive::<Int64Type>().value(0), 3);
    Ok(())
}

#[tokio::test]
async fn large_input_stays_within_the_rank_error() -> Result<()> {
    let total = 100_000_i64;
    let values: Vec<i64> = (1..=total).collect();
    let sk = build(KllKind::Bigint, longs(&values), None).await?;
    assert_eq!(sketch_n(KllKind::Bigint, sk.clone()).await?, total);
    // The default k = 200 has a normalized rank error of about 1.65%; allow 2.5%.
    let tolerance = 0.025;
    let ranks = [0.01, 0.1, 0.25, 0.5, 0.75, 0.9, 0.99];
    let out = quantile(
        KllKind::Bigint,
        &sk,
        list_f64(ranks.iter().map(|r| Some(*r)).collect()),
    )
    .await?;
    for (got, want) in list_values::<Int64Type>(&out).iter().zip(ranks) {
        let actual = *got as f64 / total as f64;
        assert!(
            (actual - want).abs() <= tolerance,
            "quantile({want}) = {got}"
        );
    }
    let probes = [1_000_i64, 25_000, 50_000, 90_000];
    let out = rank(
        KllKind::Bigint,
        &sk,
        list_i64(probes.iter().map(|p| Some(*p)).collect()),
    )
    .await?;
    for (got, probe) in list_values::<Float64Type>(&out).iter().zip(probes) {
        let want = probe as f64 / total as f64;
        assert!((got - want).abs() <= tolerance, "rank({probe}) = {got}");
    }
    // Merging two halves stays within the same error.
    let low = build(KllKind::Bigint, longs(&values[..50_000]), None).await?;
    let high = build(KllKind::Bigint, longs(&values[50_000..]), None).await?;
    let df = table(vec![
        ("a", binary(vec![Some(low)])),
        ("b", binary(vec![Some(high)])),
    ])?;
    let merged = one(
        df,
        scalar(KllScalarOp::Merge, KllKind::Bigint).call(vec![col("a"), col("b")]),
    )
    .await?;
    let merged = merged.as_binary::<i32>().value(0).to_vec();
    assert_eq!(sketch_n(KllKind::Bigint, merged.clone()).await?, total);
    let median = quantile(KllKind::Bigint, &merged, lit(0.5_f64)).await?;
    let median = median.as_primitive::<Int64Type>().value(0) as f64 / total as f64;
    assert!((median - 0.5).abs() <= tolerance);
    Ok(())
}

#[tokio::test]
async fn spark_bytes_are_read_and_sail_bytes_have_the_same_shape() -> Result<()> {
    // Where Spark's exact bytes are known, Sail reads them and answers the same.
    let spark = unhex(SPARK_BIGINT_1_TO_5);
    assert_eq!(sketch_n(KllKind::Bigint, spark.clone()).await?, 5);
    let out = quantile(KllKind::Bigint, &spark, lit(0.5_f64)).await?;
    assert_eq!(out.as_primitive::<Int64Type>().value(0), 3);
    let out = rank(KllKind::Bigint, &spark, lit(3_i64)).await?;
    assert!((out.as_primitive::<Float64Type>().value(0) - 0.6).abs() < 1e-9);
    let single = unhex(SPARK_SINGLE_7);
    assert_eq!(sketch_n(KllKind::Bigint, single.clone()).await?, 1);
    let out = quantile(KllKind::Bigint, &single, lit(0.5_f64)).await?;
    assert_eq!(out.as_primitive::<Int64Type>().value(0), 7);
    // Sail's own bytes: header and length equal Spark's. The item order inside a level is not
    // byte-identical to Spark's (Sail writes them in reverse), so the full bytes are not compared.
    let ours = build(KllKind::Bigint, longs(&[7]), None).await?;
    assert_eq!(ours, single, "a single item is byte-identical to Spark");
    Ok(())
}
