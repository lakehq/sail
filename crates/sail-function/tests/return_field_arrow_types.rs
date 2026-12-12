// SPDX-License-Identifier: Apache-2.0

//! Targeted Rust test supplement for Arrow data types that cannot be serialized
//! through Spark SQL / Spark Connect (`Float16`, `Dictionary`, `Union`,
//! `RunEndEncoded`) across `return_field_from_args`, `return_field`, and
//! `WindowUDFImpl::field`, plus verification that converted UDFs/UDAFs reject
//! direct `return_type` calls.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::extension::EXTENSION_TYPE_NAME_KEY;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, UnionFields, UnionMode};
use datafusion_common::{Result, exec_err};
use datafusion_expr::function::WindowUDFFieldArgs;
use datafusion_expr::{AggregateUDFImpl, ReturnFieldArgs, ScalarUDFImpl, WindowUDFImpl};
use sail_common::spec::SPARK_METADATA_JSON_KEY;
use sail_common_datafusion::min_max::min_max_agg::{Max, Min};
use sail_function::aggregate::array_agg::ArrayAgg;
use sail_function::aggregate::first_last::{FirstValue, LastValue};
use sail_function::aggregate::max_min_by::{MaxBy, MinBy};
use sail_function::scalar::array::array_compact::ArrayCompact;
use sail_function::scalar::array::array_from_values::ArrayFromValues;
use sail_function::scalar::array::shuffle::Shuffle;
use sail_function::scalar::collection::reverse::Reverse;
use sail_function::scalar::conditional::coalesce::CoalesceFunc;
use sail_function::scalar::math::abs::Abs;
use sail_function::scalar::math::negative::Negative;
use sail_function::window::FirstLastValue;

fn field_with_column_and_extension_meta(name: &str, dt: DataType, nullable: bool) -> FieldRef {
    Arc::new(Field::new(name, dt, nullable).with_metadata(HashMap::from([
        (
            SPARK_METADATA_JSON_KEY.to_string(),
            r#"{"comment":"strip-me"}"#.to_string(),
        ),
        ("PARQUET:field_id".to_string(), "42".to_string()),
        (
            EXTENSION_TYPE_NAME_KEY.to_string(),
            "custom.logical.type".to_string(),
        ),
    ])))
}

fn non_spark_arrow_types() -> Vec<DataType> {
    let union_fields: UnionFields = [
        (0, Arc::new(Field::new("a", DataType::Int32, false))),
        (1, Arc::new(Field::new("b", DataType::Float16, true))),
    ]
    .into_iter()
    .collect();
    vec![
        DataType::Float16,
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
        DataType::UInt64,
        DataType::LargeUtf8,
        DataType::Utf8View,
        DataType::LargeList(Arc::new(Field::new_list_field(DataType::Float16, true))),
        DataType::FixedSizeList(Arc::new(Field::new_list_field(DataType::UInt16, false)), 4),
        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
        DataType::Union(union_fields.clone(), UnionMode::Dense),
        DataType::Union(union_fields, UnionMode::Sparse),
        DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int32, false)),
            Arc::new(Field::new("values", DataType::Float16, true)),
        ),
    ]
}

#[test]
fn type_preserving_udfs_udafs_udwfs_handle_all_non_spark_arrow_types() -> Result<()> {
    let coalesce = CoalesceFunc::new();
    let reverse = Reverse::new();
    let shuffle = Shuffle::new();
    let array_from_values = ArrayFromValues::new();
    let first = FirstValue::new();
    let last = LastValue::new();
    let min = Min::new();
    let max = Max::new();
    let max_by = MaxBy::new();
    let min_by = MinBy::new();
    let array_agg = ArrayAgg::new(false);
    let win_first = FirstLastValue::first(false);
    let win_last = FirstLastValue::last(false);
    let order_key: FieldRef = Arc::new(Field::new("ord", DataType::Int64, false));

    for dt in non_spark_arrow_types() {
        for nullable in [false, true] {
            let input = field_with_column_and_extension_meta("col", dt.clone(), nullable);

            // CoalesceFunc
            let c_out = coalesce.return_field_from_args(ReturnFieldArgs {
                arg_fields: &[Arc::clone(&input), Arc::clone(&input)],
                scalar_arguments: &[None, None],
            })?;
            assert_eq!(c_out.data_type(), &dt);
            assert_eq!(c_out.is_nullable(), nullable);
            assert_eq!(
                c_out
                    .metadata()
                    .get(EXTENSION_TYPE_NAME_KEY)
                    .map(String::as_str),
                Some("custom.logical.type")
            );
            assert!(!c_out.metadata().contains_key(SPARK_METADATA_JSON_KEY));
            assert!(!c_out.metadata().contains_key("PARQUET:field_id"));

            // ArrayFromValues
            let arr_out = array_from_values.return_field_from_args(ReturnFieldArgs {
                arg_fields: &[Arc::clone(&input)],
                scalar_arguments: &[None],
            })?;
            assert!(!arr_out.is_nullable());
            assert!(arr_out.metadata().is_empty());
            let DataType::List(elem) = arr_out.data_type() else {
                return exec_err!("expected List return type for ArrayFromValues");
            };
            assert_eq!(elem.data_type(), &dt);
            assert_eq!(elem.is_nullable(), nullable);
            assert_eq!(
                elem.metadata()
                    .get(EXTENSION_TYPE_NAME_KEY)
                    .map(String::as_str),
                Some("custom.logical.type")
            );
            assert!(!elem.metadata().contains_key(SPARK_METADATA_JSON_KEY));

            // Value-passthrough UDAFs (nullable = true, logical metadata kept, column metadata stripped)
            for udaf in [&first as &dyn AggregateUDFImpl, &last, &min, &max] {
                let agg_out = udaf.return_field(&[Arc::clone(&input)])?;
                assert_eq!(agg_out.data_type(), &dt);
                assert!(agg_out.is_nullable());
                assert_eq!(
                    agg_out
                        .metadata()
                        .get(EXTENSION_TYPE_NAME_KEY)
                        .map(String::as_str),
                    Some("custom.logical.type")
                );
                assert!(!agg_out.metadata().contains_key(SPARK_METADATA_JSON_KEY));
            }
            for udaf in [&max_by as &dyn AggregateUDFImpl, &min_by] {
                let agg_out = udaf.return_field(&[Arc::clone(&input), Arc::clone(&order_key)])?;
                assert_eq!(agg_out.data_type(), &dt);
                assert!(agg_out.is_nullable());
                assert_eq!(
                    agg_out
                        .metadata()
                        .get(EXTENSION_TYPE_NAME_KEY)
                        .map(String::as_str),
                    Some("custom.logical.type")
                );
                assert!(!agg_out.metadata().contains_key(SPARK_METADATA_JSON_KEY));
            }

            // ArrayAgg
            let aa_out = array_agg.return_field(&[Arc::clone(&input)])?;
            assert!(aa_out.is_nullable());
            assert!(aa_out.metadata().is_empty());
            let DataType::List(aa_elem) = aa_out.data_type() else {
                return exec_err!("expected List return type for ArrayAgg");
            };
            assert_eq!(aa_elem.data_type(), &dt);
            assert_eq!(
                aa_elem
                    .metadata()
                    .get(EXTENSION_TYPE_NAME_KEY)
                    .map(String::as_str),
                Some("custom.logical.type")
            );
            assert!(!aa_elem.metadata().contains_key(SPARK_METADATA_JSON_KEY));

            // FirstLastValue UDWF
            for udwf in [&win_first as &dyn WindowUDFImpl, &win_last] {
                let win_out = udwf.field(WindowUDFFieldArgs::new(
                    std::slice::from_ref(&input),
                    "win_out",
                ))?;
                assert_eq!(win_out.name(), "win_out");
                assert_eq!(win_out.data_type(), &dt);
                assert!(win_out.is_nullable());
                assert_eq!(
                    win_out
                        .metadata()
                        .get(EXTENSION_TYPE_NAME_KEY)
                        .map(String::as_str),
                    Some("custom.logical.type")
                );
                assert!(!win_out.metadata().contains_key(SPARK_METADATA_JSON_KEY));
            }

            // Reverse / Shuffle on list types
            if matches!(dt, DataType::LargeList(_) | DataType::FixedSizeList(_, _)) {
                let rev_out = reverse.return_field_from_args(ReturnFieldArgs {
                    arg_fields: &[Arc::clone(&input)],
                    scalar_arguments: &[None],
                })?;
                assert_eq!(rev_out.data_type(), &dt);
                assert_eq!(rev_out.is_nullable(), nullable);
                assert!(!rev_out.metadata().contains_key(SPARK_METADATA_JSON_KEY));

                let shuf_out = shuffle.return_field_from_args(ReturnFieldArgs {
                    arg_fields: &[Arc::clone(&input)],
                    scalar_arguments: &[None],
                })?;
                assert_eq!(shuf_out.data_type(), &dt);
                assert_eq!(shuf_out.is_nullable(), nullable);
                assert!(!shuf_out.metadata().contains_key(SPARK_METADATA_JSON_KEY));
            }
        }
    }

    // Float16 through Abs, Negative, and ArrayCompact(LargeList<Float16>)
    let f16_field = field_with_column_and_extension_meta("f16", DataType::Float16, false);
    let abs_out = Abs::new(false).return_field_from_args(ReturnFieldArgs {
        arg_fields: &[Arc::clone(&f16_field)],
        scalar_arguments: &[None],
    })?;
    assert_eq!(abs_out.data_type(), &DataType::Float16);
    assert!(!abs_out.is_nullable());
    assert!(!abs_out.metadata().contains_key(SPARK_METADATA_JSON_KEY));

    let neg_out = Negative::new(false).return_field_from_args(ReturnFieldArgs {
        arg_fields: &[Arc::clone(&f16_field)],
        scalar_arguments: &[None],
    })?;
    assert_eq!(neg_out.data_type(), &DataType::Float16);
    assert!(!neg_out.is_nullable());
    assert!(!neg_out.metadata().contains_key(SPARK_METADATA_JSON_KEY));

    let list_f16 = Arc::new(Field::new(
        "xs",
        DataType::LargeList(Arc::new(
            Field::new_list_field(DataType::Float16, true).with_metadata(HashMap::from([(
                SPARK_METADATA_JSON_KEY.to_string(),
                r#"{"comment":"elem"}"#.to_string(),
            )])),
        )),
        false,
    ));
    let compact_out = ArrayCompact::new().return_field_from_args(ReturnFieldArgs {
        arg_fields: &[list_f16],
        scalar_arguments: &[None],
    })?;
    assert!(!compact_out.is_nullable());
    let DataType::LargeList(elem) = compact_out.data_type() else {
        return exec_err!("expected LargeList return type for ArrayCompact");
    };
    assert_eq!(elem.data_type(), &DataType::Float16);
    assert!(!elem.is_nullable());
    assert!(elem.metadata().is_empty());

    Ok(())
}

#[test]
fn converted_udfs_and_udafs_reject_direct_return_type_calls() -> Result<()> {
    let scalar_udfs: Vec<Box<dyn ScalarUDFImpl>> = vec![
        Box::new(CoalesceFunc::new()),
        Box::new(Reverse::new()),
        Box::new(Shuffle::new()),
        Box::new(ArrayFromValues::new()),
        Box::new(ArrayCompact::new()),
        Box::new(Abs::new(false)),
        Box::new(Negative::new(false)),
    ];
    for udf in scalar_udfs {
        let Err(err) = udf.return_type(&[DataType::Int32]) else {
            return exec_err!("expected return_type error for {}", udf.name());
        };
        assert!(
            err.to_string().contains("return_field_from_args"),
            "{} returned unexpected error: {err}",
            udf.name()
        );
    }

    let agg_udfs: Vec<Box<dyn AggregateUDFImpl>> = vec![
        Box::new(FirstValue::new()),
        Box::new(LastValue::new()),
        Box::new(Min::new()),
        Box::new(Max::new()),
        Box::new(MaxBy::new()),
        Box::new(MinBy::new()),
        Box::new(ArrayAgg::new(false)),
    ];
    for udaf in agg_udfs {
        let Err(err) = udaf.return_type(&[DataType::Int32]) else {
            return exec_err!("expected return_type error for {}", udaf.name());
        };
        assert!(
            err.to_string().contains("return_field"),
            "{} returned unexpected error: {err}",
            udaf.name()
        );
    }

    Ok(())
}
