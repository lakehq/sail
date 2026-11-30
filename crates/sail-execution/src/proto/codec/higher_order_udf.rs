// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::{Result, plan_datafusion_err};
use datafusion::logical_expr::HigherOrderUDF;
use sail_function::scalar::array::array_aggregate::ArrayAggregate;
use sail_function::scalar::array::array_exists::ArrayExists;
use sail_function::scalar::array::array_filter::ArrayFilter;
use sail_function::scalar::array::array_forall::ArrayForall;
use sail_function::scalar::array::array_sort::ArraySort;
use sail_function::scalar::array::array_transform::ArrayTransform;
use sail_function::scalar::array::array_zip_with::ArrayZipWith;
use sail_function::scalar::array::sequence::{Sequence, SequenceLazy};
use sail_function::scalar::conditional::coalesce_lazy::CoalesceLazy;
use sail_function::scalar::datetime::convert_tz::{ConvertTz, ConvertTzLazy};
use sail_function::scalar::map::map_filter::MapFilter;
use sail_function::scalar::map::map_zip_with::MapZipWith;
use sail_function::scalar::map::transform_keys::TransformKeys;
use sail_function::scalar::map::transform_values::TransformValues;
use sail_function::scalar::string::regexp_instr::RegexpInstr;

use crate::plan::r#gen;
use crate::plan::r#gen::higher_order_udf::HigherOrderUdfKind;

pub(in crate::proto) fn encode_higher_order_udf(
    udf: &HigherOrderUDF,
) -> Option<r#gen::HigherOrderUdf> {
    let udf_inner = udf.inner().as_ref() as &dyn std::any::Any;
    let udf_kind = if let Some(filter) = udf_inner.downcast_ref::<ArrayFilter>() {
        HigherOrderUdfKind::Filter(r#gen::SparkArrayFilterUdf {
            index_first: filter.is_index_first(),
        })
    } else if udf_inner.is::<MapFilter>() {
        HigherOrderUdfKind::MapFilter(r#gen::SparkMapFilterUdf {})
    } else if udf_inner.is::<TransformValues>() {
        HigherOrderUdfKind::TransformValues(r#gen::SparkTransformValuesUdf {})
    } else if let Some(transform_keys) = udf_inner.downcast_ref::<TransformKeys>() {
        HigherOrderUdfKind::TransformKeys(r#gen::SparkTransformKeysUdf {
            last_value_wins: transform_keys.is_last_value_wins(),
            preserve_duplicates: transform_keys.preserves_duplicates(),
        })
    } else if let Some(transform) = udf_inner.downcast_ref::<ArrayTransform>() {
        HigherOrderUdfKind::Transform(r#gen::SparkArrayTransformUdf {
            index_first: transform.is_index_first(),
        })
    } else if let Some(aggregate) = udf_inner.downcast_ref::<ArrayAggregate>() {
        HigherOrderUdfKind::Aggregate(r#gen::SparkArrayAggregateUdf {
            element_first: aggregate.is_element_first(),
        })
    } else if udf_inner.is::<ArrayExists>() {
        HigherOrderUdfKind::Exists(r#gen::SparkArrayExistsUdf {})
    } else if udf_inner.is::<ArrayForall>() {
        HigherOrderUdfKind::Forall(r#gen::SparkArrayForallUdf {})
    } else if let Some(sort) = udf_inner.downcast_ref::<ArraySort>() {
        HigherOrderUdfKind::Sort(r#gen::SparkArraySortUdf {
            swapped: sort.is_swapped(),
        })
    } else if let Some(sequence) = udf_inner.downcast_ref::<SequenceLazy>() {
        HigherOrderUdfKind::SparkSequenceLazy(r#gen::SparkSequenceUdf {
            session_timezone: sequence.session_timezone().to_owned(),
            ansi_mode: sequence.ansi_mode(),
        })
    } else if udf_inner.is::<CoalesceLazy>() {
        HigherOrderUdfKind::CoalesceLazy(r#gen::CoalesceLazyUdf {})
    } else if let Some(convert_tz) = udf_inner.downcast_ref::<ConvertTzLazy>() {
        HigherOrderUdfKind::ConvertTzLazy(r#gen::ConvertTzUdf {
            classic: convert_tz.classic(),
            null_short_circuit: convert_tz.null_short_circuit(),
            ..Default::default()
        })
    } else if let Some(regexp_instr) = udf_inner.downcast_ref::<RegexpInstr>() {
        HigherOrderUdfKind::RegexpInstr(r#gen::SparkRegexpInstrUdf {
            ansi_mode: regexp_instr.ansi_mode(),
        })
    } else if let Some(map_zip_with) = udf_inner.downcast_ref::<MapZipWith>() {
        HigherOrderUdfKind::MapZipWith(r#gen::SparkMapZipWithUdf {
            ansi_mode: map_zip_with.ansi_mode(),
            session_timezone: map_zip_with.session_timezone().to_owned(),
        })
    } else if udf_inner.is::<ArrayZipWith>() {
        HigherOrderUdfKind::ZipWith(r#gen::SparkArrayZipWithUdf {})
    } else {
        return None;
    };
    Some(r#gen::HigherOrderUdf {
        higher_order_udf_kind: Some(udf_kind),
    })
}

pub(in crate::proto) fn decode_higher_order_udf(
    udf: r#gen::HigherOrderUdf,
) -> Result<Arc<HigherOrderUDF>> {
    let udf_kind = udf
        .higher_order_udf_kind
        .ok_or_else(|| plan_datafusion_err!("missing higher-order function UDF"))?;
    Ok(match udf_kind {
        HigherOrderUdfKind::MapFilter(r#gen::SparkMapFilterUdf {}) => {
            Arc::new(HigherOrderUDF::new_from_impl(MapFilter::new()))
        }
        HigherOrderUdfKind::TransformValues(r#gen::SparkTransformValuesUdf {}) => {
            Arc::new(HigherOrderUDF::new_from_impl(TransformValues::new()))
        }
        HigherOrderUdfKind::TransformKeys(r#gen::SparkTransformKeysUdf {
            last_value_wins,
            preserve_duplicates,
        }) => {
            let transform_keys = match (last_value_wins, preserve_duplicates) {
                (true, true) => {
                    return Err(datafusion::common::DataFusionError::Plan(
                        "transform_keys cannot both keep last values and preserve duplicate keys"
                            .to_owned(),
                    ));
                }
                (false, true) => TransformKeys::new_preserving_duplicates(),
                (last_value_wins, false) => TransformKeys::new(last_value_wins),
            };
            Arc::new(HigherOrderUDF::new_from_impl(transform_keys))
        }
        HigherOrderUdfKind::Filter(r#gen::SparkArrayFilterUdf { index_first }) => {
            if index_first {
                Arc::new(HigherOrderUDF::new_from_impl(ArrayFilter::new_index_first()))
            } else {
                Arc::new(HigherOrderUDF::new_from_impl(ArrayFilter::new()))
            }
        }
        HigherOrderUdfKind::Transform(r#gen::SparkArrayTransformUdf { index_first }) => {
            if index_first {
                Arc::new(HigherOrderUDF::new_from_impl(
                    ArrayTransform::new_index_first(),
                ))
            } else {
                Arc::new(HigherOrderUDF::new_from_impl(ArrayTransform::new()))
            }
        }
        HigherOrderUdfKind::Aggregate(r#gen::SparkArrayAggregateUdf { element_first }) => {
            if element_first {
                Arc::new(HigherOrderUDF::new_from_impl(
                    ArrayAggregate::new_element_first(),
                ))
            } else {
                Arc::new(HigherOrderUDF::new_from_impl(ArrayAggregate::new()))
            }
        }
        HigherOrderUdfKind::Exists(r#gen::SparkArrayExistsUdf {}) => {
            Arc::new(HigherOrderUDF::new_from_impl(ArrayExists::new()))
        }
        HigherOrderUdfKind::Forall(r#gen::SparkArrayForallUdf {}) => {
            Arc::new(HigherOrderUDF::new_from_impl(ArrayForall::new()))
        }
        HigherOrderUdfKind::RegexpInstr(r#gen::SparkRegexpInstrUdf { ansi_mode }) => {
            Arc::new(HigherOrderUDF::new_from_impl(RegexpInstr::new(ansi_mode)))
        }
        HigherOrderUdfKind::Sort(r#gen::SparkArraySortUdf { swapped }) => {
            if swapped {
                Arc::new(HigherOrderUDF::new_from_impl(ArraySort::new_swapped()))
            } else {
                Arc::new(HigherOrderUDF::new_from_impl(ArraySort::new()))
            }
        }
        HigherOrderUdfKind::SparkSequenceLazy(r#gen::SparkSequenceUdf {
            session_timezone,
            ansi_mode,
        }) => Arc::new(HigherOrderUDF::new_from_impl(SequenceLazy::new(
            Sequence::new(Arc::from(session_timezone), ansi_mode),
        ))),
        HigherOrderUdfKind::CoalesceLazy(r#gen::CoalesceLazyUdf {}) => {
            Arc::new(HigherOrderUDF::new_from_impl(CoalesceLazy::new()))
        }
        HigherOrderUdfKind::ConvertTzLazy(r#gen::ConvertTzUdf {
            classic,
            null_short_circuit,
            ..
        }) => {
            let convert_tz = ConvertTz::new(classic);
            let convert_tz = if null_short_circuit {
                convert_tz.with_null_short_circuit()
            } else {
                convert_tz
            };
            Arc::new(HigherOrderUDF::new_from_impl(ConvertTzLazy::new(
                convert_tz,
            )))
        }
        HigherOrderUdfKind::ZipWith(r#gen::SparkArrayZipWithUdf {}) => {
            Arc::new(HigherOrderUDF::new_from_impl(ArrayZipWith::new()))
        }
        HigherOrderUdfKind::MapZipWith(r#gen::SparkMapZipWithUdf {
            ansi_mode,
            session_timezone,
        }) => Arc::new(HigherOrderUDF::new_from_impl(MapZipWith::new(
            ansi_mode,
            Arc::from(session_timezone),
        ))),
    })
}
