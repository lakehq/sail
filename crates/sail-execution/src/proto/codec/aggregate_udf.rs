// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use datafusion::common::{Result, plan_datafusion_err, plan_err};
use datafusion::execution::SessionStateDefaults;
use datafusion::logical_expr::{AggregateUDF, AggregateUDFImpl};
use datafusion_spark::function::aggregate::try_sum::SparkTrySum;
use prost::Message;
use sail_common_datafusion::min_max::min_max_agg::{Max, Min};
use sail_function::aggregate::approx_percentile::ApproxPercentileCont;
use sail_function::aggregate::array_agg::ArrayAgg;
use sail_function::aggregate::bitmap_and_agg::BitmapAndAgg;
use sail_function::aggregate::bitmap_construct_agg::BitmapConstructAgg;
use sail_function::aggregate::bitmap_or_agg::BitmapOrAgg;
use sail_function::aggregate::count_min_sketch::CountMinSketch;
use sail_function::aggregate::first_last::{FirstValue, LastValue};
use sail_function::aggregate::grouping_id::GroupingId;
use sail_function::aggregate::histogram_numeric::HistogramNumeric;
use sail_function::aggregate::hll_sketch::{HllSketchAgg, HllUnionAgg};
use sail_function::aggregate::kurtosis::Kurtosis;
use sail_function::aggregate::max_min_by::{MaxBy, MinBy};
use sail_function::aggregate::mode::Mode;
use sail_function::aggregate::percentile::Percentile;
use sail_function::aggregate::percentile_disc::PercentileDisc;
use sail_function::aggregate::product::Product;
use sail_function::aggregate::regr::{Regr, RegrType};
use sail_function::aggregate::schema_of_variant_agg::SchemaOfVariantAgg;
use sail_function::aggregate::skewness::SkewnessFunc;
use sail_function::aggregate::theta_sketch::{ThetaIntersectionAgg, ThetaSketchAgg, ThetaUnionAgg};
use sail_function::aggregate::try_avg::TryAvg;
use sail_function::aggregate::vector_avg::VectorAvg;
use sail_function::aggregate::vector_sum::VectorSum;
use sail_python_udf::udf::pyspark_batch_collector::PySparkBatchCollectorUDF;
use sail_python_udf::udf::pyspark_group_map_udf::{PySparkGroupMapMode, PySparkGroupMapUDF};
use sail_python_udf::udf::pyspark_udaf::{PySparkAggregateMode, PySparkGroupAggregateUDF};

use super::RemoteExecutionCodec;
use crate::plan::r#gen;
use crate::plan::r#gen::ExtendedAggregateUdf;
use crate::plan::r#gen::extended_aggregate_udf::UdafKind;

impl RemoteExecutionCodec {
    pub(super) fn decode_aggregate_udf(&self, name: &str, buf: &[u8]) -> Result<Arc<AggregateUDF>> {
        // Driver-local tasks do not register default aggregate functions.
        if buf.is_empty() {
            static DEFAULT_FUNCTIONS: LazyLock<HashMap<String, Arc<AggregateUDF>>> =
                LazyLock::new(|| {
                    let mut functions = HashMap::new();
                    for udaf in SessionStateDefaults::default_aggregate_functions() {
                        for name in std::iter::once(udaf.name())
                            .chain(udaf.aliases().iter().map(String::as_str))
                        {
                            functions.insert(name.to_string(), Arc::clone(&udaf));
                        }
                    }
                    functions
                });
            if let Some(udaf) = DEFAULT_FUNCTIONS.get(name) {
                return Ok(Arc::clone(udaf));
            }
        }
        let udaf = ExtendedAggregateUdf::decode(buf)
            .map_err(|e| plan_datafusion_err!("failed to decode udaf: {e}"))?;
        let ExtendedAggregateUdf { udaf_kind } = udaf;
        match udaf_kind {
            Some(UdafKind::Standard(r#gen::StandardUdaf {})) => match name {
                "bitmap_and_agg" => Ok(Arc::new(AggregateUDF::from(BitmapAndAgg::new()))),
                "bitmap_construct_agg" => {
                    Ok(Arc::new(AggregateUDF::from(BitmapConstructAgg::new())))
                }
                "bitmap_or_agg" => Ok(Arc::new(AggregateUDF::from(BitmapOrAgg::new()))),
                "count_min_sketch" => Ok(Arc::new(AggregateUDF::from(CountMinSketch::new()))),
                "grouping_id" => Ok(Arc::new(AggregateUDF::from(GroupingId::new()))),
                "histogram_numeric" => Ok(Arc::new(AggregateUDF::from(HistogramNumeric::new()))),
                "hll_sketch_agg" => Ok(Arc::new(AggregateUDF::from(HllSketchAgg::new()))),
                "hll_union_agg" => Ok(Arc::new(AggregateUDF::from(HllUnionAgg::new()))),
                "kurtosis" => Ok(Arc::new(AggregateUDF::from(Kurtosis::new()))),
                "max" => Ok(Arc::new(AggregateUDF::from(Max::new()))),
                "min" => Ok(Arc::new(AggregateUDF::from(Min::new()))),
                "max_by" => Ok(Arc::new(AggregateUDF::from(MaxBy::new()))),
                "min_by" => Ok(Arc::new(AggregateUDF::from(MinBy::new()))),
                "mode" => Ok(Arc::new(AggregateUDF::from(Mode::new()))),
                "percentile" => Ok(Arc::new(AggregateUDF::from(Percentile::new()))),
                "percentile_approx" | "approx_percentile" => {
                    Ok(Arc::new(AggregateUDF::from(ApproxPercentileCont::new())))
                }
                "product" => Ok(Arc::new(AggregateUDF::from(Product::new()))),
                "regr_avgx" => Ok(Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::AvgX,
                    "regr_avgx",
                )))),
                "regr_avgy" => Ok(Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::AvgY,
                    "regr_avgy",
                )))),
                "regr_count" => Ok(Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::Count,
                    "regr_count",
                )))),
                "regr_intercept" => Ok(Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::Intercept,
                    "regr_intercept",
                )))),
                "regr_r2" => Ok(Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::R2,
                    "regr_r2",
                )))),
                "regr_slope" => Ok(Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::Slope,
                    "regr_slope",
                )))),
                "regr_sxx" => Ok(Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::Sxx,
                    "regr_sxx",
                )))),
                "regr_sxy" => Ok(Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::Sxy,
                    "regr_sxy",
                )))),
                "regr_syy" => Ok(Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::Syy,
                    "regr_syy",
                )))),
                "schema_of_variant_agg" => {
                    Ok(Arc::new(AggregateUDF::from(SchemaOfVariantAgg::new())))
                }
                "skewness" => Ok(Arc::new(AggregateUDF::from(SkewnessFunc::new()))),
                "theta_intersection_agg" => {
                    Ok(Arc::new(AggregateUDF::from(ThetaIntersectionAgg::new())))
                }
                "theta_sketch_agg" => Ok(Arc::new(AggregateUDF::from(ThetaSketchAgg::new()))),
                "theta_union_agg" => Ok(Arc::new(AggregateUDF::from(ThetaUnionAgg::new()))),
                "try_avg" => Ok(Arc::new(AggregateUDF::from(TryAvg::new()))),
                "try_sum" => Ok(Arc::new(AggregateUDF::from(SparkTrySum::new()))),
                "vector_avg" => Ok(Arc::new(AggregateUDF::from(VectorAvg::new()))),
                "vector_sum" => Ok(Arc::new(AggregateUDF::from(VectorSum::new()))),
                _ => plan_err!("Could not find Aggregate Function: {name}"),
            },
            Some(UdafKind::PySparkGroupAgg(r#gen::PySparkGroupAggUdaf {
                name,
                payload,
                deterministic,
                input_names,
                input_types,
                output_type,
                config,
                kind,
                actual_arg_count,
                mode,
            })) => {
                let input_types = input_types
                    .iter()
                    .map(|x| super::values::try_decode_data_type(x))
                    .collect::<Result<Vec<_>>>()?;
                let output_type = super::values::try_decode_data_type(&output_type)?;
                let config = match config {
                    Some(config) => self.try_decode_pyspark_udf_config(&config)?,
                    None => return plan_err!("missing config for PySparkGroupAggUDF"),
                };
                let kind = self.try_decode_pyspark_group_agg_kind(kind)?;
                let mode = match r#gen::PySparkAggregateMode::try_from(mode)
                    .map_err(|e| plan_datafusion_err!("invalid Python aggregate mode: {e}"))?
                {
                    r#gen::PySparkAggregateMode::Grouped => PySparkAggregateMode::Grouped,
                    r#gen::PySparkAggregateMode::Window => PySparkAggregateMode::Window,
                };
                let actual_arg_count = actual_arg_count
                    .map(|c| c as usize)
                    .unwrap_or(input_types.len()); // backward compat: all inputs are real
                let udaf = PySparkGroupAggregateUDF::new(
                    kind,
                    mode,
                    name,
                    payload,
                    deterministic,
                    input_names,
                    input_types,
                    output_type,
                    Arc::new(config),
                    actual_arg_count,
                );
                Ok(Arc::new(AggregateUDF::from(udaf)))
            }
            Some(UdafKind::PySparkGroupMap(r#gen::PySparkGroupMapUdaf {
                name,
                payload,
                deterministic,
                input_names,
                input_types,
                output_type,
                is_pandas,
                config,
                is_iter,
            })) => {
                let input_types = input_types
                    .iter()
                    .map(|x| super::values::try_decode_data_type(x))
                    .collect::<Result<Vec<_>>>()?;
                let output_type = super::values::try_decode_data_type(&output_type)?;
                let config = match config {
                    Some(config) => self.try_decode_pyspark_udf_config(&config)?,
                    None => return plan_err!("missing config for PySparkGroupMapUDF"),
                };
                let udaf = PySparkGroupMapUDF::new(
                    name,
                    payload,
                    deterministic,
                    input_names,
                    input_types,
                    output_type,
                    PySparkGroupMapMode { is_pandas, is_iter },
                    Arc::new(config),
                );
                Ok(Arc::new(AggregateUDF::from(udaf)))
            }
            Some(UdafKind::PySparkBatchCollector(r#gen::PySparkBatchCollectorUdaf {
                input_types,
                input_names,
            })) => {
                let input_types = input_types
                    .iter()
                    .map(|x| super::values::try_decode_data_type(x))
                    .collect::<Result<Vec<_>>>()?;
                let udaf = PySparkBatchCollectorUDF::new(input_types, input_names);
                Ok(Arc::new(AggregateUDF::from(udaf)))
            }
            Some(UdafKind::PercentileDisc(r#gen::PercentileDiscUdaf { ansi_mode })) => {
                Ok(Arc::new(AggregateUDF::from(PercentileDisc::new(ansi_mode))))
            }
            Some(UdafKind::ArrayAgg(r#gen::ArrayAggUdaf {
                is_input_pre_ordered,
            })) => Ok(Arc::new(AggregateUDF::from(ArrayAgg::new(
                is_input_pre_ordered,
            )))),
            Some(UdafKind::FirstValue(r#gen::FirstValueUdaf {
                is_input_pre_ordered,
            })) => Ok(Arc::new(AggregateUDF::from(
                FirstValue::with_input_pre_ordered(is_input_pre_ordered),
            ))),
            Some(UdafKind::LastValue(r#gen::LastValueUdaf {
                is_input_pre_ordered,
            })) => Ok(Arc::new(AggregateUDF::from(
                LastValue::with_input_pre_ordered(is_input_pre_ordered),
            ))),
            None => plan_err!("ExtendedAggregateUdf: no UDF found for {name}"),
        }
    }

    pub(super) fn encode_aggregate_udf(
        &self,
        node: &AggregateUDF,
        buf: &mut Vec<u8>,
    ) -> Result<()> {
        let udaf_kind = if node.inner().is::<Max>()
            || node.inner().is::<Min>()
            || node.inner().is::<BitmapAndAgg>()
            || node.inner().is::<BitmapConstructAgg>()
            || node.inner().is::<BitmapOrAgg>()
            || node.inner().is::<CountMinSketch>()
            || node.inner().is::<GroupingId>()
            || node.inner().is::<HistogramNumeric>()
            || node.inner().is::<HllSketchAgg>()
            || node.inner().is::<HllUnionAgg>()
            || node.inner().is::<Kurtosis>()
            || node.inner().is::<MaxBy>()
            || node.inner().is::<MinBy>()
            || node.inner().is::<Mode>()
            || node.inner().is::<Percentile>()
            || node.inner().is::<ApproxPercentileCont>()
            || node.inner().is::<Product>()
            || node.inner().is::<Regr>()
            || node.inner().is::<SchemaOfVariantAgg>()
            || node.inner().is::<SkewnessFunc>()
            || node.inner().is::<ThetaIntersectionAgg>()
            || node.inner().is::<ThetaSketchAgg>()
            || node.inner().is::<ThetaUnionAgg>()
            || node.inner().is::<TryAvg>()
            || node.inner().is::<SparkTrySum>()
            || node.inner().is::<VectorAvg>()
            || node.inner().is::<VectorSum>()
        {
            UdafKind::Standard(r#gen::StandardUdaf {})
        } else if let Some(func) = node.inner().downcast_ref::<PySparkGroupAggregateUDF>() {
            let input_types = func
                .input_types()
                .iter()
                .map(super::values::try_encode_data_type)
                .collect::<Result<Vec<_>>>()?;
            let output_type = super::values::try_encode_data_type(func.output_type())?;
            let config = self.try_encode_pyspark_udf_config(func.config())?;
            let kind = self.try_encode_pyspark_group_agg_kind(func.kind())?;
            let mode = match func.mode() {
                PySparkAggregateMode::Grouped => r#gen::PySparkAggregateMode::Grouped,
                PySparkAggregateMode::Window => r#gen::PySparkAggregateMode::Window,
            };
            UdafKind::PySparkGroupAgg(r#gen::PySparkGroupAggUdaf {
                name: func.name().to_string(),
                payload: func.payload().to_vec(),
                deterministic: func.deterministic(),
                input_names: func.input_names().to_vec(),
                input_types,
                output_type,
                config: Some(config),
                kind,
                actual_arg_count: Some(func.actual_arg_count() as u64),
                mode: mode as i32,
            })
        } else if let Some(func) = node.inner().downcast_ref::<PySparkGroupMapUDF>() {
            let input_types = func
                .input_types()
                .iter()
                .map(super::values::try_encode_data_type)
                .collect::<Result<Vec<_>>>()?;
            let output_type = super::values::try_encode_data_type(func.output_type())?;
            let config = self.try_encode_pyspark_udf_config(func.config())?;
            UdafKind::PySparkGroupMap(r#gen::PySparkGroupMapUdaf {
                name: func.name().to_string(),
                payload: func.payload().to_vec(),
                deterministic: func.deterministic(),
                input_names: func.input_names().to_vec(),
                input_types,
                output_type,
                is_pandas: func.is_pandas(),
                is_iter: func.is_iter(),
                config: Some(config),
            })
        } else if let Some(func) = node.inner().downcast_ref::<PySparkBatchCollectorUDF>() {
            let input_types = func
                .input_types()
                .iter()
                .map(super::values::try_encode_data_type)
                .collect::<Result<Vec<_>>>()?;
            UdafKind::PySparkBatchCollector(r#gen::PySparkBatchCollectorUdaf {
                input_types,
                input_names: func.input_names().to_vec(),
            })
        } else if let Some(func) = node.inner().downcast_ref::<PercentileDisc>() {
            UdafKind::PercentileDisc(r#gen::PercentileDiscUdaf {
                ansi_mode: func.ansi_mode(),
            })
        } else if let Some(func) = node.inner().downcast_ref::<ArrayAgg>() {
            UdafKind::ArrayAgg(r#gen::ArrayAggUdaf {
                is_input_pre_ordered: func.is_input_pre_ordered(),
            })
        } else if let Some(func) = node.inner().downcast_ref::<FirstValue>() {
            UdafKind::FirstValue(r#gen::FirstValueUdaf {
                is_input_pre_ordered: func.is_input_pre_ordered(),
            })
        } else if let Some(func) = node.inner().downcast_ref::<LastValue>() {
            UdafKind::LastValue(r#gen::LastValueUdaf {
                is_input_pre_ordered: func.is_input_pre_ordered(),
            })
        } else {
            return Ok(());
        };
        let node = ExtendedAggregateUdf {
            udaf_kind: Some(udaf_kind),
        };
        node.encode(buf)
            .map_err(|e| plan_datafusion_err!("failed to encode udaf: {e}"))
    }
}
