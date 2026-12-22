// SPDX-License-Identifier: Apache-2.0

mod first_last_value;
mod ntile;
pub mod temporal_range;

use datafusion::functions_window::cume_dist::CumeDist;
use datafusion::functions_window::ntile::Ntile as DfNtile;
use datafusion::functions_window::rank::Rank;
use datafusion::functions_window::row_number::RowNumber;
use datafusion_expr::WindowUDF;
pub use first_last_value::{
    FirstLastValue, FirstLastValueKind, spark_first_value_udwf, spark_last_value_udwf,
};
pub use ntile::{Ntile, spark_ntile_udwf};
pub use temporal_range::{
    RangeBoundMode, SPARK_TEMPORAL_RANGE_UDWF_NAME, SparkTemporalRangeUdwf, TemporalRangeConfig,
    TemporalRangeInner, frame_has_finite_range_offset, spark_temporal_range_udwf,
};

/// Returns `true` when `udwf` does not store `ignore_nulls` or `is_reversed` in DataFusion's
/// private `WindowUDFExpr` fields, so physical short-circuit rewriting can rebuild its arguments
/// directly without losing evaluator state.
pub fn udwf_rebuilds_losslessly(udwf: &WindowUDF) -> bool {
    let inner = udwf.inner();
    inner.is::<SparkTemporalRangeUdwf>()
        || inner.is::<FirstLastValue>()
        || inner.is::<RowNumber>()
        || inner.is::<Rank>()
        || inner.is::<CumeDist>()
        || inner.is::<DfNtile>()
        || inner.is::<Ntile>()
}
