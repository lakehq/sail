// SPDX-License-Identifier: Apache-2.0

//! Conservative work estimates for optional semijoin reductions.

use std::sync::Arc;

use datafusion::common::{ColumnStatistics, NullEquality, Result, ScalarValue};
use datafusion::execution::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};

use super::{EarlyFilterWeights, Restriction};

// Estimates omit cache effects, skew, and execution scheduling. Require headroom
// rather than accepting a candidate at the estimated break-even point.
const BENEFIT_MARGIN: f64 = 1.5;

pub(super) fn worthwhile(
    target: &Arc<dyn ExecutionPlan>,
    keys: &[usize],
    restriction: &Restriction,
    downstream_work: f64,
    weights: &EarlyFilterWeights,
    state: &SessionState,
) -> Result<bool> {
    let stats_ctx = state
        .statistics_registry()
        .cloned()
        .map(StatisticsContext::new_with_registry)
        .unwrap_or_default();
    let target_stats = stats_ctx.compute(target.as_ref(), &StatisticsArgs::new())?;
    let Some(&target_rows) = target_stats.num_rows.get_value() else {
        return Ok(false);
    };
    if target_rows <= restriction.rows.saturating_mul(4) {
        return Ok(false);
    }
    let source_stats = stats_ctx.compute(restriction.keys.as_ref(), &StatisticsArgs::new())?;
    let retained = keys
        .iter()
        .enumerate()
        .filter_map(|(i, &key)| {
            retained_fraction(
                source_stats.column_statistics.get(i)?,
                restriction.rows,
                target_stats.column_statistics.get(key)?,
                target_rows,
                restriction.null_equality,
            )
        })
        // A composite match must satisfy every component. Do not multiply
        // selectivities: the key columns may be fully correlated.
        .reduce(f64::min);
    let Some(retained) = retained else {
        return Ok(false);
    };
    let rows = target_rows as f64;
    let saved = rows * (1.0 - retained) * downstream_work;
    // Charge both key deduplication and the semijoin hash-table build, using
    // the pre-deduplication row estimate for both.
    let added = restriction.scan_rows as f64 * weights.probe_side_weight
        + 2.0 * restriction.rows as f64 * weights.build_side_weight
        + rows * weights.probe_side_weight
        + rows * retained * weights.output_weight;
    Ok(saved > BENEFIT_MARGIN * added)
}

fn retained_fraction(
    source: &ColumnStatistics,
    source_rows: usize,
    target: &ColumnStatistics,
    target_rows: usize,
    null_equality: NullEquality,
) -> Option<f64> {
    if target_rows == 0 {
        return None;
    }
    let null_fraction = match null_equality {
        NullEquality::NullEqualsNothing => 0.0,
        NullEquality::NullEqualsNull => {
            (*target.null_count.get_value()? as f64 / target_rows as f64).min(1.0)
        }
    };
    let range = integer_range(target);
    let source_range = integer_range(source);
    let overlap = range
        .zip(source_range)
        .map(|((lo, hi), (slo, shi))| (hi.min(shi) - lo.max(slo) + 1).max(0) as f64);
    if overlap == Some(0.0) {
        return Some(null_fraction);
    }

    let domain = match target.distinct_count.get_value() {
        Some(&ndv) if ndv > 0 => ndv as f64,
        Some(_) => return Some(null_fraction),
        None => {
            let (lo, hi) = range?;
            let width = (hi - lo + 1) as f64;
            let non_null_rows =
                target_rows.saturating_sub(target.null_count.get_value().copied().unwrap_or(0));
            if width <= 0.0 || width > non_null_rows as f64 {
                return None;
            }
            width
        }
    };
    let eligible = overlap.map_or(source_rows as f64, |n| n.min(source_rows as f64));
    Some(null_fraction + (1.0 - null_fraction) * (eligible / domain).min(1.0))
}

fn integer_range(stats: &ColumnStatistics) -> Option<(i128, i128)> {
    fn value(v: &ScalarValue) -> Option<i128> {
        match v {
            ScalarValue::Int8(Some(v)) => Some(i128::from(*v)),
            ScalarValue::Int16(Some(v)) => Some(i128::from(*v)),
            ScalarValue::Int32(Some(v)) | ScalarValue::Date32(Some(v)) => Some(i128::from(*v)),
            ScalarValue::Int64(Some(v)) => Some(i128::from(*v)),
            ScalarValue::UInt8(Some(v)) => Some(i128::from(*v)),
            ScalarValue::UInt16(Some(v)) => Some(i128::from(*v)),
            ScalarValue::UInt32(Some(v)) => Some(i128::from(*v)),
            ScalarValue::UInt64(Some(v)) => Some(i128::from(*v)),
            _ => None,
        }
    }
    let lo = value(stats.min_value.get_value()?)?;
    let hi = value(stats.max_value.get_value()?)?;
    (lo <= hi).then_some((lo, hi))
}
