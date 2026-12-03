// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::fmt::Formatter;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DFSchema, DFSchemaRef, Result};
use datafusion::logical_expr::{Expr, LogicalPlan, UserDefinedLogicalNodeCore};
use datafusion_common::plan_err;
use educe::Educe;
use sail_common_datafusion::utils::items::ItemTaker;

#[derive(Clone, Debug, Eq, PartialEq, Hash, PartialOrd)]
pub struct Range {
    pub start: i64,
    pub end: i64,
    pub step: i64,
}

impl Range {
    pub fn num_elements(&self) -> u128 {
        if self.step == 0
            || (self.step > 0 && self.end <= self.start)
            || (self.step < 0 && self.end >= self.start)
        {
            return 0;
        }
        let dist: u128 = if self.step > 0 {
            (i128::from(self.end) - i128::from(self.start)) as u128
        } else {
            (i128::from(self.start) - i128::from(self.end)) as u128
        };
        let step = u128::from(self.step.unsigned_abs());
        (dist - 1) / step + 1
    }

    pub fn num_partition_elements(&self, partition: usize, num_partitions: usize) -> u128 {
        self.partition(partition, num_partitions).remaining
    }

    pub fn partition(&self, partition: usize, num_partitions: usize) -> RangePartition {
        let (current, step, remaining) = if num_partitions == 0 || partition >= num_partitions {
            (0, self.step, 0)
        } else {
            let total = self.num_elements();
            let n = num_partitions as u128;
            let start_idx = (partition as u128) * total / n;
            let end_idx = ((partition as u128) + 1) * total / n;
            let remaining = end_idx.saturating_sub(start_idx);
            let current = if remaining == 0 {
                0
            } else {
                // Safe: `start + start_idx * step` lies strictly between `self.start` and
                // `self.end`, both of which are valid `i64` values.
                (i128::from(self.start) + (start_idx as i128) * i128::from(self.step)) as i64
            };
            (current, self.step, remaining)
        };
        RangePartition {
            current,
            step,
            remaining,
        }
    }
}

impl IntoIterator for Range {
    type Item = i64;
    type IntoIter = RangePartition;

    fn into_iter(self) -> Self::IntoIter {
        self.partition(0, 1)
    }
}

pub struct RangePartition {
    current: i64,
    step: i64,
    remaining: u128,
}

impl Iterator for RangePartition {
    type Item = i64;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        let value = self.current;
        self.remaining -= 1;
        if self.remaining > 0 {
            self.current = self.current.wrapping_add(self.step);
        }
        Some(value)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let exact = usize::try_from(self.remaining).ok();
        (exact.unwrap_or(usize::MAX), exact)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Educe)]
#[educe(PartialOrd)]
pub struct RangeNode {
    range: Range,
    num_partitions: Option<usize>,
    #[educe(PartialOrd(ignore))]
    schema: DFSchemaRef,
}

impl RangeNode {
    pub fn try_new(
        name: String,
        start: i64,
        end: i64,
        step: i64,
        num_partitions: Option<usize>,
    ) -> Result<Self> {
        if step == 0 {
            return plan_err!("the range step must not be 0");
        }
        if matches!(num_partitions, Some(0)) {
            return plan_err!("the number of partitions must be greater than 0");
        }
        let fields = vec![Field::new(name, DataType::Int64, false)];
        let schema = Arc::new(DFSchema::from_unqualified_fields(
            fields.into(),
            HashMap::new(),
        )?);
        Ok(Self {
            range: Range { start, end, step },
            num_partitions,
            schema,
        })
    }

    pub fn range(&self) -> &Range {
        &self.range
    }

    pub fn num_partitions(&self) -> Option<usize> {
        self.num_partitions
    }
}

impl UserDefinedLogicalNodeCore for RangeNode {
    fn name(&self) -> &str {
        "Range"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut Formatter) -> std::fmt::Result {
        match self.num_partitions {
            Some(n) => write!(
                f,
                "Range: start={}, end={}, step={}, num_partitions={n}",
                self.range.start, self.range.end, self.range.step,
            ),
            None => write!(
                f,
                "Range: start={}, end={}, step={}",
                self.range.start, self.range.end, self.range.step,
            ),
        }
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        exprs.zero()?;
        inputs.zero()?;
        Ok(self.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn range_extreme_i64_bounds_do_not_wrap() {
        let pos = Range {
            start: 1,
            end: i64::MAX,
            step: i64::MAX,
        };
        assert_eq!(pos.num_elements(), 1);
        assert_eq!(pos.partition(0, 1).collect::<Vec<_>>(), vec![1]);

        let neg = Range {
            start: -1,
            end: i64::MIN,
            step: i64::MIN,
        };
        assert_eq!(neg.num_elements(), 1);
        assert_eq!(neg.partition(0, 1).collect::<Vec<_>>(), vec![-1]);

        let full_span_large_step = Range {
            start: i64::MIN,
            end: i64::MAX,
            step: i64::MAX,
        };
        assert_eq!(full_span_large_step.num_elements(), 3);
        assert_eq!(
            (0..2)
                .flat_map(|p| full_span_large_step.partition(p, 2))
                .collect::<Vec<_>>(),
            vec![i64::MIN, -1, i64::MAX - 1]
        );

        let full_span_unit_step = Range {
            start: i64::MIN,
            end: i64::MAX,
            step: 1,
        };
        assert_eq!(full_span_unit_step.num_elements(), u128::from(u64::MAX));
        assert_eq!(
            full_span_unit_step.num_partition_elements(0, 2)
                + full_span_unit_step.num_partition_elements(1, 2),
            u128::from(u64::MAX)
        );
    }

    #[test]
    fn range_node_validates_and_formats_explain() -> Result<()> {
        assert!(RangeNode::try_new("id".into(), 0, 10, 0, None).is_err());
        assert!(RangeNode::try_new("id".into(), 0, 10, 1, Some(0)).is_err());

        let implicit = RangeNode::try_new("id".into(), 0, 10, 1, None)?;
        let explicit = RangeNode::try_new("id".into(), 0, 10, 1, Some(4))?;
        let implicit_plan = LogicalPlan::Extension(datafusion::logical_expr::Extension {
            node: Arc::new(implicit),
        });
        let explicit_plan = LogicalPlan::Extension(datafusion::logical_expr::Extension {
            node: Arc::new(explicit),
        });
        assert_eq!(
            implicit_plan.display().to_string(),
            "Range: start=0, end=10, step=1"
        );
        assert_eq!(
            explicit_plan.display().to_string(),
            "Range: start=0, end=10, step=1, num_partitions=4"
        );
        Ok(())
    }
}
