// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::fmt::Debug;
use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableFunctionArgs, TableFunctionImpl, TableProvider};
use datafusion::physical_plan::ExecutionPlan;
use datafusion_common::{DFSchema, Result, exec_err};
use datafusion_expr::{Expr, LogicalPlan, TableType, UserDefinedLogicalNodeCore, logical_plan};
use sail_common_datafusion::literal::LiteralValue;
use sail_logical_plan::range::RangeNode;
use sail_physical_plan::range::RangeExec;

use crate::resolver::PlanResolver;

#[derive(Debug)]
struct RangeTableProvider {
    node: Arc<RangeNode>,
}

#[tonic::async_trait]
impl TableProvider for RangeTableProvider {
    fn schema(&self) -> SchemaRef {
        self.node.schema().inner().clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn get_logical_plan(&self) -> Option<Cow<'_, LogicalPlan>> {
        Some(Cow::Owned(LogicalPlan::Extension(
            logical_plan::Extension {
                node: self.node.clone(),
            },
        )))
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = self.node.schema().inner().clone();
        let projection = projection
            .map(<[usize]>::to_vec)
            .unwrap_or_else(|| (0..schema.fields().len()).collect());
        Ok(Arc::new(RangeExec::try_new(
            self.node.range().clone(),
            self.node.num_partitions(),
            schema,
            projection,
        )?))
    }
}

#[derive(Debug, Default)]
pub struct RangeTableFunction;

impl RangeTableFunction {
    pub fn new() -> Self {
        Self
    }
}

impl TableFunctionImpl for RangeTableFunction {
    fn call_with_args(&self, args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        let empty_schema = DFSchema::empty();
        let session = args.session();
        let args = args
            .exprs()
            .iter()
            .map(|x| {
                PlanResolver::evaluate_constant_expr_with_session(session, &empty_schema, x.clone())
            })
            .collect::<Result<Vec<_>>>()?;
        let (start, end, step, num_partitions) = match args.len() {
            1 => (0, LiteralValue(&args[0]).try_to_i64()?, 1, 1),
            2 => (
                LiteralValue(&args[0]).try_to_i64()?,
                LiteralValue(&args[1]).try_to_i64()?,
                1,
                1,
            ),
            3 => (
                LiteralValue(&args[0]).try_to_i64()?,
                LiteralValue(&args[1]).try_to_i64()?,
                LiteralValue(&args[2]).try_to_i64()?,
                1,
            ),
            4 => (
                LiteralValue(&args[0]).try_to_i64()?,
                LiteralValue(&args[1]).try_to_i64()?,
                LiteralValue(&args[2]).try_to_i64()?,
                LiteralValue(&args[3]).try_to_usize()?,
            ),
            _ => {
                return exec_err!(
                    "expected 1 to 4 arguments for range, but got {}",
                    args.len()
                );
            }
        };
        let node = RangeNode::try_new("id".to_string(), start, end, step, num_partitions)?;
        Ok(Arc::new(RangeTableProvider {
            node: Arc::new(node),
        }))
    }
}
