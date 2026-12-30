// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::fmt::Formatter;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion_common::{DFSchema, DFSchemaRef, Result};
use datafusion_expr::{Expr, LogicalPlan, UserDefinedLogicalNodeCore};
use educe::Educe;
use sail_common_datafusion::utils::items::ItemTaker;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Educe)]
#[educe(PartialOrd)]
pub struct MonotonicIdNode {
    input: Arc<LogicalPlan>,
    column_name: String,
    ephemeral_row_id: bool,
    #[educe(PartialOrd(ignore))]
    schema: DFSchemaRef,
}

impl MonotonicIdNode {
    pub fn try_new(input: Arc<LogicalPlan>, column_name: String) -> Result<Self> {
        Self::try_new_with_options(input, column_name, false)
    }

    pub fn try_new_ephemeral_row_id(input: Arc<LogicalPlan>, column_name: String) -> Result<Self> {
        Self::try_new_with_options(input, column_name, true)
    }

    fn try_new_with_options(
        input: Arc<LogicalPlan>,
        column_name: String,
        ephemeral_row_id: bool,
    ) -> Result<Self> {
        let mut qualified_fields = input
            .schema()
            .iter()
            .map(|(qualifier, field)| (qualifier.cloned(), Arc::clone(field)))
            .collect::<Vec<_>>();
        qualified_fields.push((
            None,
            Arc::new(Field::new(column_name.clone(), DataType::Int64, false)),
        ));
        let schema =
            DFSchema::new_with_metadata(qualified_fields, input.schema().metadata().clone())?
                .with_functional_dependencies(input.schema().functional_dependencies().clone())?;
        Ok(Self {
            input,
            column_name,
            ephemeral_row_id,
            schema: Arc::new(schema),
        })
    }

    pub fn input(&self) -> &Arc<LogicalPlan> {
        &self.input
    }

    pub fn column_name(&self) -> &str {
        &self.column_name
    }

    pub fn is_ephemeral_row_id(&self) -> bool {
        self.ephemeral_row_id
    }
}

impl UserDefinedLogicalNodeCore for MonotonicIdNode {
    fn name(&self) -> &str {
        "MonotonicId"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![self.input.as_ref()]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn prevent_predicate_push_down_columns(&self) -> HashSet<String> {
        if self.ephemeral_row_id {
            HashSet::from([self.column_name.clone()])
        } else {
            self.schema
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect()
        }
    }

    fn fmt_for_explain(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "MonotonicId")
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        exprs.zero()?;
        let input = Arc::new(inputs.one()?);
        Self::try_new_with_options(input, self.column_name.clone(), self.ephemeral_row_id)
    }

    fn necessary_children_exprs(&self, _output_columns: &[usize]) -> Option<Vec<Vec<usize>>> {
        Some(vec![(0..self.input.schema().fields().len()).collect()])
    }
}
