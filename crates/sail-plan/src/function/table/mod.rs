// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::catalog::{TableFunction, TableFunctionImpl, TableProvider};
use datafusion_common::{Result, not_impl_err};
use datafusion_expr::Expr;

use crate::function::table::range::RangeTableFunction;

mod range;

#[derive(Debug)]
struct UnimplementedTableFunction(&'static str);

impl TableFunctionImpl for UnimplementedTableFunction {
    fn call(&self, _: &[Expr]) -> Result<Arc<dyn TableProvider>> {
        not_impl_err!("table function: {}", self.0)
    }
}

pub(super) fn list_built_in_table_functions() -> Vec<(&'static str, Arc<TableFunction>)> {
    let range = TableFunction::new("range".to_string(), Arc::new(RangeTableFunction::new()));
    let mut functions = vec![("range", Arc::new(range))];
    for name in ["collations", "python_worker_logs", "sql_keywords"] {
        let function =
            TableFunction::new(name.to_string(), Arc::new(UnimplementedTableFunction(name)));
        functions.push((name, Arc::new(function)));
    }
    functions
}
