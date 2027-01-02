// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::datatypes::DataType;
use datafusion_common::{Result, plan_datafusion_err, plan_err};
use datafusion_expr::{ColumnarValue, Documentation, ScalarFunctionArgs, ScalarUDFImpl, Signature};
use datafusion_functions::core::greatest::GreatestFunc;
use datafusion_functions::core::least::LeastFunc;
use sail_common_datafusion::metadata::coerce_nested_type;
use sail_common_datafusion::type_coercion::binary_type_coercion::comparison_coercion;

/// Computes the common argument type for `greatest`/`least` using Sail's
/// [`comparison_coercion`] (which rejects mismatched struct field names and preserves
/// duplicate-name struct coercion) and widens nested nullability across non-null inputs.
fn coerce_greatest_least_types(name: &str, arg_types: &[DataType]) -> Result<Vec<DataType>> {
    let Some((first, rest)) = arg_types.split_first() else {
        return plan_err!("{name} was called without any arguments. It requires at least 1.");
    };
    let mut coerced = first.clone();
    for dt in rest {
        let Some(next) = comparison_coercion(&coerced, dt) else {
            return plan_err!("Cannot find a common type for arguments to {name}");
        };
        coerced = next;
    }
    if coerced.is_nested() {
        let sources: Vec<&DataType> = arg_types.iter().filter(|dt| !dt.is_null()).collect();
        if !sources.is_empty() {
            coerced = coerce_nested_type(coerced, &sources)?;
        }
    }
    Ok(vec![coerced; arg_types.len()])
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Greatest {
    inner: GreatestFunc,
}

impl Default for Greatest {
    fn default() -> Self {
        Self::new()
    }
}

impl Greatest {
    pub fn new() -> Self {
        Self {
            inner: GreatestFunc::new(),
        }
    }
}

impl ScalarUDFImpl for Greatest {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        arg_types.first().cloned().ok_or_else(|| {
            plan_datafusion_err!(
                "greatest was called without any arguments. It requires at least 1."
            )
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        self.inner.invoke_with_args(args)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        coerce_greatest_least_types(self.name(), arg_types)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Least {
    inner: LeastFunc,
}

impl Default for Least {
    fn default() -> Self {
        Self::new()
    }
}

impl Least {
    pub fn new() -> Self {
        Self {
            inner: LeastFunc::new(),
        }
    }
}

impl ScalarUDFImpl for Least {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        arg_types.first().cloned().ok_or_else(|| {
            plan_datafusion_err!("least was called without any arguments. It requires at least 1.")
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        self.inner.invoke_with_args(args)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        coerce_greatest_least_types(self.name(), arg_types)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }
}
