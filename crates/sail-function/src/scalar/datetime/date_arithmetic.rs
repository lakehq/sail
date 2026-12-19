// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::{Result, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common_datafusion::data_type::unpacked_values_nullable;

/// Spark-compatible `timestampdiff(unit, start, end)` (`tag 136`).
/// Full wide-calendar kernel populated in `M5` (`date_arithmetic.rs`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TimestampDiff {
    session_timezone: Arc<str>,
    signature: Signature,
}

impl TimestampDiff {
    pub fn new(session_timezone: Arc<str>) -> Self {
        Self {
            session_timezone,
            signature: Signature::any(3, Volatility::Immutable),
        }
    }

    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }
}

impl ScalarUDFImpl for TimestampDiff {
    fn name(&self) -> &str {
        "timestampdiff"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let nullable = args
            .arg_fields
            .iter()
            .any(|f| f.is_nullable() || unpacked_values_nullable(f.data_type()));
        Ok(Arc::new(Field::new(self.name(), DataType::Int64, nullable)))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        exec_err!("`timestampdiff` kernel is wired in Milestone M5")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DateArithmeticOp {
    AddMonths,
    DateAddDays,
    AddYears,
    DateDiff,
}

impl DateArithmeticOp {
    pub fn to_proto_tag(self) -> u32 {
        match self {
            Self::AddMonths => 0,
            Self::DateAddDays => 1,
            Self::AddYears => 2,
            Self::DateDiff => 3,
        }
    }

    pub fn from_proto_tag(tag: u32) -> Result<Self> {
        match tag {
            0 => Ok(Self::AddMonths),
            1 => Ok(Self::DateAddDays),
            2 => Ok(Self::AddYears),
            3 => Ok(Self::DateDiff),
            other => exec_err!("unknown SparkDateArithmeticUdf op tag: {other}"),
        }
    }
}

/// Spark-compatible `add_months`, `date_add` / `date_sub` / `add_days`, `add_years`, and 2-arg
/// `datediff` (`tag 137`). Full wide-calendar kernel populated in `M5`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DateArithmetic {
    op: DateArithmeticOp,
    ansi_mode: bool,
    signature: Signature,
}

impl DateArithmetic {
    pub fn new(op: DateArithmeticOp, ansi_mode: bool) -> Self {
        Self {
            op,
            ansi_mode,
            signature: Signature::any(2, Volatility::Immutable),
        }
    }

    pub fn add_months(ansi_mode: bool) -> Self {
        Self::new(DateArithmeticOp::AddMonths, ansi_mode)
    }

    pub fn date_add_days(ansi_mode: bool) -> Self {
        Self::new(DateArithmeticOp::DateAddDays, ansi_mode)
    }

    pub fn add_years(ansi_mode: bool) -> Self {
        Self::new(DateArithmeticOp::AddYears, ansi_mode)
    }

    pub fn date_diff(ansi_mode: bool) -> Self {
        Self::new(DateArithmeticOp::DateDiff, ansi_mode)
    }

    pub fn op(&self) -> DateArithmeticOp {
        self.op
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }
}

impl ScalarUDFImpl for DateArithmetic {
    fn name(&self) -> &str {
        match self.op {
            DateArithmeticOp::AddMonths => "add_months",
            DateArithmeticOp::DateAddDays => "date_add",
            DateArithmeticOp::AddYears => "add_years",
            DateArithmeticOp::DateDiff => "datediff",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let nullable = args
            .arg_fields
            .iter()
            .any(|f| f.is_nullable() || unpacked_values_nullable(f.data_type()));
        let dt = match self.op {
            DateArithmeticOp::DateDiff => DataType::Int32,
            _ => DataType::Date32,
        };
        Ok(Arc::new(Field::new(self.name(), dt, nullable)))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        exec_err!("`{}` kernel is wired in Milestone M5", self.name())
    }
}

/// Spark-compatible `months_between(ts1, ts2[, roundOff])` (`tag 138`).
/// Full Sterbenz-exact 3-arg `nullIntolerant` kernel populated in `M5`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct MonthsBetween {
    session_timezone: Arc<str>,
    signature: Signature,
}

impl MonthsBetween {
    pub fn new(session_timezone: Arc<str>) -> Self {
        Self {
            session_timezone,
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }

    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }
}

impl ScalarUDFImpl for MonthsBetween {
    fn name(&self) -> &str {
        "months_between"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let nullable = args
            .arg_fields
            .iter()
            .any(|f| f.is_nullable() || unpacked_values_nullable(f.data_type()));
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Float64,
            nullable,
        )))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        exec_err!("`months_between` kernel is wired in Milestone M5")
    }
}

macro_rules! define_m5_standard_stub {
    ($struct_name:ident, $udf_name:expr_2021, $ret_type:expr_2021) => {
        #[derive(Debug, PartialEq, Eq, Hash)]
        pub struct $struct_name {
            signature: Signature,
        }

        impl Default for $struct_name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl $struct_name {
            pub fn new() -> Self {
                Self {
                    signature: Signature::any(1, Volatility::Immutable),
                }
            }
        }

        impl ScalarUDFImpl for $struct_name {
            fn name(&self) -> &str {
                $udf_name
            }

            fn signature(&self) -> &Signature {
                &self.signature
            }

            fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
                internal_err!(
                    "`return_type` should not be called; `return_field_from_args` is used instead"
                )
            }

            fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
                let nullable = args
                    .arg_fields
                    .first()
                    .is_none_or(|f| f.is_nullable() || unpacked_values_nullable(f.data_type()));
                Ok(Arc::new(Field::new(self.name(), $ret_type, nullable)))
            }

            fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
                exec_err!("`{}` kernel is wired in Milestone M5", self.name())
            }
        }
    };
}

define_m5_standard_stub!(DayName, "dayname", DataType::Utf8);
define_m5_standard_stub!(MonthName, "monthname", DataType::Utf8);
define_m5_standard_stub!(WeekOfYear, "weekofyear", DataType::Int32);
define_m5_standard_stub!(UnixDate, "unix_date", DataType::Int32);
