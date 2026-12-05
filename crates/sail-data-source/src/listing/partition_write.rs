// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArray, new_empty_array};
use datafusion::arrow::datatypes::{
    ArrowPrimitiveType, DataType, Float16Type, Float32Type, Float64Type, TimeUnit,
};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::functions::utils::make_scalar_function;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion_common::config::HIVE_DEFAULT_PARTITION_NAME;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, ScalarValue, internal_err, plan_err};

/// Returns whether `new_empty_array(data_type)` can construct an empty Arrow
/// array without panicking on a malformed Arrow IPC schema.
pub(crate) fn has_valid_array_layout(data_type: &DataType) -> bool {
    match data_type {
        DataType::FixedSizeBinary(length) => *length >= 0,
        DataType::Time32(unit) => matches!(unit, TimeUnit::Second | TimeUnit::Millisecond),
        DataType::Time64(unit) => matches!(unit, TimeUnit::Microsecond | TimeUnit::Nanosecond),
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field) => has_valid_array_layout(field.data_type()),
        DataType::FixedSizeList(field, size) => {
            *size >= 0 && has_valid_array_layout(field.data_type())
        }
        DataType::Struct(fields) => fields
            .iter()
            .all(|field| has_valid_array_layout(field.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .all(|(_, field)| has_valid_array_layout(field.data_type())),
        DataType::Map(field, _) => match field.data_type() {
            DataType::Struct(fields) if !field.is_nullable() && fields.len() == 2 => fields
                .iter()
                .all(|child| has_valid_array_layout(child.data_type())),
            _ => false,
        },
        DataType::Dictionary(key, value) => {
            key.is_dictionary_key_type() && has_valid_array_layout(value)
        }
        DataType::RunEndEncoded(run_ends, values) => {
            !run_ends.is_nullable()
                && run_ends.data_type().is_run_ends_type()
                && has_valid_array_layout(values.data_type())
        }
        _ => true,
    }
}

/// Returns the values of a partition column as they are written in the names
/// of the partition directories, which are the same for every file format.
///
/// A floating-point value is written as Rust displays it, the day of a date
/// with milliseconds as the date, and a value of any other data type as
/// its cast to a string. A row without a value or with an empty string or
/// binary value has the name of the default partition. `data_type` is the data
/// type of the column, and `values` can be the values of a dictionary of that
/// data type in place of the dictionary.
pub(crate) fn partition_directory_values(
    data_type: &DataType,
    values: &ArrayRef,
) -> Result<StringArray> {
    fn display<T: ArrowPrimitiveType>(values: &ArrayRef) -> Result<ArrayRef>
    where
        T::Native: std::fmt::Display,
    {
        let Some(values) = values.as_primitive_opt::<T>() else {
            return internal_err!("expected a floating-point partition column");
        };
        Ok(Arc::new(StringArray::from_iter(
            values
                .iter()
                .map(|value| value.map(|value| value.to_string())),
        )))
    }
    fn cast(values: &ArrayRef, data_type: &DataType) -> Result<ArrayRef> {
        ColumnarValue::Array(Arc::clone(values))
            .cast_to(data_type, None)?
            .into_array(values.len())
    }
    let names = match data_type {
        DataType::Float16 => display::<Float16Type>(values)?,
        DataType::Float32 => display::<Float32Type>(values)?,
        DataType::Float64 => display::<Float64Type>(values)?,
        DataType::Date64 => cast(&cast(values, &DataType::Date32)?, &DataType::Utf8)?,
        _ => cast(values, &DataType::Utf8)?,
    };
    let string_key = is_string_partition_key(data_type);
    let Some(names) = names.as_string_opt::<i32>() else {
        return internal_err!("expected strings for the names of partition directories");
    };
    if names.null_count() == 0 && (!string_key || names.iter().all(|name| name != Some(""))) {
        return Ok(names.clone());
    }
    Ok(names
        .iter()
        .map(|name| match name {
            Some("") if string_key => Some(HIVE_DEFAULT_PARTITION_NAME),
            Some(name) => Some(name),
            None => Some(HIVE_DEFAULT_PARTITION_NAME),
        })
        .collect())
}

pub(crate) fn is_string_partition_key(data_type: &DataType) -> bool {
    match data_type {
        DataType::Dictionary(_, value) => is_string_partition_key(value),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => true,
        _ => data_type.is_string(),
    }
}

/// Formats a single scalar partition value using the same rules as listing partition writers.
pub fn format_partition_scalar_value(data_type: &DataType, value: &ScalarValue) -> Result<String> {
    let array = value.to_array_of_size(1)?;
    let names = partition_directory_values(data_type, &array)?;
    Ok(names.value(0).to_string())
}

/// Formats the values of a partition column as the strings that the file sink
/// of DataFusion writes in the names of the partition directories.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct HivePartitionValue {
    signature: Signature,
}

impl Default for HivePartitionValue {
    fn default() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for HivePartitionValue {
    fn name(&self) -> &str {
        "sail_hive_partition_value"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        // A data type whose values cannot be formatted is rejected when the write is planned.
        let [data_type] = take_function_args(self.name(), arg_types)?;
        if !has_valid_array_layout(data_type) {
            return plan_err!(
                "{} does not support the invalid Arrow data type {data_type}",
                self.name()
            );
        }
        partition_directory_values(data_type, &new_empty_array(data_type))?;
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        make_scalar_function(
            |args| {
                let [values] = take_function_args(self.name(), args)?;
                let names = partition_directory_values(values.data_type(), values)?;
                Ok(Arc::new(names))
            },
            vec![],
        )(&args.args)
    }
}

/// Lets listing sinks write the Spark Hive null marker as a partition value.
#[derive(Debug)]
pub struct HivePartitionWriteExec {
    input: Arc<dyn ExecutionPlan>,
}

impl HivePartitionWriteExec {
    pub fn new(input: Arc<dyn ExecutionPlan>) -> Self {
        Self { input }
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }
}

impl DisplayAs for HivePartitionWriteExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{}", self.name())
    }
}

impl ExecutionPlan for HivePartitionWriteExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input] = children.try_into().map_err(|_| {
            datafusion_common::internal_datafusion_err!("HivePartitionWriteExec expects one child")
        })?;
        Ok(Arc::new(Self::new(input)))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let mut config = context.session_config().clone();
        config
            .options_mut()
            .execution
            .listing_table_hive_default_partition_name
            .clear();
        let context = Arc::new(TaskContext::new(
            context.task_id(),
            context.session_id(),
            config,
            context.scalar_functions().clone(),
            context.higher_order_functions().clone(),
            context.aggregate_functions().clone(),
            context.window_functions().clone(),
            context.runtime_env(),
        ));
        self.input.execute(partition, context)
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{
        Date64Array, Float32Array, Int32Array, StructArray, TimestampMicrosecondArray,
    };
    use datafusion::arrow::compute::cast;
    use datafusion::arrow::datatypes::{Field, Int8Type, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::logical_expr::ScalarUDF;
    use datafusion::physical_expr::ScalarFunctionExpr;
    use datafusion::physical_expr::expressions::Column;
    use datafusion_common::config::ConfigOptions;

    use super::*;

    fn names(values: ArrayRef) -> Result<Vec<String>> {
        let names = partition_directory_values(values.data_type(), &values)?;
        Ok(names.iter().flatten().map(str::to_string).collect())
    }

    #[test]
    fn test_partition_directory_values() -> Result<()> {
        let default = HIVE_DEFAULT_PARTITION_NAME;
        let integers: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None, Some(-20)]));
        assert_eq!(names(Arc::clone(&integers))?, vec!["1", default, "-20"]);
        assert_eq!(
            names(cast(&integers, &DataType::Decimal128(10, 2))?)?,
            vec!["1.00", default, "-20.00"]
        );
        assert_eq!(
            names(cast(&integers, &DataType::Utf8View)?)?,
            vec!["1", default, "-20"]
        );
        assert_eq!(
            names(Arc::new(StringArray::from(vec![
                Some(""),
                None,
                Some(default)
            ])))?,
            vec![default, default, default]
        );
        // A floating-point value is written as Rust displays it.
        let floats: ArrayRef = Arc::new(Float32Array::from(vec![
            Some(1.0),
            None,
            Some(-0.0),
            Some(1.5e9),
            Some(f32::NAN),
        ]));
        assert_eq!(
            names(Arc::clone(&floats))?,
            vec!["1", default, "-0", "1500000000", "NaN"]
        );
        assert_eq!(
            names(cast(&floats, &DataType::Float64)?)?,
            vec!["1", default, "-0", "1500000000", "NaN"]
        );
        // The values of a dictionary are written as their cast to a string,
        // whether the column has the dictionary or its values.
        let dictionary =
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Float32));
        let expected = vec!["1.0", default, "-0.0", "1500000000.0", "NaN"];
        assert_eq!(names(cast(&floats, &dictionary)?)?, expected);
        let actual = partition_directory_values(&dictionary, &floats)?;
        assert_eq!(actual.iter().flatten().collect::<Vec<_>>(), expected);
        assert!(
            cast(&floats, &dictionary)?
                .as_dictionary_opt::<Int8Type>()
                .is_some()
        );
        // The day of a date with milliseconds is written as the date.
        assert_eq!(
            names(Arc::new(Date64Array::from(vec![
                Some(86_400_000),
                None,
                Some(86_400_001)
            ])))?,
            vec!["1970-01-02", default, "1970-01-02"]
        );
        let timestamps = TimestampMicrosecondArray::from(vec![Some(1_500_000), None]);
        assert_eq!(
            names(Arc::new(timestamps.clone()))?,
            vec!["1970-01-01T00:00:01.500", default]
        );
        assert_eq!(
            names(Arc::new(timestamps.with_timezone("+08:00")))?,
            vec!["1970-01-01T08:00:01.500+08:00", default]
        );
        Ok(())
    }

    #[test]
    fn test_hive_partition_value() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("p", DataType::Float64, true),
            Field::new(
                "s",
                DataType::Struct(vec![Field::new("a", DataType::Int32, true)].into()),
                true,
            ),
        ]));
        let function = Arc::new(ScalarUDF::from(HivePartitionValue::default()));
        let value = |name: &str, index: usize| {
            ScalarFunctionExpr::try_new(
                Arc::clone(&function),
                vec![Arc::new(Column::new(name, index))],
                &schema,
                Arc::new(ConfigOptions::default()),
            )
        };
        let p: ArrayRef = Arc::new(datafusion::arrow::array::Float64Array::from(vec![
            Some(2.0),
            None,
        ]));
        let s: ArrayRef = Arc::new(StructArray::new_null(
            vec![Field::new("a", DataType::Int32, true)].into(),
            2,
        ));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![p, s])?;
        let names = value("p", 0)?.evaluate(&batch)?.into_array(2)?;
        assert_eq!(
            names.as_string::<i32>().iter().collect::<Vec<_>>(),
            vec![Some("2"), Some(HIVE_DEFAULT_PARTITION_NAME)]
        );
        // A data type whose values have no cast to a string is rejected for the plan.
        assert!(value("s", 1).is_err());

        // Malformed Arrow IPC types are rejected cleanly without panicking.
        let udf = HivePartitionValue::default();
        for invalid in [
            DataType::FixedSizeBinary(-1),
            DataType::Time32(TimeUnit::Microsecond),
            DataType::Time64(TimeUnit::Second),
            DataType::FixedSizeList(Arc::new(Field::new_list_field(DataType::Int32, true)), -1),
            DataType::Dictionary(Box::new(DataType::Utf8), Box::new(DataType::Utf8)),
            DataType::RunEndEncoded(
                Arc::new(Field::new("run_ends", DataType::Utf8, false)),
                Arc::new(Field::new("values", DataType::Int64, true)),
            ),
            DataType::RunEndEncoded(
                Arc::new(Field::new("run_ends", DataType::Int32, true)),
                Arc::new(Field::new("values", DataType::Int64, true)),
            ),
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(
                        vec![
                            Field::new("key", DataType::Utf8, false),
                            Field::new("value", DataType::Int32, true),
                        ]
                        .into(),
                    ),
                    true,
                )),
                false,
            ),
        ] {
            assert!(udf.return_type(&[invalid]).is_err());
        }
        Ok(())
    }
}
