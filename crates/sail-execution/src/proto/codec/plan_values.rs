// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Result, ScalarValue, Statistics, plan_datafusion_err, plan_err};
use datafusion::physical_plan::sorts::partitioned_topk::WindowFnKind;
use datafusion_proto::generated::datafusion_common as gen_datafusion_common;
use sail_common_datafusion::catalog::{
    CatalogPartitionField, LakehouseExecutionContext, PartitionTransform,
};
use sail_common_datafusion::command::CommandOutput;
use sail_common_datafusion::datasource::PhysicalSinkMode;
use sail_logical_plan::show_string::ShowStringStyle;
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::RemoteExecutionCodec;
use crate::plan::r#gen;
use crate::proto::decode::try_decode_message;
use crate::proto::encode::try_encode_message;

impl RemoteExecutionCodec {
    pub(super) fn try_decode_physical_sink_mode(
        &self,
        proto_mode: &r#gen::PhysicalSinkMode,
    ) -> Result<PhysicalSinkMode> {
        let r#gen::PhysicalSinkMode { mode } = proto_mode;
        match mode {
            Some(r#gen::physical_sink_mode::Mode::Append(r#gen::AppendMode {})) => {
                Ok(PhysicalSinkMode::Append)
            }
            Some(r#gen::physical_sink_mode::Mode::Overwrite(r#gen::OverwriteMode {})) => {
                Ok(PhysicalSinkMode::Overwrite)
            }
            Some(r#gen::physical_sink_mode::Mode::OverwriteIf(r#gen::OverwriteIfMode {
                source,
            })) => Ok(PhysicalSinkMode::OverwriteIf {
                condition: None,
                source: source.clone(),
            }),
            Some(r#gen::physical_sink_mode::Mode::ErrorIfExists(r#gen::ErrorIfExistsMode {})) => {
                Ok(PhysicalSinkMode::ErrorIfExists)
            }
            Some(r#gen::physical_sink_mode::Mode::IgnoreIfExists(r#gen::IgnoreIfExistsMode {})) => {
                Ok(PhysicalSinkMode::IgnoreIfExists)
            }
            Some(r#gen::physical_sink_mode::Mode::OverwritePartitions(
                r#gen::OverwritePartitionsMode {},
            )) => Ok(PhysicalSinkMode::OverwritePartitions),
            None => plan_err!("PhysicalSinkMode is missing"),
        }
    }

    pub(super) fn try_encode_physical_sink_mode(
        &self,
        mode: &PhysicalSinkMode,
    ) -> Result<r#gen::PhysicalSinkMode> {
        let mode = match mode {
            PhysicalSinkMode::Append => {
                r#gen::physical_sink_mode::Mode::Append(r#gen::AppendMode {})
            }
            PhysicalSinkMode::Overwrite => {
                r#gen::physical_sink_mode::Mode::Overwrite(r#gen::OverwriteMode {})
            }
            PhysicalSinkMode::OverwriteIf { source, .. } => {
                r#gen::physical_sink_mode::Mode::OverwriteIf(r#gen::OverwriteIfMode {
                    source: source.clone(),
                })
            }
            PhysicalSinkMode::ErrorIfExists => {
                r#gen::physical_sink_mode::Mode::ErrorIfExists(r#gen::ErrorIfExistsMode {})
            }
            PhysicalSinkMode::IgnoreIfExists => {
                r#gen::physical_sink_mode::Mode::IgnoreIfExists(r#gen::IgnoreIfExistsMode {})
            }
            PhysicalSinkMode::OverwritePartitions => {
                r#gen::physical_sink_mode::Mode::OverwritePartitions(
                    r#gen::OverwritePartitionsMode {},
                )
            }
        };
        Ok(r#gen::PhysicalSinkMode { mode: Some(mode) })
    }

    pub(super) fn try_decode_command_output(output: i32) -> Result<CommandOutput> {
        match r#gen::CommandOutput::try_from(output)
            .map_err(|_| plan_datafusion_err!("invalid command output"))?
        {
            r#gen::CommandOutput::Empty => Ok(CommandOutput::Empty),
            r#gen::CommandOutput::Count => Ok(CommandOutput::Count),
            r#gen::CommandOutput::AffectedRows => Ok(CommandOutput::AffectedRows),
            r#gen::CommandOutput::MergeRows => Ok(CommandOutput::MergeRows),
            r#gen::CommandOutput::Unspecified => plan_err!("command output is unspecified"),
        }
    }

    pub(super) fn encode_command_output(output: CommandOutput) -> i32 {
        (match output {
            CommandOutput::Empty => r#gen::CommandOutput::Empty,
            CommandOutput::Count => r#gen::CommandOutput::Count,
            CommandOutput::AffectedRows => r#gen::CommandOutput::AffectedRows,
            CommandOutput::MergeRows => r#gen::CommandOutput::MergeRows,
        }) as i32
    }

    pub(super) fn try_decode_json<T: DeserializeOwned>(
        &self,
        value: &str,
        description: &str,
    ) -> Result<T> {
        serde_json::from_str(value)
            .map_err(|e| plan_datafusion_err!("failed to decode {description}: {e}"))
    }

    pub(super) fn try_encode_json<T: Serialize + ?Sized>(
        &self,
        value: &T,
        description: &str,
    ) -> Result<String> {
        serde_json::to_string(value)
            .map_err(|e| plan_datafusion_err!("failed to encode {description}: {e}"))
    }

    pub(super) fn try_decode_lakehouse_table(
        &self,
        value: &str,
    ) -> Result<Option<LakehouseExecutionContext>> {
        if value.is_empty() {
            Ok(None)
        } else {
            self.try_decode_json(value, "lakehouse execution context")
                .map(Some)
        }
    }

    pub(super) fn try_encode_lakehouse_table(
        &self,
        value: Option<&LakehouseExecutionContext>,
    ) -> Result<String> {
        value
            .map(|value| self.try_encode_json(value, "lakehouse execution context"))
            .unwrap_or_else(|| Ok(String::new()))
    }

    pub(super) fn try_decode_catalog_partition_field(
        &self,
        field: &r#gen::CatalogPartitionFieldNode,
    ) -> Result<CatalogPartitionField> {
        let transform_kind = r#gen::PartitionTransformKind::try_from(field.transform_kind)
            .map_err(|_| plan_datafusion_err!("invalid partition transform kind"))?;
        let transform = match transform_kind {
            r#gen::PartitionTransformKind::Unspecified
            | r#gen::PartitionTransformKind::Identity => None,
            r#gen::PartitionTransformKind::Year => Some(PartitionTransform::Year),
            r#gen::PartitionTransformKind::Month => Some(PartitionTransform::Month),
            r#gen::PartitionTransformKind::Day => Some(PartitionTransform::Day),
            r#gen::PartitionTransformKind::Hour => Some(PartitionTransform::Hour),
            r#gen::PartitionTransformKind::Bucket => {
                Some(PartitionTransform::Bucket(field.transform_value))
            }
            r#gen::PartitionTransformKind::Truncate => {
                Some(PartitionTransform::Truncate(field.transform_value))
            }
        };
        Ok(CatalogPartitionField {
            column: field.column.clone(),
            transform,
        })
    }

    pub(super) fn try_encode_catalog_partition_field(
        &self,
        field: &CatalogPartitionField,
    ) -> Result<r#gen::CatalogPartitionFieldNode> {
        let (transform_kind, transform_value) = match field.transform {
            None => (r#gen::PartitionTransformKind::Unspecified as i32, 0),
            Some(PartitionTransform::Identity) => {
                (r#gen::PartitionTransformKind::Identity as i32, 0)
            }
            Some(PartitionTransform::Year) => (r#gen::PartitionTransformKind::Year as i32, 0),
            Some(PartitionTransform::Month) => (r#gen::PartitionTransformKind::Month as i32, 0),
            Some(PartitionTransform::Day) => (r#gen::PartitionTransformKind::Day as i32, 0),
            Some(PartitionTransform::Hour) => (r#gen::PartitionTransformKind::Hour as i32, 0),
            Some(PartitionTransform::Bucket(n)) => {
                (r#gen::PartitionTransformKind::Bucket as i32, n)
            }
            Some(PartitionTransform::Truncate(w)) => {
                (r#gen::PartitionTransformKind::Truncate as i32, w)
            }
        };
        Ok(r#gen::CatalogPartitionFieldNode {
            column: field.column.clone(),
            transform_kind,
            transform_value,
        })
    }

    pub(super) fn try_decode_partitioned_top_k_window_fn_kind(kind: i32) -> Result<WindowFnKind> {
        match r#gen::PartitionedTopKWindowFnKind::try_from(kind).map_err(|_| {
            plan_datafusion_err!("invalid PartitionedTopKExec window function kind: {kind}")
        })? {
            r#gen::PartitionedTopKWindowFnKind::Unspecified => {
                plan_err!("PartitionedTopKExec window function kind is unspecified")
            }
            r#gen::PartitionedTopKWindowFnKind::RowNumber => Ok(WindowFnKind::RowNumber),
            r#gen::PartitionedTopKWindowFnKind::Rank => Ok(WindowFnKind::Rank),
            r#gen::PartitionedTopKWindowFnKind::DenseRank => Ok(WindowFnKind::DenseRank),
        }
    }

    pub(super) fn try_encode_partitioned_top_k_window_fn_kind(kind: WindowFnKind) -> i32 {
        (match kind {
            WindowFnKind::RowNumber => r#gen::PartitionedTopKWindowFnKind::RowNumber,
            WindowFnKind::Rank => r#gen::PartitionedTopKWindowFnKind::Rank,
            WindowFnKind::DenseRank => r#gen::PartitionedTopKWindowFnKind::DenseRank,
        }) as i32
    }

    pub(super) fn try_decode_show_string_style(&self, style: i32) -> Result<ShowStringStyle> {
        let style = r#gen::ShowStringStyle::try_from(style)
            .map_err(|e| plan_datafusion_err!("failed to decode style: {e}"))?;
        let style = match style {
            r#gen::ShowStringStyle::Default => ShowStringStyle::Default,
            r#gen::ShowStringStyle::Vertical => ShowStringStyle::Vertical,
            r#gen::ShowStringStyle::Html => ShowStringStyle::Html,
        };
        Ok(style)
    }

    pub(super) fn try_encode_show_string_style(&self, style: ShowStringStyle) -> Result<i32> {
        let style = match style {
            ShowStringStyle::Default => r#gen::ShowStringStyle::Default,
            ShowStringStyle::Vertical => r#gen::ShowStringStyle::Vertical,
            ShowStringStyle::Html => r#gen::ShowStringStyle::Html,
        };
        Ok(style as i32)
    }

    pub(super) fn try_decode_data_type(&self, buf: &[u8]) -> Result<DataType> {
        let arrow_type = try_decode_message::<gen_datafusion_common::ArrowType>(buf)?;
        Ok((&arrow_type).try_into()?)
    }

    pub(super) fn try_encode_data_type(&self, data_type: &DataType) -> Result<Vec<u8>> {
        try_encode_message::<gen_datafusion_common::ArrowType>(data_type.try_into()?)
    }

    pub(super) fn try_decode_scalar_value(&self, buf: &[u8]) -> Result<ScalarValue> {
        let value = try_decode_message::<gen_datafusion_common::ScalarValue>(buf)?;
        Ok((&value).try_into()?)
    }

    pub(super) fn try_encode_scalar_value(&self, value: &ScalarValue) -> Result<Vec<u8>> {
        try_encode_message::<gen_datafusion_common::ScalarValue>(value.try_into()?)
    }

    pub(super) fn try_decode_statistics(&self, buf: &[u8]) -> Result<Statistics> {
        let statistics = try_decode_message::<gen_datafusion_common::Statistics>(buf)?;
        (&statistics).try_into()
    }

    pub(super) fn try_encode_statistics(&self, statistics: &Statistics) -> Result<Vec<u8>> {
        try_encode_message::<gen_datafusion_common::Statistics>(statistics.into())
    }
}
