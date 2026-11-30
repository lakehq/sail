// SPDX-License-Identifier: Apache-2.0

use datafusion::common::{Result, plan_datafusion_err, plan_err};
use sail_common_datafusion::catalog::{
    CatalogPartitionField, LakehouseExecutionContext, PartitionTransform,
};
use sail_common_datafusion::command::CommandOutput;
use sail_common_datafusion::datasource::PhysicalSinkMode;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::plan::r#gen as wire;

pub(super) fn try_decode_physical_sink_mode(
    proto_mode: &wire::PhysicalSinkMode,
) -> Result<PhysicalSinkMode> {
    let wire::PhysicalSinkMode { mode } = proto_mode;
    match mode {
        Some(wire::physical_sink_mode::Mode::Append(wire::AppendMode {})) => {
            Ok(PhysicalSinkMode::Append)
        }
        Some(wire::physical_sink_mode::Mode::Overwrite(wire::OverwriteMode {})) => {
            Ok(PhysicalSinkMode::Overwrite)
        }
        Some(wire::physical_sink_mode::Mode::OverwriteIf(wire::OverwriteIfMode { source })) => {
            Ok(PhysicalSinkMode::OverwriteIf {
                condition: None,
                source: source.clone(),
            })
        }
        Some(wire::physical_sink_mode::Mode::ErrorIfExists(wire::ErrorIfExistsMode {})) => {
            Ok(PhysicalSinkMode::ErrorIfExists)
        }
        Some(wire::physical_sink_mode::Mode::IgnoreIfExists(wire::IgnoreIfExistsMode {})) => {
            Ok(PhysicalSinkMode::IgnoreIfExists)
        }
        Some(wire::physical_sink_mode::Mode::OverwritePartitions(
            wire::OverwritePartitionsMode {},
        )) => Ok(PhysicalSinkMode::OverwritePartitions),
        None => plan_err!("PhysicalSinkMode is missing"),
    }
}

pub(super) fn try_encode_physical_sink_mode(
    mode: &PhysicalSinkMode,
) -> Result<wire::PhysicalSinkMode> {
    let mode = match mode {
        PhysicalSinkMode::Append => wire::physical_sink_mode::Mode::Append(wire::AppendMode {}),
        PhysicalSinkMode::Overwrite => {
            wire::physical_sink_mode::Mode::Overwrite(wire::OverwriteMode {})
        }
        PhysicalSinkMode::OverwriteIf { source, .. } => {
            wire::physical_sink_mode::Mode::OverwriteIf(wire::OverwriteIfMode {
                source: source.clone(),
            })
        }
        PhysicalSinkMode::ErrorIfExists => {
            wire::physical_sink_mode::Mode::ErrorIfExists(wire::ErrorIfExistsMode {})
        }
        PhysicalSinkMode::IgnoreIfExists => {
            wire::physical_sink_mode::Mode::IgnoreIfExists(wire::IgnoreIfExistsMode {})
        }
        PhysicalSinkMode::OverwritePartitions => {
            wire::physical_sink_mode::Mode::OverwritePartitions(wire::OverwritePartitionsMode {})
        }
    };
    Ok(wire::PhysicalSinkMode { mode: Some(mode) })
}

pub(super) fn try_decode_command_output(output: i32) -> Result<CommandOutput> {
    match wire::CommandOutput::try_from(output)
        .map_err(|_| plan_datafusion_err!("invalid command output"))?
    {
        wire::CommandOutput::Empty => Ok(CommandOutput::Empty),
        wire::CommandOutput::Count => Ok(CommandOutput::Count),
        wire::CommandOutput::AffectedRows => Ok(CommandOutput::AffectedRows),
        wire::CommandOutput::MergeRows => Ok(CommandOutput::MergeRows),
        wire::CommandOutput::Unspecified => plan_err!("command output is unspecified"),
    }
}

pub(super) fn encode_command_output(output: CommandOutput) -> i32 {
    (match output {
        CommandOutput::Empty => wire::CommandOutput::Empty,
        CommandOutput::Count => wire::CommandOutput::Count,
        CommandOutput::AffectedRows => wire::CommandOutput::AffectedRows,
        CommandOutput::MergeRows => wire::CommandOutput::MergeRows,
    }) as i32
}

pub(super) fn try_decode_json<T: DeserializeOwned>(value: &str, description: &str) -> Result<T> {
    serde_json::from_str(value)
        .map_err(|e| plan_datafusion_err!("failed to decode {description}: {e}"))
}

pub(super) fn try_encode_json<T: Serialize + ?Sized>(
    value: &T,
    description: &str,
) -> Result<String> {
    serde_json::to_string(value)
        .map_err(|e| plan_datafusion_err!("failed to encode {description}: {e}"))
}

pub(super) fn try_decode_lakehouse_table(value: &str) -> Result<Option<LakehouseExecutionContext>> {
    if value.is_empty() {
        Ok(None)
    } else {
        try_decode_json(value, "lakehouse execution context").map(Some)
    }
}

pub(super) fn try_encode_lakehouse_table(
    value: Option<&LakehouseExecutionContext>,
) -> Result<String> {
    value
        .map(|value| try_encode_json(value, "lakehouse execution context"))
        .unwrap_or_else(|| Ok(String::new()))
}

pub(super) fn try_decode_catalog_partition_field(
    field: &wire::CatalogPartitionFieldNode,
) -> Result<CatalogPartitionField> {
    let transform_kind = wire::PartitionTransformKind::try_from(field.transform_kind)
        .map_err(|_| plan_datafusion_err!("invalid partition transform kind"))?;
    let transform = match transform_kind {
        wire::PartitionTransformKind::Unspecified | wire::PartitionTransformKind::Identity => None,
        wire::PartitionTransformKind::Year => Some(PartitionTransform::Year),
        wire::PartitionTransformKind::Month => Some(PartitionTransform::Month),
        wire::PartitionTransformKind::Day => Some(PartitionTransform::Day),
        wire::PartitionTransformKind::Hour => Some(PartitionTransform::Hour),
        wire::PartitionTransformKind::Bucket => {
            Some(PartitionTransform::Bucket(field.transform_value))
        }
        wire::PartitionTransformKind::Truncate => {
            Some(PartitionTransform::Truncate(field.transform_value))
        }
    };
    Ok(CatalogPartitionField {
        column: field.column.clone(),
        transform,
    })
}

pub(super) fn try_encode_catalog_partition_field(
    field: &CatalogPartitionField,
) -> Result<wire::CatalogPartitionFieldNode> {
    let (transform_kind, transform_value) = match field.transform {
        None => (wire::PartitionTransformKind::Unspecified as i32, 0),
        Some(PartitionTransform::Identity) => (wire::PartitionTransformKind::Identity as i32, 0),
        Some(PartitionTransform::Year) => (wire::PartitionTransformKind::Year as i32, 0),
        Some(PartitionTransform::Month) => (wire::PartitionTransformKind::Month as i32, 0),
        Some(PartitionTransform::Day) => (wire::PartitionTransformKind::Day as i32, 0),
        Some(PartitionTransform::Hour) => (wire::PartitionTransformKind::Hour as i32, 0),
        Some(PartitionTransform::Bucket(n)) => (wire::PartitionTransformKind::Bucket as i32, n),
        Some(PartitionTransform::Truncate(w)) => (wire::PartitionTransformKind::Truncate as i32, w),
    };
    Ok(wire::CatalogPartitionFieldNode {
        column: field.column.clone(),
        transform_kind,
        transform_value,
    })
}
