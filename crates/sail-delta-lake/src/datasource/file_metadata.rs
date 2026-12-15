// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::StructArray;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields, TimeUnit};
use datafusion::common::{Result, ScalarValue, exec_datafusion_err};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::execution::object_store::ObjectStoreUrl;
use sail_common_datafusion::input_file::InputFileMetadata;
use serde::{Deserialize, Serialize};

pub(crate) const METADATA: &str = "_metadata";

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub(crate) enum FileMetadataField {
    Path,
    Name,
    Size,
    BlockStart,
    BlockLength,
    ModificationTime,
}

impl FileMetadataField {
    pub(crate) const ALL: [Self; 6] = [
        Self::Path,
        Self::Name,
        Self::Size,
        Self::BlockStart,
        Self::BlockLength,
        Self::ModificationTime,
    ];

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Path => "file_path",
            Self::Name => "file_name",
            Self::Size => "file_size",
            Self::BlockStart => "file_block_start",
            Self::BlockLength => "file_block_length",
            Self::ModificationTime => "file_modification_time",
        }
    }

    pub(crate) fn is_block(&self) -> bool {
        matches!(self, Self::BlockStart | Self::BlockLength)
    }

    fn field(self) -> Field {
        let data_type = match self {
            Self::Path | Self::Name => DataType::Utf8,
            Self::Size | Self::BlockStart | Self::BlockLength => DataType::Int64,
            Self::ModificationTime => {
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
            }
        };
        Field::new(self.name(), data_type, false)
    }
}

pub(crate) fn metadata_field(fields: &[FileMetadataField]) -> FieldRef {
    let fields: Fields = fields.iter().map(|f| f.field()).collect();
    Arc::new(Field::new(METADATA, DataType::Struct(fields), false))
}

pub(crate) fn metadata_value(
    fields: &[FileMetadataField],
    store: &ObjectStoreUrl,
    file: &PartitionedFile,
) -> Result<ScalarValue> {
    let input = InputFileMetadata::try_new(store, file)?;
    let values = fields
        .iter()
        .map(|field| {
            let value = match field {
                FileMetadataField::Path => ScalarValue::Utf8(Some(
                    input
                        .name
                        .strip_prefix("file:///")
                        .map_or_else(|| input.name.clone(), |path| format!("file:/{path}")),
                )),
                FileMetadataField::Name => ScalarValue::Utf8(Some(
                    file.object_meta
                        .location
                        .filename()
                        .unwrap_or_default()
                        .to_owned(),
                )),
                FileMetadataField::Size => ScalarValue::Int64(Some(
                    i64::try_from(file.object_meta.size)
                        .map_err(|_| exec_datafusion_err!("file size exceeds i64"))?,
                )),
                FileMetadataField::BlockStart => ScalarValue::Int64(Some(input.block_start)),
                FileMetadataField::BlockLength => ScalarValue::Int64(Some(input.block_length)),
                FileMetadataField::ModificationTime => ScalarValue::TimestampMicrosecond(
                    Some(file.object_meta.last_modified.timestamp_micros()),
                    Some("UTC".into()),
                ),
            };
            value.to_array()
        })
        .collect::<Result<Vec<_>>>()?;
    let fields: Fields = fields.iter().map(|f| f.field()).collect();
    Ok(ScalarValue::Struct(Arc::new(StructArray::try_new(
        fields, values, None,
    )?)))
}
