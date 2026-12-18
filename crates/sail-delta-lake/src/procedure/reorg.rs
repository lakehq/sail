// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};

use datafusion::arrow::datatypes::{
    DataType as ArrowDataType, Fields, Schema as ArrowSchema, TimeUnit,
};
use datafusion::catalog::Session;
use datafusion::common::{DataFusionError, Result};
use futures::{StreamExt, TryStreamExt};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
use sail_common_datafusion::scan::ObjectStoreParquetReader;
use sail_common_datafusion::variant::is_marked_variant_storage_type;

use crate::datasource::scan::rewrite_data_file_location;
use crate::delta_log::LogStoreRef;
use crate::schema::paths::{parquet_name_key, parquet_path_key, physical_paths_with_leaves};
use crate::snapshot::DeltaSnapshot;
use crate::spec::{
    Add, ColumnMappingMode, ColumnMetadataKey, DataType as DeltaDataType, MetadataValue,
    PrimitiveType, StructField, StructType, TableFeature,
};

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/b4199811353b4205e5ab1c6b095d086601bd74e8/spark/src/main/scala/org/apache/spark/sql/delta/commands/DeltaReorgTableCommand.scala#L114-L139
/// Select files containing deleted rows or physical fields absent from the current schema.
/// The caller has already restricted the candidates to the requested partitions.
pub(super) async fn files_to_purge(
    session: &dyn Session,
    snapshot: &DeltaSnapshot,
    log_store: &LogStoreRef,
    candidates: Vec<Add>,
) -> Result<Vec<Add>> {
    // Shredding adds file-specific fields below a Variant. Use the table schema
    // to distinguish these from dropped fields even if the footer lacks Arrow metadata.
    let mut variants = HashSet::new();
    let mut current = physical_paths_with_leaves(
        snapshot.schema(),
        snapshot.effective_column_mapping_mode(),
        |path, data_type| {
            if !is_marked_variant_storage_type(data_type) {
                return false;
            }
            variants.insert(parquet_path_key(path));
            true
        },
    );
    let variants = &variants;
    if snapshot
        .protocol()
        .supports_writer_feature(&TableFeature::RowTracking)
    {
        let props = snapshot.table_properties();
        for name in [
            props.materialized_row_id_column_name(),
            props.materialized_row_commit_version_column_name(),
        ]
        .into_iter()
        .flatten()
        {
            current.insert(vec![name.to_owned()]);
        }
    }
    let current = current
        .iter()
        .map(|path| parquet_path_key(path))
        .collect::<HashSet<_>>();
    let current = &current;
    let store = &log_store.root_object_store(None);
    let options = &session.config_options().execution;
    futures::stream::iter(candidates)
        .map(|file| async move {
            if file
                .deletion_vector
                .as_ref()
                .is_some_and(|dv| dv.cardinality > 0 || file.get_stats().ok().flatten().is_none())
            {
                return Ok(Some(file));
            }
            let location = rewrite_data_file_location(snapshot.table_url(), &file.path)?;
            let reader = ObjectStoreParquetReader::new(
                store.clone(),
                location,
                u64::try_from(file.size).map_err(|e| DataFusionError::External(Box::new(e)))?,
                options.parquet.metadata_size_hint,
            );
            let footer = ParquetRecordBatchStreamBuilder::new(reader).await?;
            let dropped =
                physical_paths_with_leaves(footer.schema(), ColumnMappingMode::None, |path, _| {
                    !variants.is_empty() && variants.contains(&parquet_path_key(path))
                })
                .iter()
                .any(|path| !current.contains(&parquet_path_key(path)));
            Ok::<_, DataFusionError>(dropped.then_some(file))
        })
        .buffer_unordered(options.meta_fetch_concurrency.get())
        .try_filter_map(|file| async { Ok(file) })
        .try_collect()
        .await
}
// SPDX-SnippetEnd

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/b4199811353b4205e5ab1c6b095d086601bd74e8/spark/src/main/scala/org/apache/spark/sql/delta/commands/ReorgTableHelper.scala#L46-L56
/// Select files whose Parquet schema contains a column with a different physical type than the
/// current table schema.
pub(super) async fn files_with_different_types(
    session: &dyn Session,
    snapshot: &DeltaSnapshot,
    log_store: &LogStoreRef,
    candidates: Vec<Add>,
) -> Result<Vec<Add>> {
    if candidates.is_empty() {
        return Ok(vec![]);
    }
    let table_schema = snapshot.metadata().parse_schema()?;
    let mode = snapshot.effective_column_mapping_mode();
    let table_schema = &table_schema;
    let store = &log_store.root_object_store(None);
    let options = &session.config_options().execution;
    futures::stream::iter(candidates)
        .map(|file| async move {
            let location = rewrite_data_file_location(snapshot.table_url(), &file.path)?;
            let reader = ObjectStoreParquetReader::new(
                store.clone(),
                location,
                u64::try_from(file.size).map_err(|e| DataFusionError::External(Box::new(e)))?,
                options.parquet.metadata_size_hint,
            );
            let footer = ParquetRecordBatchStreamBuilder::new(reader).await?;
            let differs = file_has_different_types(footer.schema(), table_schema, mode);
            Ok::<_, DataFusionError>(differs.then_some(file))
        })
        .buffer_unordered(options.meta_fetch_concurrency.get())
        .try_filter_map(|file| async { Ok(file) })
        .try_collect()
        .await
}

fn file_has_different_types(
    file_schema: &ArrowSchema,
    table_schema: &StructType,
    mode: ColumnMappingMode,
) -> bool {
    struct_has_different_types(file_schema.fields(), table_schema, mode)
}

fn struct_has_different_types(
    file_fields: &Fields,
    table_struct: &StructType,
    mode: ColumnMappingMode,
) -> bool {
    let by_name: HashMap<String, &StructField> = table_struct
        .fields()
        .map(|field| (parquet_name_key(field.physical_name(mode)), field))
        .collect();
    let by_id: HashMap<i64, &StructField> = if mode == ColumnMappingMode::Id {
        table_struct
            .fields()
            .filter_map(|field| {
                let id = match field.get_config_value(&ColumnMetadataKey::ColumnMappingId) {
                    Some(MetadataValue::Number(id)) => *id,
                    _ => return None,
                };
                Some((id, field))
            })
            .collect()
    } else {
        HashMap::new()
    };

    for file_field in file_fields {
        let table_field = match mode {
            ColumnMappingMode::Id => {
                if let Some(id) = file_field
                    .metadata()
                    .get(PARQUET_FIELD_ID_META_KEY)
                    .and_then(|v| v.parse::<i64>().ok())
                {
                    by_id.get(&id).copied()
                } else {
                    by_name.get(&parquet_name_key(file_field.name())).copied()
                }
            }
            ColumnMappingMode::Name | ColumnMappingMode::None => {
                by_name.get(&parquet_name_key(file_field.name())).copied()
            }
        };
        if let Some(table_field) = table_field
            && type_differs(file_field.data_type(), table_field.data_type(), mode)
        {
            return true;
        }
    }
    false
}

fn type_differs(
    file_type: &ArrowDataType,
    table_type: &DeltaDataType,
    mode: ColumnMappingMode,
) -> bool {
    if let ArrowDataType::Dictionary(_, value_type) = file_type {
        return type_differs(value_type, table_type, mode);
    }
    match (file_type, table_type) {
        // Variant is a logical leaf whose Parquet storage may be shredded into file-specific fields.
        (_, DeltaDataType::Variant(_)) => false,
        (ArrowDataType::Struct(file_fields), DeltaDataType::Struct(table_struct)) => {
            struct_has_different_types(file_fields, table_struct, mode)
        }
        (
            ArrowDataType::List(file_elem)
            | ArrowDataType::LargeList(file_elem)
            | ArrowDataType::ListView(file_elem)
            | ArrowDataType::LargeListView(file_elem)
            | ArrowDataType::FixedSizeList(file_elem, _),
            DeltaDataType::Array(table_arr),
        ) => type_differs(file_elem.data_type(), table_arr.element_type(), mode),
        (ArrowDataType::Map(file_entries, _), DeltaDataType::Map(table_map)) => {
            let ArrowDataType::Struct(fields) = file_entries.data_type() else {
                return true;
            };
            let [key_field, value_field] = fields.as_ref() else {
                return true;
            };
            type_differs(key_field.data_type(), table_map.key_type(), mode)
                || type_differs(value_field.data_type(), table_map.value_type(), mode)
        }
        (file_type, DeltaDataType::Primitive(table_prim)) => {
            !arrow_matches_delta_primitive(file_type, table_prim)
        }
        _ => true,
    }
}

fn arrow_matches_delta_primitive(file_type: &ArrowDataType, table_prim: &PrimitiveType) -> bool {
    match (file_type, table_prim) {
        (
            ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View,
            PrimitiveType::String,
        ) => true,
        (ArrowDataType::Int8, PrimitiveType::Byte) => true,
        (ArrowDataType::Int16, PrimitiveType::Short) => true,
        (ArrowDataType::Int32, PrimitiveType::Integer) => true,
        (ArrowDataType::Int64, PrimitiveType::Long) => true,
        (ArrowDataType::Float32, PrimitiveType::Float) => true,
        (ArrowDataType::Float64, PrimitiveType::Double) => true,
        (ArrowDataType::Boolean, PrimitiveType::Boolean) => true,
        (
            ArrowDataType::Binary
            | ArrowDataType::LargeBinary
            | ArrowDataType::BinaryView
            | ArrowDataType::FixedSizeBinary(_),
            PrimitiveType::Binary,
        ) => true,
        (ArrowDataType::Date32 | ArrowDataType::Date64, PrimitiveType::Date) => true,
        // Legacy INT96 Parquet timestamps decode as Timestamp(Nanosecond, None) in Arrow.
        (
            ArrowDataType::Timestamp(_, Some(_))
            | ArrowDataType::Timestamp(TimeUnit::Nanosecond, None),
            PrimitiveType::Timestamp,
        ) => true,
        (ArrowDataType::Timestamp(TimeUnit::Microsecond, None), PrimitiveType::TimestampNtz) => {
            true
        }
        (
            ArrowDataType::Decimal32(p, s)
            | ArrowDataType::Decimal64(p, s)
            | ArrowDataType::Decimal128(p, s)
            | ArrowDataType::Decimal256(p, s),
            PrimitiveType::Decimal(dec),
        ) => *p == dec.precision() && u8::try_from(*s).is_ok_and(|scale| scale == dec.scale()),
        _ => false,
    }
}
// SPDX-SnippetEnd

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::Field;

    use super::*;
    use crate::spec::{ArrayType, MapType};

    fn mapped_field(
        logical: &str,
        physical: &str,
        id: i64,
        data_type: DeltaDataType,
    ) -> StructField {
        StructField::nullable(logical, data_type).with_metadata([
            (
                ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                MetadataValue::String(physical.to_string()),
            ),
            (
                ColumnMetadataKey::ColumnMappingId.as_ref(),
                MetadataValue::Number(id),
            ),
        ])
    }

    #[test]
    fn file_has_different_types_checks_primitives_and_special_encodings() -> Result<()> {
        let table = StructType::try_new([
            StructField::nullable("i", DeltaDataType::LONG),
            StructField::nullable("f", DeltaDataType::DOUBLE),
            StructField::nullable("d", DeltaDataType::decimal(10, 2)?),
            StructField::nullable("ts", DeltaDataType::TIMESTAMP),
            StructField::nullable("ts_ntz", DeltaDataType::TIMESTAMP_NTZ),
            StructField::nullable("s", DeltaDataType::STRING),
            StructField::nullable("v", DeltaDataType::unshredded_variant()),
            StructField::nullable("added_later", DeltaDataType::INTEGER),
        ])?;

        // Matching file: uses legacy INT96 Timestamp, Utf8View, Dictionary, shredded Variant,
        // omits added_later, and includes an extra dropped column.
        let matching = ArrowSchema::new(vec![
            Field::new("I", ArrowDataType::Int64, false),
            Field::new("f", ArrowDataType::Float64, true),
            Field::new("d", ArrowDataType::Decimal128(10, 2), true),
            Field::new(
                "ts",
                ArrowDataType::Timestamp(TimeUnit::Nanosecond, None),
                true,
            ),
            Field::new(
                "ts_ntz",
                ArrowDataType::Timestamp(TimeUnit::Microsecond, None),
                true,
            ),
            Field::new(
                "s",
                ArrowDataType::Dictionary(
                    Box::new(ArrowDataType::Int32),
                    Box::new(ArrowDataType::Utf8View),
                ),
                true,
            ),
            Field::new_struct(
                "v",
                vec![
                    Field::new("metadata", ArrowDataType::Binary, false),
                    Field::new("typed_value", ArrowDataType::Int32, true),
                ],
                true,
            ),
            Field::new("dropped_col", ArrowDataType::Int8, true),
        ]);
        assert!(!file_has_different_types(
            &matching,
            &table,
            ColumnMappingMode::None
        ));

        for mismatched_field in [
            Field::new("i", ArrowDataType::Int32, true),
            Field::new("f", ArrowDataType::Float32, true),
            Field::new("f", ArrowDataType::Int32, true),
            Field::new("d", ArrowDataType::Decimal128(5, 2), true),
            Field::new("d", ArrowDataType::Decimal128(10, 3), true),
            Field::new("d", ArrowDataType::Int32, true),
            Field::new("ts_ntz", ArrowDataType::Date32, true),
            Field::new(
                "ts_ntz",
                ArrowDataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
        ] {
            let schema = ArrowSchema::new(vec![mismatched_field]);
            assert!(file_has_different_types(
                &schema,
                &table,
                ColumnMappingMode::None
            ));
        }
        Ok(())
    }

    #[test]
    fn file_has_different_types_checks_nested_collections_and_structs() -> Result<()> {
        let table = StructType::try_new([
            StructField::nullable(
                "s",
                DeltaDataType::Struct(Box::new(StructType::try_new([StructField::nullable(
                    "x",
                    DeltaDataType::LONG,
                )])?)),
            ),
            StructField::nullable(
                "arr",
                DeltaDataType::Array(Box::new(ArrayType::new(DeltaDataType::LONG, true))),
            ),
            StructField::nullable(
                "m",
                DeltaDataType::Map(Box::new(MapType::new(
                    DeltaDataType::LONG,
                    DeltaDataType::decimal(12, 2)?,
                    true,
                ))),
            ),
        ])?;

        let matching = ArrowSchema::new(vec![
            Field::new_struct("s", vec![Field::new("x", ArrowDataType::Int64, true)], true),
            Field::new(
                "arr",
                ArrowDataType::List(Arc::new(Field::new("item", ArrowDataType::Int64, true))),
                true,
            ),
            Field::new_map(
                "m",
                "entries",
                Field::new("keys", ArrowDataType::Int64, false),
                Field::new("values", ArrowDataType::Decimal128(12, 2), true),
                false,
                true,
            ),
        ]);
        assert!(!file_has_different_types(
            &matching,
            &table,
            ColumnMappingMode::None
        ));

        let old_struct = ArrowSchema::new(vec![Field::new_struct(
            "s",
            vec![Field::new("x", ArrowDataType::Int32, true)],
            true,
        )]);
        assert!(file_has_different_types(
            &old_struct,
            &table,
            ColumnMappingMode::None
        ));

        let old_list = ArrowSchema::new(vec![Field::new(
            "arr",
            ArrowDataType::List(Arc::new(Field::new("item", ArrowDataType::Int32, true))),
            true,
        )]);
        assert!(file_has_different_types(
            &old_list,
            &table,
            ColumnMappingMode::None
        ));

        let old_map_key = ArrowSchema::new(vec![Field::new_map(
            "m",
            "entries",
            Field::new("keys", ArrowDataType::Int32, false),
            Field::new("values", ArrowDataType::Decimal128(12, 2), true),
            false,
            true,
        )]);
        assert!(file_has_different_types(
            &old_map_key,
            &table,
            ColumnMappingMode::None
        ));

        let old_map_val = ArrowSchema::new(vec![Field::new_map(
            "m",
            "entries",
            Field::new("keys", ArrowDataType::Int64, false),
            Field::new("values", ArrowDataType::Decimal128(8, 2), true),
            false,
            true,
        )]);
        assert!(file_has_different_types(
            &old_map_val,
            &table,
            ColumnMappingMode::None
        ));
        Ok(())
    }

    #[test]
    fn file_has_different_types_respects_column_mapping_name_and_id() -> Result<()> {
        let table = StructType::try_new([
            mapped_field("renamed", "col-1", 1, DeltaDataType::LONG),
            mapped_field(
                "nested",
                "col-2",
                2,
                DeltaDataType::Struct(Box::new(StructType::try_new([mapped_field(
                    "inner",
                    "col-3",
                    3,
                    DeltaDataType::DOUBLE,
                )])?)),
            ),
        ])?;

        // Name mode matches physical names.
        let name_matching = ArrowSchema::new(vec![
            Field::new("col-1", ArrowDataType::Int64, true),
            Field::new_struct(
                "col-2",
                vec![Field::new("col-3", ArrowDataType::Float64, true)],
                true,
            ),
        ]);
        assert!(!file_has_different_types(
            &name_matching,
            &table,
            ColumnMappingMode::Name
        ));

        let name_mismatched = ArrowSchema::new(vec![
            Field::new("col-1", ArrowDataType::Int64, true),
            Field::new_struct(
                "col-2",
                vec![Field::new("col-3", ArrowDataType::Float32, true)],
                true,
            ),
        ]);
        assert!(file_has_different_types(
            &name_mismatched,
            &table,
            ColumnMappingMode::Name
        ));

        // ID mode matches PARQUET:field_id even when file column names differ, and ignores
        // dropped fields whose ID is absent from the current table schema.
        let with_id = |field: Field, id: i64| {
            field.with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                id.to_string(),
            )]))
        };
        let id_matching = ArrowSchema::new(vec![
            with_id(Field::new("legacy_name", ArrowDataType::Int64, true), 1),
            with_id(Field::new("col-1", ArrowDataType::Int8, true), 99),
        ]);
        assert!(!file_has_different_types(
            &id_matching,
            &table,
            ColumnMappingMode::Id
        ));

        let id_mismatched = ArrowSchema::new(vec![with_id(
            Field::new("legacy_name", ArrowDataType::Int32, true),
            1,
        )]);
        assert!(file_has_different_types(
            &id_mismatched,
            &table,
            ColumnMappingMode::Id
        ));

        // Fallback to physical name in ID mode when PARQUET:field_id is absent.
        let id_fallback_mismatched = ArrowSchema::new(vec![Field::new_struct(
            "col-2",
            vec![Field::new("col-3", ArrowDataType::Float32, true)],
            true,
        )]);
        assert!(file_has_different_types(
            &id_fallback_mismatched,
            &table,
            ColumnMappingMode::Id
        ));
        Ok(())
    }
}
