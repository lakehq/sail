// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};

use arrow::datatypes::{DataType, Field};
use chrono::Utc;
use sail_catalog::error::{CatalogError, CatalogResult};
use sail_catalog::hive_format::{
    HiveDetectedFormat, HiveStorageFormat, VIEW_CONTEXT_KEY, decode_view_context,
    encode_view_context,
};
use sail_catalog::provider::{
    CreateDatabaseOptions, CreateTableColumnOptions, CreateViewColumnOptions, CreateViewOptions,
    Namespace,
};
use sail_catalog::utils::quote_namespace_if_needed;
use sail_common_datafusion::catalog::iceberg::{
    ICEBERG_TABLE_TYPE_KEY, ICEBERG_TABLE_TYPE_VALUE, is_iceberg_table_marker,
};
use sail_common_datafusion::catalog::managed::{
    METADATA_LOCATION_UNDERSCORE_KEY, is_metadata_location_key,
};
use sail_common_datafusion::catalog::{
    DatabaseStatus, TableColumnStatus, TableKind, TableStatus, identity_partition_fields,
    resolve_storage_column_index,
};
use sail_common_datafusion::column_features::{
    ColumnFeatureKey, ColumnFeatures, ColumnFeaturesBuilder,
};
use sail_common_hms::hms::{
    Database, FieldSchema, PrincipalType, SerDeInfo, StorageDescriptor, Table,
};

use crate::data_type::{
    arrow_to_hive_type, hive_type_to_arrow, spark_struct_json_from_fields,
    spark_struct_json_to_fields,
};

pub(crate) const COMMENT_KEY: &str = "comment";
pub(crate) const EXTERNAL_KEY: &str = "EXTERNAL";
pub(crate) const EXTERNAL_TRUE: &str = "TRUE";
pub(crate) const SPARK_DATASOURCE_PROVIDER_KEY: &str = "spark.sql.sources.provider";
pub(crate) const SPARK_DATASOURCE_PATH_KEY: &str = "path";
pub(crate) const SPARK_SCHEMA_KEY: &str = "spark.sql.sources.schema";
pub(crate) const EXTERNAL_TABLE_TYPE: &str = "EXTERNAL_TABLE";
pub(crate) const VIRTUAL_VIEW_TYPE: &str = "VIRTUAL_VIEW";
/// Placeholder owner matching Spark/Hive convention for unauthenticated contexts.
/// Used as a literal owner name when no authenticated principal is available.
pub(crate) const DEFAULT_OWNER: &str = "user.name";

pub(crate) struct GenericDataSourceFormat<'a> {
    pub logical_format: &'a str,
    pub storage: &'a HiveStorageFormat,
}

pub(crate) fn validate_namespace(namespace: &Namespace) -> CatalogResult<String> {
    if !namespace.tail.is_empty() {
        return Err(CatalogError::InvalidNamespace(format!(
            "Hive Metastore only supports flat databases, got namespace '{}'",
            quote_namespace_if_needed(namespace)
        )));
    }
    Ok(namespace.head.to_string())
}

pub(crate) fn database_to_status(
    catalog: &str,
    database: &Database,
) -> CatalogResult<DatabaseStatus> {
    let name = database
        .name
        .as_ref()
        .ok_or_else(|| CatalogError::External("Database is missing a name".to_string()))?;

    Ok(DatabaseStatus {
        catalog: catalog.to_string(),
        database: vec![name.to_string()],
        comment: database.description.as_ref().map(ToString::to_string),
        location: database.location_uri.as_ref().map(ToString::to_string),
        properties: map_to_vec(database.parameters.as_ref()),
    })
}

// HiveCatalog reads and updates the exact metadata_location key. Other spellings can
// be stale even when they were once equal, so hide them from both resolution and CAS.
pub(crate) fn table_parameters(table: &Table) -> impl Iterator<Item = (&str, &str)> + Clone {
    let parameters = table.parameters.as_ref();
    let canonical = parameters.is_some_and(|p| p.contains_key(METADATA_LOCATION_UNDERSCORE_KEY))
        && is_iceberg_table_parameters(parameters);
    parameters
        .into_iter()
        .flatten()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .filter(move |(key, _)| {
            !canonical
                || *key == METADATA_LOCATION_UNDERSCORE_KEY
                || !is_metadata_location_key(key.trim())
        })
}

pub(crate) fn table_to_status(
    catalog: &str,
    database: &Namespace,
    table: &Table,
) -> CatalogResult<TableStatus> {
    let name = table
        .table_name
        .as_ref()
        .ok_or_else(|| CatalogError::External("Table is missing a name".to_string()))?
        .to_string();
    let mut properties = filter_spark_properties(
        table_parameters(table)
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
    );
    // Spark persists file-source OPTIONS in the storage descriptor's SerDe parameters.
    if let Some(parameters) = table
        .sd
        .as_ref()
        .and_then(|sd| sd.serde_info.as_ref())
        .and_then(|serde| serde.parameters.as_ref())
    {
        for (key, value) in parameters {
            if matches!(
                key.to_ascii_lowercase().as_str(),
                "pathglobfilter"
                    | "path_glob_filter"
                    | "recursivefilelookup"
                    | "basepath"
                    | "timezone"
            ) {
                let option = format!("option.{key}");
                if !properties
                    .iter()
                    .any(|(k, _)| k.eq_ignore_ascii_case(&option))
                {
                    properties.push((option, value.clone()));
                }
            }
        }
    }
    properties.sort();
    let comment = extract_property(table.parameters.as_ref(), COMMENT_KEY);
    let storage = table.sd.as_ref();
    let is_iceberg = is_iceberg_table_parameters(table.parameters.as_ref());
    let is_delta = is_delta_table_parameters(table.parameters.as_ref());
    // Delta's `_delta_log` is authoritative for schema and partitioning; legacy
    // HMS Delta tables may still carry stale `partition_keys` that no longer match
    // the current schema after an in-place replacement.
    let partition_columns = if is_delta {
        vec![]
    } else {
        table
            .partition_keys
            .as_ref()
            .map(|keys| field_names(keys))
            .unwrap_or_default()
    };
    let spark_columns = if is_iceberg {
        None
    } else {
        columns_from_spark_properties(table.parameters.as_ref())?
    };
    let columns = match spark_columns {
        Some(spark_columns) => reorder_spark_columns(spark_columns, &partition_columns)?,
        None if is_delta => columns_from_hms_delta(storage, table.partition_keys.as_ref())?,
        None => columns_from_hms(storage, table.partition_keys.as_ref())?,
    };
    let location = table_location(table);
    let format = if is_iceberg {
        ICEBERG_TABLE_TYPE_VALUE.to_string()
    } else {
        resolve_data_source_format(table.parameters.as_ref(), storage)
    };
    let partition_by = if is_delta {
        vec![]
    } else {
        table
            .partition_keys
            .as_ref()
            .map(|keys| identity_partition_fields(&field_names(keys)))
            .unwrap_or_default()
    };
    let is_external = table.table_type.as_deref() == Some(EXTERNAL_TABLE_TYPE);
    Ok(TableStatus {
        catalog: Some(catalog.to_string()),
        database: database.clone().into(),
        name,
        kind: TableKind::Table {
            columns,
            comment,
            constraints: vec![],
            location,
            format,
            partition_by,
            sort_by: vec![],
            bucket_by: storage.and_then(|sd| {
                let columns = sd.bucket_cols.as_ref().filter(|cols| !cols.is_empty())?;
                Some(sail_common_datafusion::catalog::CatalogTableBucketBy {
                    columns: columns.clone(),
                    num_buckets: usize::try_from(sd.num_buckets.unwrap_or_default())
                        .unwrap_or_default(),
                })
            }),
            properties,
            is_external,
        },
        catalog_metadata: vec![],
    })
}

fn field_names(keys: &[FieldSchema]) -> Vec<String> {
    keys.iter()
        .filter_map(|field| field.name.as_ref().map(ToString::to_string))
        .collect()
}

fn is_view_context_property(key: &str) -> bool {
    key.strip_prefix(VIEW_CONTEXT_KEY).is_some_and(|suffix| {
        suffix.is_empty() || suffix == ".numParts" || suffix.starts_with(".part.")
    })
}

pub(crate) fn view_to_status(
    catalog: &str,
    database: &Namespace,
    table: &Table,
) -> CatalogResult<TableStatus> {
    let name = table
        .table_name
        .as_ref()
        .ok_or_else(|| CatalogError::External("View is missing a name".to_string()))?
        .to_string();
    let definition = table
        .view_original_text
        .as_ref()
        .or(table.view_expanded_text.as_ref())
        .ok_or_else(|| CatalogError::External("View is missing a definition".to_string()))?
        .to_string();

    let context = read_large_table_prop(table.parameters.as_ref(), VIEW_CONTEXT_KEY)?;
    let mut properties = map_to_vec(table.parameters.as_ref());
    properties.retain(|(key, _)| !is_view_context_property(key));

    Ok(TableStatus {
        catalog: Some(catalog.to_string()),
        database: database.clone().into(),
        name,
        kind: TableKind::View {
            resolution_context: decode_view_context(catalog, context.as_deref())?,
            definition,
            columns: columns_from_hms(table.sd.as_ref(), None)?,
            comment: extract_property(table.parameters.as_ref(), COMMENT_KEY),
            properties,
        },
        catalog_metadata: vec![],
    })
}

pub(crate) fn build_database(
    namespace: &Namespace,
    options: CreateDatabaseOptions,
) -> CatalogResult<Database> {
    let CreateDatabaseOptions {
        comment,
        location,
        if_not_exists: _,
        properties,
    } = options;

    let parameters = vec_to_map(properties);

    Ok(Database {
        name: Some(validate_namespace(namespace)?),
        description: comment,
        location_uri: location,
        parameters,
        owner_name: Some(DEFAULT_OWNER.into()),
        owner_type: Some(PrincipalType::USER),
        ..Default::default()
    })
}

pub(crate) fn build_generic_table(
    database_name: &str,
    table_name: &str,
    columns: Vec<CreateTableColumnOptions>,
    partition_columns: Vec<String>,
    location: Option<String>,
    format: GenericDataSourceFormat<'_>,
    comment: Option<String>,
    properties: Vec<(String, String)>,
) -> CatalogResult<Table> {
    reject_spark_properties(&properties)?;
    let (regular_columns, partition_keys) = build_columns(columns, &partition_columns)?;
    let mut parameters = vec_to_map(properties);
    insert_comment(&mut parameters, comment);
    let table_parameters = parameters.get_or_insert_with(HashMap::new);
    if let Some(provider) = spark_datasource_provider(format.logical_format) {
        table_parameters.insert(String::from(SPARK_DATASOURCE_PROVIDER_KEY), provider);
    } else if format
        .logical_format
        .eq_ignore_ascii_case(ICEBERG_TABLE_TYPE_VALUE)
    {
        table_parameters.insert(
            String::from(ICEBERG_TABLE_TYPE_KEY),
            String::from(ICEBERG_TABLE_TYPE_VALUE),
        );
    }

    table_parameters.insert(String::from(EXTERNAL_KEY), String::from(EXTERNAL_TRUE));
    let serde_parameters = if is_spark_datasource_format(format.logical_format) {
        location.as_ref().map(|location| {
            let mut parameters = HashMap::new();
            parameters.insert(String::from(SPARK_DATASOURCE_PATH_KEY), location.clone());
            parameters
        })
    } else {
        None
    };

    Ok(Table {
        db_name: Some(database_name.to_string()),
        table_name: Some(table_name.to_string()),
        owner: Some(DEFAULT_OWNER.into()),
        create_time: Some(current_time_secs()?),
        last_access_time: Some(current_time_secs()?),
        table_type: Some(EXTERNAL_TABLE_TYPE.into()),
        sd: Some(StorageDescriptor {
            cols: Some(regular_columns),
            location,
            input_format: Some(format.storage.input_format.into()),
            output_format: Some(format.storage.output_format.into()),
            serde_info: Some(SerDeInfo {
                serialization_lib: Some(format.storage.serde_library.into()),
                parameters: serde_parameters,
                ..Default::default()
            }),
            ..Default::default()
        }),
        partition_keys: if partition_keys.is_empty() {
            None
        } else {
            Some(partition_keys)
        },
        parameters,
        ..Default::default()
    })
}

/// Injects Spark-compatible metadata properties into an HMS table definition.
/// Spark writes datasource tables using `spark.sql.sources.*` properties and
/// expects them on read to recover provider and full schema information.
pub(crate) fn inject_spark_metadata(
    table: &mut Table,
    columns: &[CreateTableColumnOptions],
    partition_columns: &[String],
    format: &str,
) -> CatalogResult<()> {
    let parameters = table.parameters.get_or_insert_with(HashMap::new);

    let fields: Vec<_> = columns
        .iter()
        .map(|col| {
            let mut metadata = col
                .metadata
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect::<std::collections::HashMap<_, _>>();
            if let Some(expr) = &col.generated_always_as {
                metadata.extend(
                    ColumnFeaturesBuilder::new()
                        .with_generation_expression(expr.clone())
                        .build(),
                );
            }
            if let Some(expr) = &col.default {
                metadata.extend(
                    ColumnFeaturesBuilder::new()
                        .with_current_default(expr.clone())
                        .build(),
                );
            }
            if let Some(comment) = &col.comment {
                metadata.insert("comment".to_string(), comment.clone());
            }
            Field::new(&col.name, col.data_type.clone(), col.nullable).with_metadata(metadata)
        })
        .collect();
    let schema_value = spark_struct_json_from_fields(&fields)?;
    let schema_json = serde_json::to_string(&schema_value).map_err(|e| {
        CatalogError::External(format!("Failed to serialize Spark schema JSON: {e}"))
    })?;
    write_large_table_prop(parameters, SPARK_SCHEMA_KEY, &schema_json);

    if !partition_columns.is_empty() {
        parameters.insert(
            String::from("spark.sql.sources.schema.numPartCols"),
            partition_columns.len().to_string(),
        );
        for (i, col) in partition_columns.iter().enumerate() {
            parameters.insert(format!("spark.sql.sources.schema.partCol.{i}"), col.clone());
        }
    }

    if let Some(provider) = spark_datasource_provider(format) {
        parameters.insert(String::from(SPARK_DATASOURCE_PROVIDER_KEY), provider);
    }

    parameters.insert(
        String::from("spark.sql.create.version"),
        format!("sail-{}", env!("CARGO_PKG_VERSION")),
    );

    Ok(())
}

pub(crate) fn alter_spark_column_default(
    table: &mut Table,
    column_path: &[String],
    default: Option<String>,
) -> CatalogResult<()> {
    alter_spark_schema_field(table, column_path, |field| {
        let metadata = field
            .as_object_mut()
            .ok_or_else(|| {
                CatalogError::External("Spark schema field must be an object".to_string())
            })?
            .entry("metadata")
            .or_insert_with(|| serde_json::Value::Object(serde_json::Map::new()))
            .as_object_mut()
            .ok_or_else(|| {
                CatalogError::External("Spark schema field metadata must be an object".to_string())
            })?;
        let key = ColumnFeatureKey::CurrentDefault.as_str();
        match default {
            Some(default) => {
                metadata.insert(key.to_string(), serde_json::Value::String(default));
            }
            None => {
                metadata.remove(key);
            }
        }
        Ok(())
    })
}

pub(crate) fn is_spark_delta_placeholder_columns(columns: &[FieldSchema]) -> bool {
    matches!(
        columns,
        [column]
            if column.name.as_deref() == Some("col")
                && column.r#type.as_deref() == Some("array<string>")
                && column
                    .comment
                    .as_deref()
                    .is_some_and(|c| c.eq_ignore_ascii_case("from deserializer"))
    )
}

pub(crate) fn alter_spark_column_type(
    table: &mut Table,
    column_path: &[String],
    data_type: &DataType,
    case_sensitive: bool,
) -> CatalogResult<()> {
    let Some((column_name, nested_path)) = column_path.split_first() else {
        return Err(CatalogError::InvalidArgument(
            "ALTER COLUMN TYPE requires a column name".to_string(),
        ));
    };
    let Some(schema) = read_large_table_prop(table.parameters.as_ref(), SPARK_SCHEMA_KEY)? else {
        return Ok(());
    };
    let target_schema =
        spark_struct_json_from_fields(&[Field::new("column", data_type.clone(), true)])?;
    let target_type_json = target_schema["fields"][0]["type"].clone();
    // Edit the stored schema JSON surgically instead of rebuilding it, so
    // that the metadata of all other columns (including keys written by
    // foreign engines, such as `EXISTS_DEFAULT`) is preserved verbatim.
    let mut schema_value: serde_json::Value = serde_json::from_str(&schema)
        .map_err(|e| CatalogError::External(format!("Failed to parse Spark schema JSON: {e}")))?;
    let fields = schema_value
        .get_mut("fields")
        .and_then(serde_json::Value::as_array_mut)
        .ok_or_else(|| CatalogError::External("Spark schema JSON is missing fields".to_string()))?;
    let is_delta = is_delta_table_parameters(table.parameters.as_ref());
    let field_index = find_spark_json_field_index(fields, column_name, case_sensitive);
    let Some(field) = field_index.map(|i| &mut fields[i]) else {
        // Delta may omit its schema from HMS; its transaction log owns these columns.
        if is_delta {
            return Ok(());
        }
        return Err(CatalogError::InvalidArgument(format!(
            "Column '{column_name}' does not exist"
        )));
    };
    let field_type = field.get_mut("type").ok_or_else(|| {
        CatalogError::External(format!(
            "Spark schema field '{column_name}' is missing type"
        ))
    })?;
    if let Err(err) =
        alter_spark_schema_type_json(field_type, nested_path, target_type_json, case_sensitive)
    {
        if is_delta && matches!(err, CatalogError::InvalidArgument(_)) {
            // Delta's transaction log is authoritative; external clients may evolve nested
            // fields without updating HMS `spark.sql.sources.schema`.
            return Ok(());
        }
        return Err(err);
    }
    let schema_json = serde_json::to_string(&schema_value).map_err(|e| {
        CatalogError::External(format!("Failed to serialize Spark schema JSON: {e}"))
    })?;
    let parameters = table.parameters.get_or_insert_with(HashMap::new);
    write_large_table_prop(parameters, SPARK_SCHEMA_KEY, &schema_json);
    Ok(())
}

fn find_spark_json_field_index(
    fields: &[serde_json::Value],
    target: &str,
    case_sensitive: bool,
) -> Option<usize> {
    resolve_storage_column_index(
        fields.iter().map(|field| {
            field
                .get("name")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default()
        }),
        target,
        case_sensitive,
    )
}

fn alter_spark_schema_type_json(
    type_value: &mut serde_json::Value,
    path: &[String],
    target_type: serde_json::Value,
    case_sensitive: bool,
) -> CatalogResult<()> {
    let Some((segment, rest)) = path.split_first() else {
        *type_value = target_type;
        return Ok(());
    };
    let type_name = type_value
        .get("type")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| {
            CatalogError::InvalidArgument(format!(
                "Cannot resolve ALTER COLUMN TYPE path segment '{segment}' through primitive type"
            ))
        })?;
    match type_name {
        "struct" => {
            let fields = type_value
                .get_mut("fields")
                .and_then(serde_json::Value::as_array_mut)
                .ok_or_else(|| {
                    CatalogError::External("Spark struct type is missing fields".to_string())
                })?;
            let Some(index) = find_spark_json_field_index(fields, segment, case_sensitive) else {
                return Err(CatalogError::InvalidArgument(format!(
                    "Column path segment '{segment}' does not exist"
                )));
            };
            let field_type = fields[index].get_mut("type").ok_or_else(|| {
                CatalogError::External(format!("Spark schema field '{segment}' is missing type"))
            })?;
            alter_spark_schema_type_json(field_type, rest, target_type, case_sensitive)
        }
        "array" if segment == "element" => {
            let element_type = type_value.get_mut("elementType").ok_or_else(|| {
                CatalogError::External("Spark array type is missing elementType".to_string())
            })?;
            alter_spark_schema_type_json(element_type, rest, target_type, case_sensitive)
        }
        "map" if segment == "key" => {
            let key_type = type_value.get_mut("keyType").ok_or_else(|| {
                CatalogError::External("Spark map type is missing keyType".to_string())
            })?;
            alter_spark_schema_type_json(key_type, rest, target_type, case_sensitive)
        }
        "map" if segment == "value" => {
            let value_type = type_value.get_mut("valueType").ok_or_else(|| {
                CatalogError::External("Spark map type is missing valueType".to_string())
            })?;
            alter_spark_schema_type_json(value_type, rest, target_type, case_sensitive)
        }
        "array" => Err(CatalogError::InvalidArgument(format!(
            "expected 'element' for array column path, found '{segment}'"
        ))),
        "map" => Err(CatalogError::InvalidArgument(format!(
            "expected 'key' or 'value' for map column path, found '{segment}'"
        ))),
        other => Err(CatalogError::InvalidArgument(format!(
            "Cannot resolve ALTER COLUMN TYPE path segment '{segment}' through {other}"
        ))),
    }
}

fn alter_spark_schema_field(
    table: &mut Table,
    column_path: &[String],
    update: impl FnOnce(&mut serde_json::Value) -> CatalogResult<()>,
) -> CatalogResult<()> {
    let [column_name] = column_path else {
        return Err(CatalogError::NotSupported(
            "Hive Metastore catalog does not support altering nested columns".to_string(),
        ));
    };
    let Some(schema) = read_large_table_prop(table.parameters.as_ref(), SPARK_SCHEMA_KEY)? else {
        return Ok(());
    };
    // Edit the stored schema JSON surgically instead of rebuilding it, so
    // that the metadata of all other columns (including keys written by
    // foreign engines, such as `EXISTS_DEFAULT`) is preserved verbatim.
    let mut schema_value: serde_json::Value = serde_json::from_str(&schema)
        .map_err(|e| CatalogError::External(format!("Failed to parse Spark schema JSON: {e}")))?;
    let fields = schema_value
        .get_mut("fields")
        .and_then(serde_json::Value::as_array_mut)
        .ok_or_else(|| CatalogError::External("Spark schema JSON is missing fields".to_string()))?;
    let Some(field) = fields.iter_mut().find(|field| {
        field
            .get("name")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|name| name.eq_ignore_ascii_case(column_name))
    }) else {
        // Delta may omit its schema from HMS; its transaction log owns these columns.
        if table_provider_format(table.parameters.as_ref()).as_deref() == Some("delta") {
            return Ok(());
        }
        return Err(CatalogError::InvalidArgument(format!(
            "Column '{column_name}' does not exist"
        )));
    };
    update(field)?;
    let schema_json = serde_json::to_string(&schema_value).map_err(|e| {
        CatalogError::External(format!("Failed to serialize Spark schema JSON: {e}"))
    })?;
    let parameters = table.parameters.get_or_insert_with(HashMap::new);
    write_large_table_prop(parameters, SPARK_SCHEMA_KEY, &schema_json);
    Ok(())
}

/// Writes a potentially large table property, replacing any existing plain
/// or chunked values for the key. Removing stale keys matters for
/// correctness since `read_large_table_prop` prefers the plain key, which
/// would otherwise shadow rewritten chunks.
fn write_large_table_prop(parameters: &mut HashMap<String, String>, key: &str, value: &str) {
    let num_parts_prefix = format!("{key}.numParts");
    let part_prefix = format!("{key}.part.");
    parameters.retain(|k, _| {
        let k = k.as_str();
        k != key && !k.starts_with(&num_parts_prefix) && !k.starts_with(&part_prefix)
    });
    for (k, v) in split_large_table_prop(key, value, 4000) {
        parameters.insert(k, v);
    }
}

pub(crate) fn build_view(
    catalog: &str,
    database_name: &str,
    view_name: &str,
    options: CreateViewOptions,
) -> CatalogResult<Table> {
    let CreateViewOptions {
        resolution_context,
        columns,
        definition,
        if_not_exists: _,
        replace: _,
        comment,
        properties,
    } = options;

    if properties
        .iter()
        .any(|(key, _)| is_view_context_property(key))
    {
        return Err(CatalogError::InvalidArgument(format!(
            "Reserved view property: {VIEW_CONTEXT_KEY}"
        )));
    }
    let mut parameters = vec_to_map(properties);
    if let Some(context) = encode_view_context(catalog, resolution_context)? {
        write_large_table_prop(
            parameters.get_or_insert_with(HashMap::new),
            VIEW_CONTEXT_KEY,
            &context,
        );
    }
    insert_comment(&mut parameters, comment);

    Ok(Table {
        db_name: Some(database_name.to_string()),
        table_name: Some(view_name.to_string()),
        owner: Some(DEFAULT_OWNER.into()),
        create_time: Some(current_time_secs()?),
        last_access_time: Some(current_time_secs()?),
        table_type: Some(VIRTUAL_VIEW_TYPE.into()),
        view_original_text: Some(definition.clone()),
        view_expanded_text: Some(definition),
        sd: Some(StorageDescriptor {
            cols: Some(
                columns
                    .into_iter()
                    .map(view_column_to_field_schema)
                    .collect::<CatalogResult<Vec<_>>>()?,
            ),
            input_format: Some("org.apache.hadoop.mapred.TextInputFormat".into()),
            output_format: Some(
                "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat".into(),
            ),
            serde_info: Some(SerDeInfo {
                name: Some(format!("{database_name}.{view_name}")),
                serialization_lib: Some(
                    "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe".into(),
                ),
                ..Default::default()
            }),
            ..Default::default()
        }),
        parameters,
        ..Default::default()
    })
}

pub(crate) fn is_view_table(table: &Table) -> bool {
    table.table_type.as_deref() == Some(VIRTUAL_VIEW_TYPE)
}

pub(crate) fn extract_property(
    parameters: Option<&HashMap<String, String>>,
    key: &str,
) -> Option<String> {
    parameters.and_then(|props| props.get(key).map(ToString::to_string))
}

fn is_spark_datasource_format(logical_format: &str) -> bool {
    spark_datasource_provider(logical_format).is_some()
}

// Generic formats use Spark's datasource representation unless the catalog
// contract explicitly selects Hive SerDe or Iceberg metadata. This decision is
// independent of Sail's current execution support for the provider.
fn spark_datasource_provider(logical_format: &str) -> Option<String> {
    let provider = logical_format.trim().to_ascii_lowercase();
    match provider.as_str() {
        "textfile" | ICEBERG_TABLE_TYPE_VALUE => None,
        _ => Some(provider),
    }
}

pub(crate) fn table_location(table: &Table) -> Option<String> {
    let storage = table.sd.as_ref()?;
    if extract_property(table.parameters.as_ref(), SPARK_DATASOURCE_PROVIDER_KEY).is_some() {
        return storage
            .serde_info
            .as_ref()
            .and_then(|serde| {
                get_case_insensitive(serde.parameters.as_ref(), SPARK_DATASOURCE_PATH_KEY)
            })
            .map(ToString::to_string);
    }
    storage.location.as_ref().map(ToString::to_string)
}

fn table_provider_format(parameters: Option<&HashMap<String, String>>) -> Option<String> {
    let provider = extract_property(parameters, SPARK_DATASOURCE_PROVIDER_KEY)?;
    let provider = provider.trim().to_ascii_lowercase();
    match provider.as_str() {
        "" => Some("unknown".to_string()),
        _ => Some(provider),
    }
}

fn get_case_insensitive<'a>(
    parameters: Option<&'a HashMap<String, String>>,
    key: &str,
) -> Option<&'a str> {
    parameters?
        .iter()
        .find(|(candidate, _)| candidate.as_str().eq_ignore_ascii_case(key))
        .map(|(_, value)| value.as_str())
}

pub(crate) fn is_delta_table_parameters(parameters: Option<&HashMap<String, String>>) -> bool {
    !is_iceberg_table_parameters(parameters)
        && table_provider_format(parameters).as_deref() == Some("delta")
}

pub(crate) fn is_iceberg_table_parameters(parameters: Option<&HashMap<String, String>>) -> bool {
    parameters.is_some_and(|properties| {
        properties
            .iter()
            .any(|(key, value)| is_iceberg_table_marker(key.as_str().trim(), value.as_str().trim()))
    })
}

pub(crate) fn reject_spark_properties(properties: &[(String, String)]) -> CatalogResult<()> {
    let invalid_keys: Vec<&str> = properties
        .iter()
        .filter(|(key, _)| is_reserved_spark_property_key(key))
        .map(|(key, _)| key.as_str())
        .collect();
    if !invalid_keys.is_empty() {
        return Err(CatalogError::InvalidArgument(format!(
            "Table properties may not contain Spark-internal keys: {}",
            invalid_keys.join(", ")
        )));
    }
    Ok(())
}

pub(crate) fn reject_spark_property_keys(keys: &[String]) -> CatalogResult<()> {
    let invalid_keys: Vec<&str> = keys
        .iter()
        .filter(|key| is_reserved_spark_property_key(key))
        .map(|key| key.as_str())
        .collect();
    if !invalid_keys.is_empty() {
        return Err(CatalogError::InvalidArgument(format!(
            "Table properties may not contain Spark-internal keys: {}",
            invalid_keys.join(", ")
        )));
    }
    Ok(())
}

fn is_reserved_spark_property_key(key: &str) -> bool {
    key.starts_with("spark.sql.") || key == EXTERNAL_KEY
}

fn filter_spark_properties(values: Vec<(String, String)>) -> Vec<(String, String)> {
    values
        .into_iter()
        .filter(|(key, _)| !key.starts_with("spark.sql."))
        .filter(|(key, _)| key != EXTERNAL_KEY)
        .collect()
}

fn split_large_table_prop(key: &str, value: &str, threshold: usize) -> Vec<(String, String)> {
    if value.chars().count() <= threshold {
        return vec![(key.to_string(), value.to_string())];
    }
    let mut parts: Vec<String> = Vec::new();
    let mut current = String::new();
    let mut char_count = 0;
    for c in value.chars() {
        if char_count >= threshold {
            parts.push(current);
            current = String::new();
            char_count = 0;
        }
        current.push(c);
        char_count += 1;
    }
    if !current.is_empty() {
        parts.push(current);
    }
    let mut output = Vec::with_capacity(parts.len() + 1);
    output.push((format!("{key}.numParts"), parts.len().to_string()));
    output.extend(
        parts
            .into_iter()
            .enumerate()
            .map(|(index, part)| (format!("{key}.part.{index}"), part)),
    );
    output
}

pub(crate) fn read_large_table_prop(
    parameters: Option<&HashMap<String, String>>,
    key: &str,
) -> CatalogResult<Option<String>> {
    let Some(parameters) = parameters else {
        return Ok(None);
    };
    if let Some(value) = parameters.get(key) {
        return Ok(Some(value.to_string()));
    }
    let num_parts_key = format!("{key}.numParts");
    let Some(num_parts) = parameters.get(num_parts_key.as_str()) else {
        return Ok(None);
    };
    let num_parts: usize = num_parts.parse().map_err(|_| {
        CatalogError::External(format!(
            "Invalid split property part count for {key}: {num_parts}"
        ))
    })?;
    if num_parts == 0 {
        return Err(CatalogError::External(format!(
            "Invalid split property part count for {key}: {num_parts}"
        )));
    }

    let estimated: usize = (0..num_parts)
        .filter_map(|index| parameters.get(format!("{key}.part.{index}").as_str()))
        .map(|part| part.len())
        .sum();
    let mut output = String::with_capacity(estimated);
    for index in 0..num_parts {
        let part_key = format!("{key}.part.{index}");
        let part = parameters.get(part_key.as_str()).ok_or_else(|| {
            CatalogError::External(format!("Missing split property part {part_key}"))
        })?;
        output.push_str(part);
    }
    Ok(Some(output))
}

fn columns_from_spark_properties(
    parameters: Option<&HashMap<String, String>>,
) -> CatalogResult<Option<Vec<TableColumnStatus>>> {
    let Some(schema) = read_large_table_prop(parameters, SPARK_SCHEMA_KEY)? else {
        return Ok(None);
    };
    let columns = spark_struct_json_to_fields(&schema)?
        .into_iter()
        .map(|field| {
            let features = ColumnFeatures::from_field(&field);
            TableColumnStatus {
                metadata: field
                    .metadata()
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
                name: field.name().to_string(),
                data_type: field.data_type().clone(),
                nullable: field.is_nullable(),
                comment: field.metadata().get(COMMENT_KEY).cloned(),
                default: features.current_default(),
                generated_always_as: features.generation_expression(),
                identity: features.identity(),
                is_partition: false,
                is_bucket: false,
                is_cluster: false,
            }
        })
        .collect();
    Ok(Some(columns))
}

fn reorder_spark_columns(
    columns: Vec<TableColumnStatus>,
    partition_columns: &[String],
) -> CatalogResult<Vec<TableColumnStatus>> {
    if partition_columns.is_empty() {
        return Ok(columns);
    }

    let mut seen = HashSet::new();
    for col in &columns {
        if !seen.insert(col.name.to_ascii_lowercase()) {
            return Err(CatalogError::External(format!(
                "Duplicate column name in Spark schema: {}",
                col.name
            )));
        }
    }

    let mut lookup = build_partition_lookup(partition_columns);
    let mut regular = Vec::new();
    let mut partition = Vec::new();
    for mut col in columns {
        if lookup.remove(&col.name.to_ascii_lowercase()).is_some() {
            col.is_partition = true;
            partition.push(col);
        } else {
            regular.push(col);
        }
    }
    check_unmatched_partitions(lookup, |missing| {
        CatalogError::External(format!(
            "Partition columns missing in Spark schema metadata: {missing}"
        ))
    })?;
    Ok(regular.into_iter().chain(partition).collect())
}

/// Resolve a non-Iceberg table's logical format from its HMS metadata.
///
/// The domain model, in priority order:
///
/// 1. A Spark datasource provider is preserved after trimming and normalizing
///    case.
/// 2. Only tables without a datasource marker are classified from their Hive
///    SerDe/InputFormat/OutputFormat metadata.
/// 3. If neither is present or detectable, the format is `unknown`.
pub(crate) fn resolve_data_source_format(
    parameters: Option<&HashMap<String, String>>,
    storage: Option<&StorageDescriptor>,
) -> String {
    if let Some(format) = table_provider_format(parameters) {
        return format;
    }
    let detected = HiveDetectedFormat::detect(
        storage
            .and_then(|sd| sd.serde_info.as_ref())
            .and_then(|serde| serde.serialization_lib.as_deref()),
        storage.and_then(|sd| sd.input_format.as_deref()),
        storage.and_then(|sd| sd.output_format.as_deref()),
    );
    if detected != HiveDetectedFormat::Unknown {
        return detected.as_str().to_string();
    }
    "unknown".to_string()
}

fn insert_comment(parameters: &mut Option<HashMap<String, String>>, comment: Option<String>) {
    if let Some(comment) = comment {
        parameters
            .get_or_insert_with(HashMap::new)
            .insert(String::from(COMMENT_KEY), comment);
    }
}

fn build_partition_lookup(partition_columns: &[String]) -> HashMap<String, String> {
    partition_columns
        .iter()
        .map(|name| (name.to_ascii_lowercase(), name.clone()))
        .collect()
}

fn check_unmatched_partitions(
    lookup: HashMap<String, String>,
    make_error: impl FnOnce(String) -> CatalogError,
) -> CatalogResult<()> {
    if lookup.is_empty() {
        return Ok(());
    }
    let mut missing: Vec<_> = lookup.into_values().collect();
    missing.sort();
    Err(make_error(missing.join(", ")))
}

pub(crate) fn vec_to_map(values: Vec<(String, String)>) -> Option<HashMap<String, String>> {
    if values.is_empty() {
        None
    } else {
        Some(values.into_iter().collect())
    }
}

pub(crate) fn map_to_vec(values: Option<&HashMap<String, String>>) -> Vec<(String, String)> {
    let mut values: Vec<_> = values
        .into_iter()
        .flat_map(|map| {
            map.iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
        })
        .collect();
    values.sort();
    values
}

pub(crate) fn build_columns(
    columns: Vec<CreateTableColumnOptions>,
    partition_columns: &[String],
) -> CatalogResult<(Vec<FieldSchema>, Vec<FieldSchema>)> {
    let mut lookup = build_partition_lookup(partition_columns);
    let mut regular = Vec::new();
    let mut partition = Vec::new();
    for column in columns {
        let schema = column_to_field_schema(column)?;
        let name = schema.name.as_deref().unwrap_or_default();
        if lookup.remove(&name.to_ascii_lowercase()).is_some() {
            partition.push(schema);
        } else {
            regular.push(schema);
        }
    }
    check_unmatched_partitions(lookup, |missing| {
        CatalogError::InvalidArgument(format!(
            "Partition columns not found in table schema: {missing}"
        ))
    })?;
    Ok((regular, partition))
}

fn columns_from_hms(
    storage: Option<&StorageDescriptor>,
    partition_keys: Option<&Vec<FieldSchema>>,
) -> CatalogResult<Vec<TableColumnStatus>> {
    let regular = storage
        .and_then(|sd| sd.cols.as_ref())
        .into_iter()
        .flatten()
        .map(|field| field_schema_to_status(field, false))
        .collect::<CatalogResult<Vec<_>>>()?;

    let partition = partition_keys
        .into_iter()
        .flatten()
        .map(|field| field_schema_to_status(field, true))
        .collect::<CatalogResult<Vec<_>>>()?;

    Ok(regular.into_iter().chain(partition).collect())
}

fn columns_from_hms_delta(
    storage: Option<&StorageDescriptor>,
    partition_keys: Option<&Vec<FieldSchema>>,
) -> CatalogResult<Vec<TableColumnStatus>> {
    let mut columns = storage
        .and_then(|sd| sd.cols.as_ref())
        .into_iter()
        .flatten()
        .map(|field| field_schema_to_status(field, false))
        .collect::<CatalogResult<Vec<_>>>()?;
    let mut seen: HashSet<String> = columns
        .iter()
        .map(|col| col.name.to_ascii_lowercase())
        .collect();
    for field in partition_keys.into_iter().flatten() {
        let col = field_schema_to_status(field, false)?;
        if seen.insert(col.name.to_ascii_lowercase()) {
            columns.push(col);
        }
    }
    Ok(columns)
}

fn field_schema_to_status(
    field: &FieldSchema,
    is_partition: bool,
) -> CatalogResult<TableColumnStatus> {
    let name = field
        .name
        .as_ref()
        .ok_or_else(|| CatalogError::External("Field schema is missing a name".to_string()))?;
    let data_type = hive_type_to_arrow(field.r#type.as_deref().unwrap_or("string"))?;
    Ok(TableColumnStatus {
        metadata: Default::default(),
        name: name.to_string(),
        data_type,
        nullable: true,
        comment: field.comment.as_ref().map(ToString::to_string),
        default: None,
        generated_always_as: None,
        identity: None,
        is_partition,
        is_bucket: false,
        is_cluster: false,
    })
}

fn create_field_schema(
    name: String,
    data_type: &DataType,
    comment: Option<String>,
) -> CatalogResult<FieldSchema> {
    Ok(FieldSchema {
        name: Some(name),
        r#type: Some(arrow_to_hive_type(data_type)?),
        comment,
    })
}

fn column_to_field_schema(column: CreateTableColumnOptions) -> CatalogResult<FieldSchema> {
    create_field_schema(column.name, &column.data_type, column.comment)
}

fn view_column_to_field_schema(column: CreateViewColumnOptions) -> CatalogResult<FieldSchema> {
    create_field_schema(column.name, &column.data_type, column.comment)
}

fn current_time_secs() -> CatalogResult<i32> {
    // HMS Thrift uses i32 timestamps (same 2038 limitation as the HMS protocol itself).
    Utc::now().timestamp().try_into().map_err(|_| {
        CatalogError::Internal("Current time is out of range for HMS i32 timestamps".to_string())
    })
}

pub(crate) fn alter_columns(
    table: &mut Table,
    changes: &[sail_catalog::provider::ColumnChange<DataType>],
    case_sensitive: bool,
) -> CatalogResult<()> {
    let partition_names = table
        .partition_keys
        .as_deref()
        .map(field_names)
        .unwrap_or_default();
    let spark_schema = if is_iceberg_table_parameters(table.parameters.as_ref()) {
        None
    } else {
        read_large_table_prop(table.parameters.as_ref(), SPARK_SCHEMA_KEY)?
    };
    let fields = if let Some(schema) = spark_schema {
        spark_struct_json_to_fields(&schema)?
    } else {
        columns_from_hms(table.sd.as_ref(), table.partition_keys.as_ref())?
            .iter()
            .map(TableColumnStatus::field)
            .collect()
    };
    let schema = arrow::datatypes::Schema::new(fields);
    let updated =
        sail_common_datafusion::column_change::alter_schema(&schema, changes, case_sensitive)
            .map_err(|e| CatalogError::InvalidArgument(e.to_string()))?;
    let mut partition_names = partition_names;
    for change in changes {
        if let sail_catalog::provider::ColumnChange::Rename { path, name } = change
            && let [old] = path.as_slice()
        {
            for partition in &mut partition_names {
                if partition.eq_ignore_ascii_case(old) {
                    *partition = name.clone();
                }
            }
        }
    }
    replace_columns_with_partitions(table, &updated, partition_names)
}

pub(crate) fn replace_columns(
    table: &mut Table,
    schema: &arrow::datatypes::Schema,
) -> CatalogResult<()> {
    let partition_names = table
        .partition_keys
        .iter()
        .flatten()
        .map(|c| c.name.as_ref().map(ToString::to_string).unwrap_or_default())
        .collect();
    replace_columns_with_partitions(table, schema, partition_names)
}

fn replace_columns_with_partitions(
    table: &mut Table,
    updated: &arrow::datatypes::Schema,
    partition_names: Vec<String>,
) -> CatalogResult<()> {
    let mut columns = Vec::new();
    let mut partitions = Vec::new();
    for field in updated.fields() {
        let column = create_field_schema(
            field.name().clone(),
            field.data_type(),
            field.metadata().get("comment").cloned(),
        )?;
        if partition_names
            .iter()
            .any(|name| name.eq_ignore_ascii_case(field.name()))
        {
            partitions.push(column);
        } else {
            columns.push(column);
        }
    }
    let storage = table
        .sd
        .as_mut()
        .ok_or_else(|| CatalogError::InvalidArgument("Missing HMS storage descriptor".into()))?;
    storage.cols = Some(columns);
    table.partition_keys = Some(partitions);
    if is_iceberg_table_parameters(table.parameters.as_ref()) {
        // Native Iceberg clients maintain sd.cols, not Spark's datasource schema cache.
        if let Some(parameters) = table.parameters.as_mut() {
            let prefix = format!("{SPARK_SCHEMA_KEY}.");
            parameters.retain(|key, _| key != SPARK_SCHEMA_KEY && !key.starts_with(&prefix));
        }
        return Ok(());
    }
    let fields = updated
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect::<Vec<_>>();
    let value = spark_struct_json_from_fields(&fields)?;
    let json = serde_json::to_string(&value).map_err(|e| CatalogError::External(e.to_string()))?;
    let parameters = table.parameters.get_or_insert_with(HashMap::new);
    write_large_table_prop(parameters, SPARK_SCHEMA_KEY, &json);
    for (i, partition) in partition_names.iter().enumerate() {
        parameters.insert(
            format!("spark.sql.sources.schema.partCol.{i}"),
            partition.clone(),
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #![expect(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

    use std::collections::HashMap;

    use arrow::datatypes::{DataType, Field, Fields};
    use sail_catalog::hive_format::HiveStorageFormat;
    use sail_catalog::provider::{
        CreateTableColumnOptions, CreateViewColumnOptions, CreateViewOptions,
    };
    use sail_common_hms::hms::{FieldSchema, SerDeInfo, StorageDescriptor, Table};

    use super::{
        COMMENT_KEY, GenericDataSourceFormat, SPARK_DATASOURCE_PATH_KEY,
        SPARK_DATASOURCE_PROVIDER_KEY, SPARK_SCHEMA_KEY, VIRTUAL_VIEW_TYPE, build_generic_table,
        build_view, columns_from_spark_properties, database_to_status, inject_spark_metadata,
        is_view_table, map_to_vec, validate_namespace,
    };

    #[test]
    fn test_validate_namespace_rejects_nested_namespaces() {
        let namespace = sail_catalog::provider::Namespace::try_from(vec!["a", "b"]).unwrap();
        assert!(validate_namespace(&namespace).is_err());
    }

    #[test]
    fn test_database_to_status_reads_properties() {
        let database = sail_common_hms::hms::Database {
            name: Some("default".into()),
            description: Some("test".into()),
            parameters: Some([("k".into(), "v".into())].into_iter().collect()),
            ..Default::default()
        };

        let status = database_to_status("hms", &database).unwrap();
        assert_eq!(status.catalog, "hms");
        assert_eq!(status.database, vec!["default".to_string()]);
        assert_eq!(status.comment.as_deref(), Some("test"));
        assert_eq!(status.properties, vec![("k".to_string(), "v".to_string())]);
    }

    #[test]
    fn test_build_generic_table_marks_external_when_location_present() {
        let table = build_generic_table(
            "default",
            "items",
            vec![CreateTableColumnOptions {
                metadata: Default::default(),
                name: "id".to_string(),
                data_type: DataType::Int64,
                nullable: false,
                comment: None,
                default: None,
                generated_always_as: None,
                identity: None,
            }],
            vec![],
            Some("s3://warehouse/items".to_string()),
            GenericDataSourceFormat {
                logical_format: "parquet",
                storage: &HiveStorageFormat::parquet(),
            },
            Some("comment".to_string()),
            vec![],
        )
        .unwrap();

        assert_eq!(
            table.table_type.as_deref(),
            Some(super::EXTERNAL_TABLE_TYPE)
        );
        let properties = map_to_vec(table.parameters.as_ref());
        assert!(
            properties
                .iter()
                .any(|(k, v)| k == super::EXTERNAL_KEY && v == super::EXTERNAL_TRUE)
        );
        assert!(
            properties
                .iter()
                .any(|(k, v)| k == COMMENT_KEY && v == "comment")
        );
    }

    #[test]
    fn test_build_generic_table_writes_datasource_location_as_serde_path() {
        for (logical_format, storage) in [
            ("delta", HiveStorageFormat::parquet()),
            ("parquet", HiveStorageFormat::parquet()),
            ("csv", HiveStorageFormat::csv()),
            ("json", HiveStorageFormat::json()),
            ("avro", HiveStorageFormat::avro()),
            ("orc", HiveStorageFormat::orc()),
        ] {
            let table = build_generic_table(
                "default",
                "items",
                vec![CreateTableColumnOptions {
                    metadata: Default::default(),
                    name: "id".to_string(),
                    data_type: DataType::Int64,
                    nullable: false,
                    comment: None,
                    default: None,
                    generated_always_as: None,
                    identity: None,
                }],
                vec![],
                Some(format!("s3://warehouse/{logical_format}_items")),
                GenericDataSourceFormat {
                    logical_format,
                    storage: &storage,
                },
                None,
                vec![],
            )
            .unwrap();

            let table_parameters = map_to_vec(table.parameters.as_ref());
            assert!(table_parameters.iter().any(|(key, value)| {
                key == SPARK_DATASOURCE_PROVIDER_KEY && value == logical_format
            }));

            let serde_parameters = table
                .sd
                .as_ref()
                .and_then(|sd| sd.serde_info.as_ref())
                .and_then(|serde| serde.parameters.as_ref())
                .expect("datasource serde parameters");
            assert_eq!(
                serde_parameters
                    .get(SPARK_DATASOURCE_PATH_KEY)
                    .map(|value| value.as_str()),
                Some(format!("s3://warehouse/{logical_format}_items").as_str())
            );
            assert!(
                !table_parameters
                    .iter()
                    .any(|(key, _)| key == SPARK_DATASOURCE_PATH_KEY)
            );
        }
    }

    #[test]
    fn test_build_generic_table_textfile_does_not_write_datasource_serde_path() {
        let table = build_generic_table(
            "default",
            "items",
            vec![CreateTableColumnOptions {
                metadata: Default::default(),
                name: "id".to_string(),
                data_type: DataType::Int64,
                nullable: false,
                comment: None,
                default: None,
                generated_always_as: None,
                identity: None,
            }],
            vec![],
            Some("s3://warehouse/items".to_string()),
            GenericDataSourceFormat {
                logical_format: "textfile",
                storage: &HiveStorageFormat::textfile(),
            },
            None,
            vec![],
        )
        .unwrap();

        // Hive's native textfile format is read back via SerDe detection, so
        // build_generic_table must not register a Spark datasource provider.
        let table_parameters = map_to_vec(table.parameters.as_ref());
        assert!(
            !table_parameters
                .iter()
                .any(|(key, _)| key == SPARK_DATASOURCE_PROVIDER_KEY),
            "build_generic_table must not insert a datasource provider for textfile"
        );

        // The location must also not be mirrored into the SerDe parameters as a
        // datasource `path`.
        let serde_path = table
            .sd
            .as_ref()
            .and_then(|sd| sd.serde_info.as_ref())
            .and_then(|serde| serde.parameters.as_ref())
            .and_then(|params| {
                params
                    .get(SPARK_DATASOURCE_PATH_KEY)
                    .map(ToString::to_string)
            });
        assert!(
            serde_path.is_none(),
            "textfile must not write a datasource serde path, got {serde_path:?}"
        );

        // The requested location is still stored on the storage descriptor.
        assert_eq!(
            table.sd.as_ref().and_then(|sd| sd.location.as_deref()),
            Some("s3://warehouse/items")
        );
    }

    #[test]
    fn test_build_generic_table_rejects_missing_partition_columns() {
        let error = build_generic_table(
            "default",
            "items",
            vec![CreateTableColumnOptions {
                metadata: Default::default(),
                name: "id".to_string(),
                data_type: DataType::Int64,
                nullable: false,
                comment: None,
                default: None,
                generated_always_as: None,
                identity: None,
            }],
            vec!["missing_partition".to_string()],
            Some("s3://warehouse/items".to_string()),
            GenericDataSourceFormat {
                logical_format: "parquet",
                storage: &HiveStorageFormat::parquet(),
            },
            None,
            vec![],
        )
        .unwrap_err();

        assert!(matches!(
            error,
            sail_catalog::error::CatalogError::InvalidArgument(_)
        ));
        assert!(error.to_string().contains("missing_partition"));
    }

    #[test]
    fn test_table_to_status_reports_textfile_format() {
        let namespace = sail_catalog::provider::Namespace::try_from(vec!["default"]).unwrap();
        let table = build_generic_table(
            "default",
            "items",
            vec![CreateTableColumnOptions {
                metadata: Default::default(),
                name: "id".to_string(),
                data_type: DataType::Int64,
                nullable: false,
                comment: None,
                default: None,
                generated_always_as: None,
                identity: None,
            }],
            vec![],
            Some("s3://warehouse/items".to_string()),
            GenericDataSourceFormat {
                logical_format: "textfile",
                storage: &HiveStorageFormat::textfile(),
            },
            None,
            vec![],
        )
        .unwrap();

        let status = super::table_to_status("hms", &namespace, &table).unwrap();
        match status.kind {
            sail_common_datafusion::catalog::TableKind::Table { format, .. } => {
                assert_eq!(format, "textfile");
            }
            other => panic!("expected table, got {other:?}"),
        }
    }

    #[test]
    fn test_table_to_status_detects_jvm_iceberg_table_type_case_insensitive() {
        let namespace = sail_catalog::provider::Namespace::try_from(vec!["default"]).unwrap();
        let table = build_generic_table(
            "default",
            "items",
            vec![CreateTableColumnOptions {
                metadata: Default::default(),
                name: "id".to_string(),
                data_type: DataType::Int64,
                nullable: false,
                comment: None,
                default: None,
                generated_always_as: None,
                identity: None,
            }],
            vec![],
            Some("s3://warehouse/items".to_string()),
            GenericDataSourceFormat {
                logical_format: "parquet",
                storage: &HiveStorageFormat::parquet(),
            },
            None,
            vec![("table_type".to_string(), "ICEBERG".to_string())],
        )
        .unwrap();

        let status = super::table_to_status("hms", &namespace, &table).unwrap();
        match status.kind {
            sail_common_datafusion::catalog::TableKind::Table { format, .. } => {
                assert_eq!(format, "iceberg");
            }
            other => panic!("expected table, got {other:?}"),
        }
    }

    #[test]
    fn test_table_to_status_converts_partition_columns_to_identity_fields() {
        let namespace = sail_catalog::provider::Namespace::try_from(vec!["default"]).unwrap();
        let table = build_generic_table(
            "default",
            "items",
            vec![
                CreateTableColumnOptions {
                    metadata: Default::default(),
                    name: "id".to_string(),
                    data_type: DataType::Int64,
                    nullable: false,
                    comment: None,
                    default: None,
                    generated_always_as: None,
                    identity: None,
                },
                CreateTableColumnOptions {
                    metadata: Default::default(),
                    name: "day".to_string(),
                    data_type: DataType::Utf8,
                    nullable: false,
                    comment: None,
                    default: None,
                    generated_always_as: None,
                    identity: None,
                },
            ],
            vec!["day".to_string()],
            Some("s3://warehouse/items".to_string()),
            GenericDataSourceFormat {
                logical_format: "parquet",
                storage: &HiveStorageFormat::parquet(),
            },
            None,
            vec![],
        )
        .unwrap();

        let status = super::table_to_status("hms", &namespace, &table).unwrap();
        match status.kind {
            sail_common_datafusion::catalog::TableKind::Table { partition_by, .. } => {
                assert_eq!(
                    partition_by,
                    vec![sail_common_datafusion::catalog::CatalogPartitionField {
                        column: "day".to_string(),
                        transform: None,
                    }]
                );
            }
            other => panic!("expected table, got {other:?}"),
        }
    }

    #[test]
    fn test_inject_spark_metadata_writes_schema_and_partition_properties() {
        let mut table = build_generic_table(
            "default",
            "items",
            vec![
                CreateTableColumnOptions {
                    metadata: Default::default(),
                    name: "id".to_string(),
                    data_type: DataType::Int64,
                    nullable: false,
                    comment: None,
                    default: None,
                    generated_always_as: None,
                    identity: None,
                },
                CreateTableColumnOptions {
                    metadata: Default::default(),
                    name: "day".to_string(),
                    data_type: DataType::Utf8,
                    nullable: false,
                    comment: None,
                    default: None,
                    generated_always_as: None,
                    identity: None,
                },
            ],
            vec!["day".to_string()],
            Some("s3://warehouse/items".to_string()),
            GenericDataSourceFormat {
                logical_format: "parquet",
                storage: &HiveStorageFormat::parquet(),
            },
            None,
            vec![("owner".to_string(), "alice".to_string())],
        )
        .unwrap();

        inject_spark_metadata(
            &mut table,
            &[
                CreateTableColumnOptions {
                    metadata: Default::default(),
                    name: "id".to_string(),
                    data_type: DataType::Int64,
                    nullable: false,
                    comment: None,
                    default: None,
                    generated_always_as: None,
                    identity: None,
                },
                CreateTableColumnOptions {
                    metadata: Default::default(),
                    name: "day".to_string(),
                    data_type: DataType::Utf8,
                    nullable: false,
                    comment: None,
                    default: None,
                    generated_always_as: None,
                    identity: None,
                },
            ],
            &["day".to_string()],
            "parquet",
        )
        .unwrap();

        let props = map_to_vec(table.parameters.as_ref());
        assert!(props.iter().any(|(k, v)| k == "owner" && v == "alice"));
        assert!(props.iter().any(|(k, _)| k == SPARK_SCHEMA_KEY));
        assert!(
            props
                .iter()
                .any(|(k, v)| k == "spark.sql.sources.schema.partCol.0" && v == "day")
        );
        assert!(
            props
                .iter()
                .any(|(k, v)| k == "spark.sql.sources.provider" && v == "parquet")
        );
        assert!(props.iter().any(|(k, _)| k == "spark.sql.create.version"));
    }

    #[test]
    fn test_inject_spark_metadata_skips_datasource_provider_for_textfile() {
        let mut table = build_generic_table(
            "default",
            "items",
            vec![CreateTableColumnOptions {
                metadata: Default::default(),
                name: "id".to_string(),
                data_type: DataType::Int64,
                nullable: false,
                comment: None,
                default: None,
                generated_always_as: None,
                identity: None,
            }],
            vec![],
            Some("s3://warehouse/items".to_string()),
            GenericDataSourceFormat {
                logical_format: "textfile",
                storage: &HiveStorageFormat::textfile(),
            },
            None,
            vec![],
        )
        .unwrap();

        inject_spark_metadata(
            &mut table,
            &[CreateTableColumnOptions {
                metadata: Default::default(),
                name: "id".to_string(),
                data_type: DataType::Int64,
                nullable: false,
                comment: None,
                default: None,
                generated_always_as: None,
                identity: None,
            }],
            &[],
            "textfile",
        )
        .unwrap();

        let props = map_to_vec(table.parameters.as_ref());
        assert!(
            !props
                .iter()
                .any(|(k, _)| k == SPARK_DATASOURCE_PROVIDER_KEY),
            "textfile must not get a datasource provider key, got: {props:?}"
        );
        assert!(
            props.iter().any(|(k, _)| k == SPARK_SCHEMA_KEY),
            "Spark schema must still be written for textfile"
        );
    }

    #[test]
    fn test_spark_metadata_round_trips_column_features() {
        let columns = vec![
            CreateTableColumnOptions {
                metadata: Default::default(),
                name: "id".to_string(),
                data_type: DataType::Int64,
                nullable: false,
                comment: Some("pk".to_string()),
                default: Some("42".to_string()),
                generated_always_as: None,
                identity: None,
            },
            CreateTableColumnOptions {
                metadata: Default::default(),
                name: "text".to_string(),
                data_type: DataType::Utf8,
                nullable: true,
                comment: None,
                default: Some("'hello'".to_string()),
                generated_always_as: None,
                identity: None,
            },
            CreateTableColumnOptions {
                metadata: Default::default(),
                name: "gen".to_string(),
                data_type: DataType::Int64,
                nullable: true,
                comment: None,
                default: None,
                generated_always_as: Some("id + 1".to_string()),
                identity: None,
            },
        ];
        let mut table = build_generic_table(
            "default",
            "items",
            columns.clone(),
            vec![],
            Some("s3://warehouse/items".to_string()),
            GenericDataSourceFormat {
                logical_format: "parquet",
                storage: &HiveStorageFormat::parquet(),
            },
            None,
            vec![],
        )
        .unwrap();
        inject_spark_metadata(&mut table, &columns, &[], "parquet").unwrap();

        let columns = columns_from_spark_properties(table.parameters.as_ref())
            .unwrap()
            .expect("expected Spark schema metadata");
        assert_eq!(columns[0].name, "id");
        assert_eq!(columns[0].comment.as_deref(), Some("pk"));
        assert_eq!(columns[0].default.as_deref(), Some("42"));
        assert_eq!(columns[1].name, "text");
        assert_eq!(columns[1].default.as_deref(), Some("'hello'"));
        assert_eq!(columns[2].name, "gen");
        assert_eq!(columns[2].generated_always_as.as_deref(), Some("id + 1"));
    }

    #[test]
    fn test_columns_from_spark_properties_reads_foreign_spark_defaults() {
        // Spark serializes the full `StructField.metadata` object, so a table
        // created by Spark with column defaults carries `CURRENT_DEFAULT` (and
        // `EXISTS_DEFAULT`) in the schema JSON. The default may be SQL text
        // (`'hello'`) or a JSON-encoded string (`"hello"`), which is decoded.
        let schema_json = concat!(
            r#"{"type":"struct","fields":["#,
            r#"{"name":"a","type":"string","nullable":true,"#,
            r#""metadata":{"CURRENT_DEFAULT":"'hello'","EXISTS_DEFAULT":"'hello'"}},"#,
            r#"{"name":"b","type":"string","nullable":true,"#,
            r#""metadata":{"CURRENT_DEFAULT":"\"hello\""}}]}"#,
        );
        let parameters: HashMap<String, String> =
            [(String::from(SPARK_SCHEMA_KEY), schema_json.to_string())]
                .into_iter()
                .collect();

        let columns = columns_from_spark_properties(Some(&parameters))
            .unwrap()
            .expect("expected Spark schema metadata");
        assert_eq!(columns[0].name, "a");
        assert_eq!(columns[0].default.as_deref(), Some("'hello'"));
        assert_eq!(columns[1].name, "b");
        // The JSON-encoded string is decoded; the write path interprets the
        // bare word as a string literal value rather than a column reference.
        assert_eq!(columns[1].default.as_deref(), Some("hello"));
    }

    #[test]
    fn test_alter_spark_column_default_preserves_other_features() {
        let columns = vec![
            CreateTableColumnOptions {
                metadata: Default::default(),
                name: "id".to_string(),
                data_type: DataType::Int64,
                nullable: false,
                comment: Some("pk".to_string()),
                default: None,
                generated_always_as: None,
                identity: None,
            },
            CreateTableColumnOptions {
                metadata: Default::default(),
                name: "gen".to_string(),
                data_type: DataType::Int64,
                nullable: true,
                comment: None,
                default: None,
                generated_always_as: Some("id + 1".to_string()),
                identity: None,
            },
        ];
        let mut table = build_generic_table(
            "default",
            "items",
            columns.clone(),
            vec![],
            Some("s3://warehouse/items".to_string()),
            GenericDataSourceFormat {
                logical_format: "parquet",
                storage: &HiveStorageFormat::parquet(),
            },
            None,
            vec![],
        )
        .unwrap();
        inject_spark_metadata(&mut table, &columns, &[], "parquet").unwrap();

        super::alter_spark_column_default(&mut table, &["id".to_string()], Some("42".to_string()))
            .unwrap();

        let columns = columns_from_spark_properties(table.parameters.as_ref())
            .unwrap()
            .expect("expected Spark schema metadata");
        assert_eq!(columns[0].default.as_deref(), Some("42"));
        assert_eq!(columns[0].comment.as_deref(), Some("pk"));
        assert_eq!(columns[1].generated_always_as.as_deref(), Some("id + 1"));

        super::alter_spark_column_default(&mut table, &["id".to_string()], None).unwrap();
        let columns = columns_from_spark_properties(table.parameters.as_ref())
            .unwrap()
            .expect("expected Spark schema metadata");
        assert_eq!(columns[0].default, None);
        assert_eq!(columns[1].generated_always_as.as_deref(), Some("id + 1"));
    }

    #[test]
    fn test_alter_spark_column_default_preserves_foreign_metadata() {
        let schema_json = concat!(
            r#"{"type":"struct","fields":["#,
            r#"{"name":"a","type":"string","nullable":true,"#,
            r#""metadata":{"CURRENT_DEFAULT":"'old'","EXISTS_DEFAULT":"'old'"}},"#,
            r#"{"name":"b","type":"string","nullable":true,"#,
            r#""metadata":{"CURRENT_DEFAULT":"\"hello\"","EXISTS_DEFAULT":"\"hello\""}}]}"#,
        );
        let mut table = Table {
            parameters: Some(
                [(String::from(SPARK_SCHEMA_KEY), schema_json.to_string())]
                    .into_iter()
                    .collect(),
            ),
            ..Default::default()
        };

        super::alter_spark_column_default(
            &mut table,
            &["a".to_string()],
            Some("'new'".to_string()),
        )
        .unwrap();

        let schema = super::read_large_table_prop(table.parameters.as_ref(), SPARK_SCHEMA_KEY)
            .unwrap()
            .expect("expected Spark schema metadata");
        let value: serde_json::Value = serde_json::from_str(&schema).unwrap();
        let fields = value.get("fields").unwrap().as_array().unwrap();
        // The altered column gets the new default and keeps its existence
        // default.
        assert_eq!(
            fields[0].get("metadata").unwrap(),
            &serde_json::json!({"CURRENT_DEFAULT": "'new'", "EXISTS_DEFAULT": "'old'"})
        );
        // The other column's metadata is preserved verbatim, including the
        // JSON-encoded default representation.
        assert_eq!(
            fields[1].get("metadata").unwrap(),
            &serde_json::json!({"CURRENT_DEFAULT": "\"hello\"", "EXISTS_DEFAULT": "\"hello\""})
        );
    }

    #[test]
    fn test_table_to_status_uses_spark_schema_and_hides_internal_properties() {
        let namespace = sail_catalog::provider::Namespace::try_from(vec!["default"]).unwrap();
        let mut table = build_generic_table(
            "default",
            "items",
            vec![
                CreateTableColumnOptions {
                    metadata: Default::default(),
                    name: "id".to_string(),
                    data_type: DataType::Int64,
                    nullable: false,
                    comment: Some("pk".to_string()),
                    default: None,
                    generated_always_as: None,
                    identity: None,
                },
                CreateTableColumnOptions {
                    metadata: Default::default(),
                    name: "day".to_string(),
                    data_type: DataType::Utf8,
                    nullable: false,
                    comment: None,
                    default: None,
                    generated_always_as: None,
                    identity: None,
                },
            ],
            vec!["day".to_string()],
            Some("s3://warehouse/items".to_string()),
            GenericDataSourceFormat {
                logical_format: "parquet",
                storage: &HiveStorageFormat::parquet(),
            },
            Some("hello".to_string()),
            vec![("owner".to_string(), "alice".to_string())],
        )
        .unwrap();

        inject_spark_metadata(
            &mut table,
            &[
                CreateTableColumnOptions {
                    metadata: Default::default(),
                    name: "id".to_string(),
                    data_type: DataType::Int64,
                    nullable: false,
                    comment: Some("pk".to_string()),
                    default: None,
                    generated_always_as: None,
                    identity: None,
                },
                CreateTableColumnOptions {
                    metadata: Default::default(),
                    name: "day".to_string(),
                    data_type: DataType::Utf8,
                    nullable: false,
                    comment: None,
                    default: None,
                    generated_always_as: None,
                    identity: None,
                },
            ],
            &["day".to_string()],
            "parquet",
        )
        .unwrap();

        let status = super::table_to_status("hms", &namespace, &table).unwrap();
        match status.kind {
            sail_common_datafusion::catalog::TableKind::Table {
                format,
                columns,
                properties,
                ..
            } => {
                assert_eq!(format, "parquet");
                assert_eq!(columns.len(), 2);
                assert_eq!(columns[0].name, "id");
                assert_eq!(columns[1].name, "day");
                assert!(columns[1].is_partition);
                assert!(properties.iter().any(|(k, v)| k == "owner" && v == "alice"));
                assert!(!properties.iter().any(|(k, _)| k.starts_with("spark.sql.")));
            }
            other => panic!("expected table, got {other:?}"),
        }
    }

    #[test]
    fn test_table_to_status_reads_split_spark_schema_metadata() {
        let namespace = sail_catalog::provider::Namespace::try_from(vec!["default"]).unwrap();
        let fields = vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "payload",
                DataType::Struct(Fields::from(vec![Field::new(
                    "tags",
                    DataType::List(std::sync::Arc::new(Field::new_list_field(
                        DataType::Utf8,
                        true,
                    ))),
                    true,
                )])),
                true,
            ),
            Field::new("day", DataType::Utf8, false),
        ];
        let schema = serde_json::to_string(
            &crate::data_type::spark_struct_json_from_fields(&fields).unwrap(),
        )
        .unwrap();
        let split_at = schema.len() / 2;
        let mut parameters = HashMap::new();
        parameters.insert(
            String::from("spark.sql.sources.schema.numParts"),
            String::from("2"),
        );
        parameters.insert(
            String::from("spark.sql.sources.schema.part.0"),
            schema[..split_at].to_string(),
        );
        parameters.insert(
            String::from("spark.sql.sources.schema.part.1"),
            schema[split_at..].to_string(),
        );
        parameters.insert(
            String::from("spark.sql.sources.provider"),
            String::from("parquet"),
        );
        parameters.insert(
            String::from("spark.sql.sources.schema.numPartCols"),
            String::from("1"),
        );
        parameters.insert(
            String::from("spark.sql.sources.schema.partCol.0"),
            String::from("day"),
        );
        parameters.insert(
            String::from(super::EXTERNAL_KEY),
            String::from(super::EXTERNAL_TRUE),
        );
        parameters.insert(String::from("owner"), String::from("alice"));
        let table = Table {
            table_name: Some("items".into()),
            table_type: Some(super::EXTERNAL_TABLE_TYPE.into()),
            sd: Some(StorageDescriptor {
                location: Some("s3://warehouse/items".into()),
                cols: Some(vec![
                    FieldSchema {
                        name: Some("id".into()),
                        r#type: Some("bigint".into()),
                        ..Default::default()
                    },
                    FieldSchema {
                        name: Some("payload".into()),
                        r#type: Some("string".into()),
                        ..Default::default()
                    },
                ]),
                ..Default::default()
            }),
            partition_keys: Some(vec![FieldSchema {
                name: Some("day".into()),
                r#type: Some("string".into()),
                ..Default::default()
            }]),
            parameters: Some(parameters),
            ..Default::default()
        };

        let status = super::table_to_status("hms", &namespace, &table).unwrap();

        match status.kind {
            sail_common_datafusion::catalog::TableKind::Table {
                format,
                columns,
                properties,
                partition_by,
                ..
            } => {
                assert_eq!(format, "parquet");
                assert_eq!(
                    columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
                    ["id", "payload", "day"]
                );
                assert!(matches!(columns[1].data_type, DataType::Struct(_)));
                assert!(columns[2].is_partition);
                assert_eq!(partition_by[0].column, "day");
                assert_eq!(properties, vec![("owner".to_string(), "alice".to_string())]);
            }
            other => panic!("expected table, got {other:?}"),
        }
    }

    #[test]
    fn test_table_to_status_delta_ignores_legacy_partition_keys() {
        let namespace = sail_catalog::provider::Namespace::try_from(vec!["default"]).unwrap();
        let schema = serde_json::to_string(
            &crate::data_type::spark_struct_json_from_fields(&[
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Utf8, true),
            ])
            .unwrap(),
        )
        .unwrap();
        let table = Table {
            table_name: Some("legacy_delta".into()),
            table_type: Some(super::EXTERNAL_TABLE_TYPE.into()),
            sd: Some(StorageDescriptor {
                cols: Some(vec![
                    FieldSchema {
                        name: Some("a".into()),
                        r#type: Some("int".into()),
                        ..Default::default()
                    },
                    FieldSchema {
                        name: Some("b".into()),
                        r#type: Some("string".into()),
                        ..Default::default()
                    },
                ]),
                ..Default::default()
            }),
            partition_keys: Some(vec![FieldSchema {
                name: Some("p".into()),
                r#type: Some("string".into()),
                ..Default::default()
            }]),
            parameters: Some(HashMap::from_iter([
                (String::from(SPARK_SCHEMA_KEY), schema),
                (
                    String::from("spark.sql.sources.provider"),
                    String::from("delta"),
                ),
            ])),
            ..Default::default()
        };

        let status = super::table_to_status("hms", &namespace, &table).unwrap();
        match status.kind {
            sail_common_datafusion::catalog::TableKind::Table {
                format,
                columns,
                partition_by,
                ..
            } => {
                assert_eq!(format, "delta");
                assert_eq!(
                    columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
                    ["a", "b"]
                );
                assert!(columns.iter().all(|c| !c.is_partition));
                assert!(partition_by.is_empty());
            }
            other => panic!("expected table, got {other:?}"),
        }

        // Fallback when `spark.sql.sources.schema` is absent on a Delta table:
        // deduplicates overlapping `sd.cols` and legacy `partition_keys`.
        let fallback_table = Table {
            table_name: Some("legacy_delta_no_spark_schema".into()),
            table_type: Some(super::EXTERNAL_TABLE_TYPE.into()),
            sd: Some(StorageDescriptor {
                cols: Some(vec![
                    FieldSchema {
                        name: Some("a".into()),
                        r#type: Some("int".into()),
                        ..Default::default()
                    },
                    FieldSchema {
                        name: Some("p".into()),
                        r#type: Some("string".into()),
                        ..Default::default()
                    },
                ]),
                ..Default::default()
            }),
            partition_keys: Some(vec![
                FieldSchema {
                    name: Some("P".into()),
                    r#type: Some("string".into()),
                    ..Default::default()
                },
                FieldSchema {
                    name: Some("q".into()),
                    r#type: Some("int".into()),
                    ..Default::default()
                },
            ]),
            parameters: Some(HashMap::from_iter([(
                String::from("spark.sql.sources.provider"),
                String::from("delta"),
            )])),
            ..Default::default()
        };
        let fallback_status = super::table_to_status("hms", &namespace, &fallback_table).unwrap();
        match fallback_status.kind {
            sail_common_datafusion::catalog::TableKind::Table {
                format,
                columns,
                partition_by,
                ..
            } => {
                assert_eq!(format, "delta");
                assert_eq!(
                    columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
                    ["a", "p", "q"]
                );
                assert!(columns.iter().all(|c| !c.is_partition));
                assert!(partition_by.is_empty());
            }
            other => panic!("expected table, got {other:?}"),
        }
    }

    #[test]
    fn test_table_to_status_rejects_spark_schema_missing_partition_column() {
        let namespace = sail_catalog::provider::Namespace::try_from(vec!["default"]).unwrap();
        let schema = serde_json::to_string(
            &crate::data_type::spark_struct_json_from_fields(&[Field::new(
                "id",
                DataType::Int64,
                false,
            )])
            .unwrap(),
        )
        .unwrap();
        let table = Table {
            table_name: Some("items".into()),
            sd: Some(StorageDescriptor::default()),
            partition_keys: Some(vec![FieldSchema {
                name: Some("day".into()),
                r#type: Some("string".into()),
                ..Default::default()
            }]),
            parameters: Some(HashMap::from_iter([(
                String::from(SPARK_SCHEMA_KEY),
                schema,
            )])),
            ..Default::default()
        };

        let error = super::table_to_status("hms", &namespace, &table).unwrap_err();

        assert!(
            error
                .to_string()
                .contains("Partition columns missing in Spark schema metadata: day")
        );
    }

    #[test]
    fn test_table_to_status_uses_hms_partition_keys_when_spark_partition_metadata_disagrees() {
        let namespace = sail_catalog::provider::Namespace::try_from(vec!["default"]).unwrap();
        let schema = serde_json::to_string(
            &crate::data_type::spark_struct_json_from_fields(&[
                Field::new("id", DataType::Int64, false),
                Field::new("day", DataType::Utf8, false),
                Field::new("region", DataType::Utf8, false),
            ])
            .unwrap(),
        )
        .unwrap();
        let table = Table {
            table_name: Some("items".into()),
            table_type: Some(super::EXTERNAL_TABLE_TYPE.into()),
            sd: Some(StorageDescriptor::default()),
            partition_keys: Some(vec![FieldSchema {
                name: Some("day".into()),
                r#type: Some("string".into()),
                ..Default::default()
            }]),
            parameters: Some(HashMap::from_iter([
                (String::from(SPARK_SCHEMA_KEY), schema),
                (
                    String::from("spark.sql.sources.provider"),
                    String::from("parquet"),
                ),
                (
                    String::from("spark.sql.sources.schema.numPartCols"),
                    String::from("1"),
                ),
                (
                    String::from("spark.sql.sources.schema.partCol.0"),
                    String::from("region"),
                ),
            ])),
            ..Default::default()
        };

        let status = super::table_to_status("hms", &namespace, &table).unwrap();
        match status.kind {
            sail_common_datafusion::catalog::TableKind::Table {
                columns,
                partition_by,
                ..
            } => {
                assert_eq!(partition_by.len(), 1);
                assert_eq!(partition_by[0].column, "day");
                assert_eq!(
                    columns
                        .iter()
                        .map(|column| column.name.as_str())
                        .collect::<Vec<_>>(),
                    ["id", "region", "day"]
                );
                assert_eq!(
                    columns
                        .iter()
                        .filter(|column| column.is_partition)
                        .map(|column| column.name.as_str())
                        .collect::<Vec<_>>(),
                    ["day"]
                );
            }
            other => panic!("expected table, got {other:?}"),
        }
    }

    #[test]
    fn test_table_to_status_rejects_incomplete_split_spark_schema_metadata() {
        let namespace = sail_catalog::provider::Namespace::try_from(vec!["default"]).unwrap();
        let table = Table {
            table_name: Some("items".into()),
            sd: Some(StorageDescriptor::default()),
            parameters: Some(HashMap::from_iter([(
                String::from("spark.sql.sources.schema.numParts"),
                String::from("2"),
            )])),
            ..Default::default()
        };

        let error = super::table_to_status("hms", &namespace, &table).unwrap_err();

        assert!(
            error
                .to_string()
                .contains("Missing split property part spark.sql.sources.schema.part.0")
        );
    }

    #[test]
    fn test_table_to_status_falls_back_to_hms_columns_without_spark_schema() {
        let namespace = sail_catalog::provider::Namespace::try_from(vec!["default"]).unwrap();
        let table = Table {
            table_name: Some("events".into()),
            table_type: Some(super::EXTERNAL_TABLE_TYPE.into()),
            sd: Some(StorageDescriptor {
                location: Some("s3://warehouse/events".into()),
                cols: Some(vec![
                    FieldSchema {
                        name: Some("id".into()),
                        r#type: Some("bigint".into()),
                        comment: Some("identifier".into()),
                    },
                    FieldSchema {
                        name: Some("tags".into()),
                        r#type: Some("array<string>".into()),
                        comment: Some("label tags".into()),
                    },
                    FieldSchema {
                        name: Some("attrs".into()),
                        r#type: Some("map<string,int>".into()),
                        comment: None,
                    },
                    FieldSchema {
                        name: Some("payload".into()),
                        r#type: Some("struct<flag:boolean,score:int>".into()),
                        comment: Some("nested payload".into()),
                    },
                ]),
                input_format: Some(HiveStorageFormat::parquet().input_format.into()),
                output_format: Some(HiveStorageFormat::parquet().output_format.into()),
                serde_info: Some(SerDeInfo {
                    serialization_lib: Some(HiveStorageFormat::parquet().serde_library.into()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            partition_keys: Some(vec![
                FieldSchema {
                    name: Some("day".into()),
                    r#type: Some("string".into()),
                    comment: Some("partition day".into()),
                },
                FieldSchema {
                    name: Some("event_date".into()),
                    r#type: Some("date".into()),
                    comment: Some("partition date".into()),
                },
            ]),
            parameters: Some(HashMap::from_iter([(
                String::from("owner"),
                String::from("alice"),
            )])),
            ..Default::default()
        };

        let status = super::table_to_status("hms", &namespace, &table).unwrap();
        match status.kind {
            sail_common_datafusion::catalog::TableKind::Table {
                columns,
                partition_by,
                properties,
                ..
            } => {
                assert_eq!(
                    columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
                    vec!["id", "tags", "attrs", "payload", "day", "event_date"]
                );
                assert_eq!(columns[0].comment.as_deref(), Some("identifier"));
                assert!(matches!(columns[1].data_type, DataType::List(_)));
                assert!(matches!(columns[2].data_type, DataType::Map(_, _)));
                assert!(matches!(columns[3].data_type, DataType::Struct(_)));
                assert!(columns[4].is_partition);
                assert!(columns[5].is_partition);
                assert!(matches!(columns[5].data_type, DataType::Date32));
                assert_eq!(
                    partition_by
                        .iter()
                        .map(|field| field.column.clone())
                        .collect::<Vec<_>>(),
                    vec!["day".to_string(), "event_date".to_string()]
                );
                assert_eq!(properties, vec![("owner".to_string(), "alice".to_string())]);
            }
            other => panic!("expected table, got {other:?}"),
        }
    }

    #[test]
    fn test_split_large_table_prop_round_trips_unicode_value() {
        let original = "αβγδ😎こんにちは🚀".repeat(40);
        let split = super::split_large_table_prop(SPARK_SCHEMA_KEY, &original, 13);
        assert!(split.len() > 2);

        let parameters = HashMap::from_iter(split);

        let decoded = super::read_large_table_prop(Some(&parameters), SPARK_SCHEMA_KEY)
            .unwrap()
            .unwrap();
        assert_eq!(decoded, original);
    }

    #[test]
    fn test_split_large_table_prop_round_trips_empty_value() {
        let split = super::split_large_table_prop(SPARK_SCHEMA_KEY, "", 13);
        assert_eq!(split, vec![(SPARK_SCHEMA_KEY.to_string(), String::new())]);

        let parameters = HashMap::from_iter(split);

        let decoded = super::read_large_table_prop(Some(&parameters), SPARK_SCHEMA_KEY)
            .unwrap()
            .unwrap();
        assert_eq!(decoded, "");
    }

    #[test]
    fn test_read_large_table_prop_rejects_zero_num_parts() {
        let parameters = HashMap::from_iter([(
            String::from("spark.sql.sources.schema.numParts"),
            String::from("0"),
        )]);
        let result = super::read_large_table_prop(Some(&parameters), SPARK_SCHEMA_KEY);
        assert!(result.is_err());
    }

    #[test]
    fn test_split_large_table_prop_does_not_split_at_exact_threshold() {
        let value = "a".repeat(13);
        let split = super::split_large_table_prop(SPARK_SCHEMA_KEY, &value, 13);
        assert_eq!(split, vec![(SPARK_SCHEMA_KEY.to_string(), value)]);
        let value_unicode = "😎".repeat(5);
        let split_unicode = super::split_large_table_prop(SPARK_SCHEMA_KEY, &value_unicode, 5);
        assert_eq!(
            split_unicode,
            vec![(SPARK_SCHEMA_KEY.to_string(), value_unicode)]
        );
    }

    #[test]
    fn test_read_large_table_prop_rejects_missing_mid_sequence_part() {
        let parameters = HashMap::from_iter([
            (
                String::from("spark.sql.sources.schema.numParts"),
                String::from("3"),
            ),
            (
                String::from("spark.sql.sources.schema.part.0"),
                String::from("present"),
            ),
            (
                String::from("spark.sql.sources.schema.part.2"),
                String::from("present"),
            ),
        ]);
        let result = super::read_large_table_prop(Some(&parameters), SPARK_SCHEMA_KEY);
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("part.1"),
            "Expected error mentioning part.1, got: {err}"
        );
    }

    #[test]
    fn test_columns_from_spark_properties_rejects_malformed_json() {
        let parameters =
            HashMap::from_iter([(SPARK_SCHEMA_KEY.to_string(), "{invalid json}".to_string())]);
        let result = columns_from_spark_properties(Some(&parameters));
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("Failed to parse Spark schema JSON"),
            "Expected parse error, got: {err}"
        );
    }

    #[test]
    fn test_columns_from_spark_properties_rejects_non_struct_json() {
        let parameters = HashMap::from_iter([(
            SPARK_SCHEMA_KEY.to_string(),
            r#""just a string""#.to_string(),
        )]);
        let result = columns_from_spark_properties(Some(&parameters));
        assert!(result.is_err());
    }

    #[test]
    fn test_inject_spark_metadata_with_empty_columns() {
        let mut table = build_generic_table(
            "default",
            "empty_cols",
            vec![],
            vec![],
            Some("s3://warehouse/empty_cols".to_string()),
            GenericDataSourceFormat {
                logical_format: "parquet",
                storage: &HiveStorageFormat::parquet(),
            },
            None,
            vec![],
        )
        .unwrap();

        inject_spark_metadata(&mut table, &[], &[], "parquet").unwrap();

        let props = table.parameters.as_ref().unwrap();
        let schema_json = props.get(SPARK_SCHEMA_KEY).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(schema_json.as_str()).unwrap();
        assert_eq!(parsed, serde_json::json!({"type": "struct", "fields": []}));

        let namespace = sail_catalog::provider::Namespace::try_from(vec!["default"]).unwrap();
        let status = super::table_to_status("hms", &namespace, &table).unwrap();
        match status.kind {
            sail_common_datafusion::catalog::TableKind::Table { columns, .. } => {
                assert!(
                    columns.is_empty(),
                    "Expected empty columns, got {columns:?}"
                );
            }
            other => panic!("expected table, got {other:?}"),
        }
    }

    #[test]
    fn test_injected_spark_metadata_preserves_mixed_complex_columns_and_partitions() {
        let namespace = sail_catalog::provider::Namespace::try_from(vec!["default"]).unwrap();
        let mut table = build_generic_table(
            "default",
            "mixed_events",
            vec![
                CreateTableColumnOptions {
                    metadata: Default::default(),
                    name: "id".to_string(),
                    data_type: DataType::Int64,
                    nullable: false,
                    comment: Some("primary key".to_string()),
                    default: None,
                    generated_always_as: None,
                    identity: None,
                },
                CreateTableColumnOptions {
                    metadata: Default::default(),
                    name: "payload".to_string(),
                    data_type: DataType::Struct(Fields::from(vec![
                        Field::new(
                            "items",
                            DataType::List(std::sync::Arc::new(Field::new(
                                "item",
                                DataType::Struct(Fields::from(vec![
                                    Field::new("label", DataType::Utf8, true),
                                    Field::new(
                                        "attrs",
                                        DataType::Map(
                                            std::sync::Arc::new(Field::new(
                                                "entries",
                                                DataType::Struct(Fields::from(vec![
                                                    Field::new("keys", DataType::Utf8, false),
                                                    Field::new(
                                                        "values",
                                                        DataType::List(std::sync::Arc::new(
                                                            Field::new_list_field(
                                                                DataType::Int32,
                                                                true,
                                                            ),
                                                        )),
                                                        true,
                                                    ),
                                                ])),
                                                false,
                                            )),
                                            false,
                                        ),
                                        true,
                                    ),
                                ])),
                                true,
                            ))),
                            true,
                        ),
                        Field::new("active", DataType::Boolean, true),
                    ])),
                    nullable: true,
                    comment: Some("nested payload".to_string()),
                    default: None,
                    generated_always_as: None,
                    identity: None,
                },
                CreateTableColumnOptions {
                    metadata: Default::default(),
                    name: "category".to_string(),
                    data_type: DataType::Utf8,
                    nullable: false,
                    comment: Some("category partition".to_string()),
                    default: None,
                    generated_always_as: None,
                    identity: None,
                },
                CreateTableColumnOptions {
                    metadata: Default::default(),
                    name: "event_date".to_string(),
                    data_type: DataType::Date32,
                    nullable: false,
                    comment: Some("date partition".to_string()),
                    default: None,
                    generated_always_as: None,
                    identity: None,
                },
            ],
            vec!["category".to_string(), "event_date".to_string()],
            Some("s3://warehouse/mixed_events".to_string()),
            GenericDataSourceFormat {
                logical_format: "parquet",
                storage: &HiveStorageFormat::parquet(),
            },
            Some("mixed events table".to_string()),
            vec![("owner".to_string(), "alice".to_string())],
        )
        .unwrap();

        let all_columns = vec![
            CreateTableColumnOptions {
                metadata: Default::default(),
                name: "id".to_string(),
                data_type: DataType::Int64,
                nullable: false,
                comment: Some("primary key".to_string()),
                default: None,
                generated_always_as: None,
                identity: None,
            },
            CreateTableColumnOptions {
                metadata: Default::default(),
                name: "payload".to_string(),
                data_type: DataType::Struct(Fields::from(vec![
                    Field::new(
                        "items",
                        DataType::List(std::sync::Arc::new(Field::new(
                            "item",
                            DataType::Struct(Fields::from(vec![
                                Field::new("label", DataType::Utf8, true),
                                Field::new(
                                    "attrs",
                                    DataType::Map(
                                        std::sync::Arc::new(Field::new(
                                            "entries",
                                            DataType::Struct(Fields::from(vec![
                                                Field::new("keys", DataType::Utf8, false),
                                                Field::new(
                                                    "values",
                                                    DataType::List(std::sync::Arc::new(
                                                        Field::new_list_field(
                                                            DataType::Int32,
                                                            true,
                                                        ),
                                                    )),
                                                    true,
                                                ),
                                            ])),
                                            false,
                                        )),
                                        false,
                                    ),
                                    true,
                                ),
                            ])),
                            true,
                        ))),
                        true,
                    ),
                    Field::new("active", DataType::Boolean, true),
                ])),
                nullable: true,
                comment: Some("nested payload".to_string()),
                default: None,
                generated_always_as: None,
                identity: None,
            },
            CreateTableColumnOptions {
                metadata: Default::default(),
                name: "category".to_string(),
                data_type: DataType::Utf8,
                nullable: false,
                comment: Some("category partition".to_string()),
                default: None,
                generated_always_as: None,
                identity: None,
            },
            CreateTableColumnOptions {
                metadata: Default::default(),
                name: "event_date".to_string(),
                data_type: DataType::Date32,
                nullable: false,
                comment: Some("date partition".to_string()),
                default: None,
                generated_always_as: None,
                identity: None,
            },
        ];

        inject_spark_metadata(
            &mut table,
            &all_columns,
            &["category".to_string(), "event_date".to_string()],
            "parquet",
        )
        .unwrap();

        let status = super::table_to_status("hms", &namespace, &table).unwrap();
        match status.kind {
            sail_common_datafusion::catalog::TableKind::Table {
                columns,
                partition_by,
                properties,
                ..
            } => {
                assert_eq!(
                    columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
                    vec!["id", "payload", "category", "event_date"]
                );
                assert_eq!(columns[0].comment.as_deref(), Some("primary key"));
                assert!(!columns[0].nullable);
                assert_eq!(columns[1].comment.as_deref(), Some("nested payload"));
                assert!(columns[1].nullable);
                assert!(matches!(columns[1].data_type, DataType::Struct(_)));
                assert!(columns[2].is_partition);
                assert!(columns[3].is_partition);
                assert!(matches!(columns[3].data_type, DataType::Date32));
                assert_eq!(
                    partition_by
                        .iter()
                        .map(|field| field.column.clone())
                        .collect::<Vec<_>>(),
                    vec!["category".to_string(), "event_date".to_string()]
                );
                assert!(properties.iter().any(|(k, v)| k == "owner" && v == "alice"));
                assert!(!properties.iter().any(|(k, _)| k.starts_with("spark.sql.")));
            }
            other => panic!("expected table, got {other:?}"),
        }
    }

    fn table_status_location(table: &Table) -> Option<String> {
        let namespace = sail_catalog::provider::Namespace::try_from(vec!["default"]).unwrap();
        let status = super::table_to_status("hms", &namespace, table).unwrap();
        match status.kind {
            sail_common_datafusion::catalog::TableKind::Table { location, .. } => location,
            other => panic!("expected table, got {other:?}"),
        }
    }

    fn table_status_format(table: &Table) -> Option<String> {
        let namespace = sail_catalog::provider::Namespace::try_from(vec!["default"]).unwrap();
        let status = super::table_to_status("hms", &namespace, table).unwrap();
        match status.kind {
            sail_common_datafusion::catalog::TableKind::Table { format, .. } => Some(format),
            other => panic!("expected table, got {other:?}"),
        }
    }

    fn hms_table_with_locations(
        provider: Option<&str>,
        sd_location: Option<&str>,
        serde_path_key: Option<&str>,
        serde_path: Option<&str>,
    ) -> Table {
        let mut table_parameters = HashMap::new();
        if let Some(provider) = provider {
            table_parameters.insert(
                String::from(SPARK_DATASOURCE_PROVIDER_KEY),
                provider.to_string(),
            );
        }

        let serde_parameters = serde_path_key.map(|key| {
            [(key.to_string(), serde_path.unwrap_or_default().to_string())]
                .into_iter()
                .collect()
        });

        Table {
            db_name: Some("default".into()),
            table_name: Some("items".into()),
            parameters: if table_parameters.is_empty() {
                None
            } else {
                Some(table_parameters)
            },
            sd: Some(StorageDescriptor {
                cols: Some(vec![FieldSchema {
                    name: Some("id".into()),
                    r#type: Some("bigint".into()),
                    ..Default::default()
                }]),
                location: sd_location.map(|location| location.to_string()),
                input_format: Some(HiveStorageFormat::parquet().input_format.into()),
                output_format: Some(HiveStorageFormat::parquet().output_format.into()),
                serde_info: Some(SerDeInfo {
                    serialization_lib: Some(HiveStorageFormat::parquet().serde_library.into()),
                    parameters: serde_parameters,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[test]
    fn test_table_to_status_uses_datasource_serde_path_for_any_provider() {
        for provider in ["delta", "parquet", "csv", "json", "avro"] {
            let table = hms_table_with_locations(
                Some(provider),
                Some("s3://wrong-or-sentinel"),
                Some("path"),
                Some(&format!("s3://actual-{provider}")),
            );

            assert_eq!(
                table_status_location(&table).as_deref(),
                Some(format!("s3://actual-{provider}").as_str())
            );
            assert_eq!(table_status_format(&table).as_deref(), Some(provider));
        }
    }

    #[test]
    fn test_table_to_status_preserves_unsupported_datasource_providers_over_serde() {
        for (provider, expected) in [
            ("com.acme.CustomSource", "com.acme.customsource"),
            ("orc", "orc"),
        ] {
            let table = hms_table_with_locations(
                Some(provider),
                Some("s3://sd-location"),
                Some("path"),
                Some(&format!("s3://actual-{provider}")),
            );
            let namespace = sail_catalog::provider::Namespace::try_from(vec!["default"]).unwrap();

            let status = super::table_to_status("hms", &namespace, &table).unwrap();
            match status.kind {
                sail_common_datafusion::catalog::TableKind::Table { format, .. } => {
                    assert_eq!(
                        format, expected,
                        "datasource provider {provider} must remain authoritative over Parquet SerDe metadata"
                    );
                }
                other => panic!("expected table, got {other:?}"),
            }
        }
    }

    #[test]
    fn test_table_to_status_datasource_provider_without_path_has_no_location() {
        let missing = hms_table_with_locations(Some("delta"), Some("s3://sd-location"), None, None);
        assert_eq!(
            table_status_location(&missing).as_deref(),
            None,
            "datasource tables without a SerDe path must not fall back to sd.location"
        );
    }

    #[test]
    fn test_table_to_status_preserves_empty_datasource_path() {
        let empty = hms_table_with_locations(
            Some("delta"),
            Some("s3://sd-location"),
            Some("path"),
            Some(""),
        );
        assert_eq!(
            table_status_location(&empty).as_deref(),
            Some(""),
            "a present empty datasource path must remain authoritative"
        );
    }

    #[test]
    fn test_table_to_status_ignores_serde_path_for_hive_serde_table() {
        let table = hms_table_with_locations(
            None,
            Some("s3://hive-sd-location"),
            Some("path"),
            Some("s3://datasource-path"),
        );

        assert_eq!(
            table_status_location(&table).as_deref(),
            Some("s3://hive-sd-location")
        );
    }

    #[test]
    fn test_table_to_status_reads_datasource_path_key_case_insensitively() {
        let table = hms_table_with_locations(
            Some(" DeLtA "),
            Some("s3://wrong-or-sentinel"),
            Some("PATH"),
            Some("s3://actual-uppercase"),
        );

        assert_eq!(
            table_status_location(&table).as_deref(),
            Some("s3://actual-uppercase")
        );
        assert_eq!(table_status_format(&table).as_deref(), Some("delta"));
    }

    #[test]
    fn test_table_to_status_metadata_location_without_marker_is_not_iceberg() {
        let mut table = hms_table_with_locations(None, Some("s3://warehouse/items"), None, None);
        table.parameters = Some(HashMap::from_iter([(
            String::from("metadata_location"),
            String::from("s3://warehouse/items/metadata/00001.json"),
        )]));

        assert_eq!(
            table_status_format(&table).as_deref(),
            Some("parquet"),
            "metadata_location alone must not classify an HMS table as Iceberg"
        );
    }

    #[test]
    fn view_context_round_trips_chunked_bindings_with_a_new_catalog_alias() {
        use sail_common_datafusion::catalog::{TableKind, ViewResolutionContext};

        let mut context = ViewResolutionContext {
            catalog: "original".into(),
            namespace: vec!["default".into()],
            dependencies: (0..100)
                .map(|i| {
                    (
                        vec![format!("Source{i}")],
                        vec!["original".into(), "default".into(), format!("source{i}")],
                    )
                })
                .collect(),
        };
        let table = build_view(
            "original",
            "default",
            "v",
            CreateViewOptions {
                resolution_context: Some(context.clone()),
                columns: vec![],
                definition: "SELECT 1".into(),
                if_not_exists: false,
                replace: false,
                comment: None,
                properties: vec![("owner".into(), "alice".into())],
            },
        )
        .unwrap();
        assert!(
            table
                .parameters
                .as_ref()
                .unwrap()
                .contains_key(&format!("{}.numParts", super::VIEW_CONTEXT_KEY))
        );
        let db = super::Namespace::try_from(vec!["default".to_string()]).unwrap();
        let view = super::view_to_status("reader", &db, &table).unwrap();
        let TableKind::View {
            resolution_context,
            properties,
            ..
        } = view.kind
        else {
            panic!("expected view");
        };
        context.catalog = "reader".into();
        for (_, bound) in &mut context.dependencies {
            bound[0] = "reader".into();
        }
        assert_eq!(resolution_context, Some(context));
        assert_eq!(properties, vec![("owner".into(), "alice".into())]);
    }

    #[test]
    fn test_build_view_marks_virtual_view() {
        let table = build_view(
            "sail",
            "default",
            "v",
            CreateViewOptions {
                resolution_context: None,
                columns: vec![CreateViewColumnOptions {
                    name: "id".to_string(),
                    data_type: DataType::Int64,
                    nullable: true,
                    comment: None,
                }],
                definition: "select 1 as id".to_string(),
                if_not_exists: false,
                replace: false,
                comment: None,
                properties: vec![],
            },
        )
        .unwrap();

        assert_eq!(table.table_type.as_deref(), Some(VIRTUAL_VIEW_TYPE));
        assert!(is_view_table(&table));
        let storage = table.sd.as_ref().expect("view storage descriptor");
        assert_eq!(
            storage.input_format.as_deref(),
            Some("org.apache.hadoop.mapred.TextInputFormat")
        );
        assert_eq!(
            storage.output_format.as_deref(),
            Some("org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat")
        );
        let serde = storage.serde_info.as_ref().expect("view serde info");
        assert_eq!(
            serde.serialization_lib.as_deref(),
            Some("org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe")
        );
        assert_eq!(serde.name.as_deref(), Some("default.v"));
    }

    #[test]
    fn test_build_generic_table_rejects_spark_sql_properties() {
        let error = build_generic_table(
            "default",
            "items",
            vec![CreateTableColumnOptions {
                metadata: Default::default(),
                name: "id".to_string(),
                data_type: DataType::Int64,
                nullable: false,
                comment: None,
                default: None,
                generated_always_as: None,
                identity: None,
            }],
            vec![],
            Some("s3://warehouse/items".to_string()),
            GenericDataSourceFormat {
                logical_format: "parquet",
                storage: &HiveStorageFormat::parquet(),
            },
            None,
            vec![
                ("spark.sql.foo".to_string(), "bar".to_string()),
                ("owner".to_string(), "alice".to_string()),
            ],
        )
        .unwrap_err();
        assert!(error.to_string().contains("spark.sql.foo"));
        assert!(error.to_string().contains("Spark-internal"));
    }

    #[test]
    fn test_build_generic_table_rejects_external_key() {
        let error = build_generic_table(
            "default",
            "items",
            vec![CreateTableColumnOptions {
                metadata: Default::default(),
                name: "id".to_string(),
                data_type: DataType::Int64,
                nullable: false,
                comment: None,
                default: None,
                generated_always_as: None,
                identity: None,
            }],
            vec![],
            Some("s3://warehouse/items".to_string()),
            GenericDataSourceFormat {
                logical_format: "parquet",
                storage: &HiveStorageFormat::parquet(),
            },
            None,
            vec![("EXTERNAL".to_string(), "TRUE".to_string())],
        )
        .unwrap_err();
        assert!(error.to_string().contains("EXTERNAL"));
        assert!(error.to_string().contains("Spark-internal"));
    }
}
