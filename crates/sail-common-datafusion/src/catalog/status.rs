// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};
use datafusion::arrow::datatypes::{DataType, Field, Fields, SchemaRef};
use datafusion::datasource::TableProvider;
use datafusion_common::{Result, plan_err};
use datafusion_expr::LogicalPlan;
use sail_common::utils::string::spark_case_insensitive_name_eq;
use serde::{Deserialize, Serialize};

use crate::catalog::display::PropertyRedactor;
use crate::catalog::{
    CatalogPartitionField, CatalogTableBucketBy, CatalogTableConstraint, CatalogTableSort,
};
use crate::column_features::{ColumnFeatureKey, ColumnFeaturesBuilder};
use crate::session::plan::PlanFormatter;
use crate::uuid::UUID_EXTENSION_NAME;

/// Metadata key used by Spark Connect's column protocol for generation
/// expressions. This is an input/output boundary value translated to the
/// engine's canonical [`crate::column_features::ColumnFeatureKey`] at the
/// protocol layer.
pub const SPARK_GENERATION_EXPRESSION_METADATA_KEY: &str = "GENERATION_EXPRESSION";

#[derive(Debug, Clone)]
pub struct DatabaseStatus {
    pub catalog: String,
    pub database: Vec<String>,
    pub comment: Option<String>,
    pub location: Option<String>,
    pub properties: Vec<(String, String)>,
}

#[derive(Debug, Clone)]
pub struct TableStatus {
    pub catalog: Option<String>,
    pub database: Vec<String>,
    pub name: String,
    pub kind: TableKind,
    /// Catalog-level envelope metadata (such as `owner`, `table_id`, `table_type`,
    /// `created_by`) kept separate from user table properties in [`TableKind`].
    pub catalog_metadata: Vec<(String, String)>,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct FunctionStatus {
    pub name: String,
    pub catalog: Option<String>,
    pub namespace: Option<Vec<String>>,
    pub signatures: Vec<String>,
    pub usage: Option<String>,
    pub arguments: Option<String>,
    pub examples: Option<String>,
    pub note: Option<String>,
    pub since: Option<String>,
    pub deprecated: Option<String>,
    pub class_name: String,
    pub is_temporary: bool,
}

impl FunctionStatus {
    pub fn temporary(name: String) -> Self {
        Self {
            name,
            catalog: None,
            namespace: None,
            signatures: vec![],
            usage: None,
            arguments: None,
            examples: None,
            note: None,
            since: None,
            deprecated: None,
            class_name: String::new(),
            is_temporary: true,
        }
    }

    pub fn list_description(&self) -> Option<String> {
        self.usage.clone()
    }

    pub fn usage(&self) -> String {
        self.usage.clone().unwrap_or_else(|| "N/A.".to_string())
    }

    pub fn extended_usage(&self) -> String {
        let mut output = String::new();
        if let Some(arguments) = self.arguments.as_deref().filter(|value| !value.is_empty()) {
            output.push_str(arguments);
        }
        if let Some(examples) = self.examples.as_deref().filter(|value| !value.is_empty()) {
            output.push_str(examples);
        }
        if output.is_empty() {
            output.push('\n');
            output.push_str("    No example/argument for ");
            output.push_str(&self.name);
            output.push_str(".\n");
        }
        if let Some(note) = self.note.as_deref().filter(|value| !value.is_empty()) {
            output.push('\n');
            output.push_str("    Note:\n");
            output.push_str("      ");
            output.push_str(note.trim());
            output.push('\n');
        }
        if let Some(since) = self.since.as_deref().filter(|value| !value.is_empty()) {
            output.push('\n');
            output.push_str("    Since: ");
            output.push_str(since);
            output.push('\n');
        }
        if let Some(deprecated) = self.deprecated.as_deref().filter(|value| !value.is_empty()) {
            output.push('\n');
            output.push_str("    Deprecated:\n");
            output.push_str("      ");
            output.push_str(deprecated.trim());
            output.push('\n');
        }
        output
    }
}

/// Defaults stored with a persistent view for resolving references in its SQL.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash, Serialize, Deserialize)]
pub struct ViewResolutionContext {
    pub catalog: String,
    pub namespace: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableKind {
    Table {
        columns: Vec<TableColumnStatus>,
        comment: Option<String>,
        constraints: Vec<CatalogTableConstraint>,
        location: Option<String>,
        format: String,
        partition_by: Vec<CatalogPartitionField>,
        sort_by: Vec<CatalogTableSort>,
        bucket_by: Option<CatalogTableBucketBy>,
        properties: Vec<(String, String)>,
        /// Whether the table is external. When `false` the table is managed.
        ///
        /// This flag is purely informational at present: Sail always creates
        /// tables as external (`EXTERNAL=TRUE`, `table_type = EXTERNAL_TABLE`)
        /// and does not differentiate managed vs external behavior for
        /// operations like `DROP TABLE` (metadata-only; data is preserved). The flag
        /// exists so that `type_name()` correctly reports the table type that
        /// was recorded in the HMS metastore by other engines (e.g. Spark).
        is_external: bool,
    },
    View {
        resolution_context: Option<ViewResolutionContext>,
        definition: String,
        columns: Vec<TableColumnStatus>,
        comment: Option<String>,
        properties: Vec<(String, String)>,
    },
    TemporaryView {
        plan: TemporaryViewPlan,
        columns: Vec<TableColumnStatus>,
        comment: Option<String>,
        properties: Vec<(String, String)>,
        /// The data source backing the view, if it was created with `USING`.
        source: Option<TemporaryViewSource>,
    },
    GlobalTemporaryView {
        plan: TemporaryViewPlan,
        columns: Vec<TableColumnStatus>,
        comment: Option<String>,
        properties: Vec<(String, String)>,
        /// The data source backing the view, if it was created with `USING`.
        source: Option<TemporaryViewSource>,
    },
}

/// A captured live table or lakehouse path reference stored inside a unified temporary view
/// so reads can validate the underlying schema against Spark's `ALLOW_NEW_TOP_LEVEL_FIELDS` rules
/// and preserve creating-session catalog access for global temporary views.
#[derive(Clone)]
pub struct UnifiedViewCapturedSource {
    /// Fully qualified table name for catalog tables, or `None` for lakehouse path scans.
    pub table_name: Option<Vec<String>>,
    /// Data source format explicitly required by the read (e.g. `spark.read.format("iceberg").load(t)`).
    pub format_required: Option<String>,
    /// Data source paths for lakehouse path scans.
    pub paths: Vec<String>,
    /// Read options captured at view creation time.
    pub options: Vec<(String, String)>,
    /// Full underlying table Arrow schema captured at view creation time.
    pub schema: SchemaRef,
    /// Whether column resolution was case-sensitive when the view was created.
    pub read_case_sensitive: bool,
    /// Optional creating-session `CatalogProvider` (type-erased `Arc<dyn CatalogProvider>`)
    /// for global temporary views referencing session-local catalogs.
    pub session_catalog: Option<Arc<dyn std::any::Any + Send + Sync>>,
}

impl std::fmt::Debug for UnifiedViewCapturedSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnifiedViewCapturedSource")
            .field("table_name", &self.table_name)
            .field("format_required", &self.format_required)
            .field("paths", &self.paths)
            .field("options", &self.options)
            .field("schema", &self.schema)
            .field("read_case_sensitive", &self.read_case_sensitive)
            .field("has_session_catalog", &self.session_catalog.is_some())
            .finish()
    }
}

impl PartialEq for UnifiedViewCapturedSource {
    fn eq(&self, other: &Self) -> bool {
        self.table_name == other.table_name
            && self.format_required == other.format_required
            && self.paths == other.paths
            && self.options == other.options
            && self.schema == other.schema
            && self.read_case_sensitive == other.read_case_sensitive
    }
}

impl Eq for UnifiedViewCapturedSource {}

/// Stored definition of a temporary or global temporary view.
///
/// The unified planner stores a portable `PlanGraph` definition and captured resource descriptors
/// with its analyzed Arrow schema so temporary views compose natively into `PlanGraph` without
/// materializing into `MemTable`, re-translating `spec::Plan`, or bridging through DataFusion
/// `LogicalPlan`.
#[derive(Clone)]
pub enum TemporaryViewPlan {
    Logical(Arc<LogicalPlan>),
    TableProvider {
        logical: Arc<LogicalPlan>,
        provider: Arc<dyn TableProvider>,
    },
    Unified {
        definition: Arc<dyn std::any::Any + Send + Sync>,
        schema: SchemaRef,
        captured_sources: Vec<UnifiedViewCapturedSource>,
    },
}

impl std::fmt::Debug for TemporaryViewPlan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Logical(plan) => f.debug_tuple("Logical").field(plan).finish(),
            Self::TableProvider { logical, provider } => f
                .debug_struct("TableProvider")
                .field("logical", logical)
                .field("provider", provider)
                .finish(),
            Self::Unified {
                schema,
                captured_sources,
                ..
            } => f
                .debug_struct("Unified")
                .field("schema", schema)
                .field("captured_sources", captured_sources)
                .finish(),
        }
    }
}

impl PartialEq for TemporaryViewPlan {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Logical(a), Self::Logical(b)) => a == b,
            (Self::TableProvider { logical: a, .. }, Self::TableProvider { logical: b, .. }) => {
                a == b
            }
            (
                Self::Unified {
                    definition: d1,
                    schema: s1,
                    captured_sources: c1,
                },
                Self::Unified {
                    definition: d2,
                    schema: s2,
                    captured_sources: c2,
                },
            ) => Arc::ptr_eq(d1, d2) && s1 == s2 && c1 == c2,
            _ => false,
        }
    }
}

impl Eq for TemporaryViewPlan {}

impl TemporaryViewPlan {
    pub fn schema(&self) -> SchemaRef {
        match self {
            Self::Logical(plan) => Arc::clone(plan.schema().inner()),
            Self::TableProvider { provider, .. } => provider.schema(),
            Self::Unified { schema, .. } => Arc::clone(schema),
        }
    }

    pub fn as_logical(&self) -> Option<&Arc<LogicalPlan>> {
        match self {
            Self::Logical(plan) | Self::TableProvider { logical: plan, .. } => Some(plan),
            Self::Unified { .. } => None,
        }
    }

    pub fn as_table_provider(&self) -> Option<&Arc<dyn TableProvider>> {
        match self {
            Self::TableProvider { provider, .. } => Some(provider),
            _ => None,
        }
    }

    pub fn as_unified(
        &self,
    ) -> Option<(
        &Arc<dyn std::any::Any + Send + Sync>,
        &SchemaRef,
        &[UnifiedViewCapturedSource],
    )> {
        match self {
            Self::Unified {
                definition,
                schema,
                captured_sources,
            } => Some((definition, schema, captured_sources.as_slice())),
            _ => None,
        }
    }
}

impl From<Arc<LogicalPlan>> for TemporaryViewPlan {
    fn from(plan: Arc<LogicalPlan>) -> Self {
        Self::Logical(plan)
    }
}

/// The data source backing a temporary view created with
/// `CREATE TEMPORARY VIEW ... USING <format> OPTIONS (...)`.
///
/// This is the write target for `INSERT INTO`/`INSERT OVERWRITE` against the view:
///   - The rows are written to the view's backing data source location, matching Spark behavior.
///   - It is `None` for temporary views defined by an `AS` query, which are not insertable.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct TemporaryViewSource {
    pub format: String,
    /// The data source options, including the `path` entry.
    pub options: Vec<(String, String)>,
}

impl TableKind {
    pub fn columns(&self) -> Vec<TableColumnStatus> {
        match &self {
            TableKind::Table { columns, .. }
            | TableKind::View { columns, .. }
            | TableKind::TemporaryView { columns, .. }
            | TableKind::GlobalTemporaryView { columns, .. } => columns.clone(),
        }
    }

    pub fn comment(&self) -> Option<String> {
        match &self {
            TableKind::Table { comment, .. }
            | TableKind::View { comment, .. }
            | TableKind::TemporaryView { comment, .. }
            | TableKind::GlobalTemporaryView { comment, .. } => comment.clone(),
        }
    }

    pub fn type_name(&self) -> &str {
        match self {
            TableKind::Table {
                is_external: true, ..
            } => "EXTERNAL",
            TableKind::Table {
                is_external: false, ..
            } => "MANAGED",
            TableKind::View { .. } => "VIEW",
            TableKind::TemporaryView { .. } => "TEMPORARY",
            TableKind::GlobalTemporaryView { .. } => "TEMPORARY",
        }
    }

    pub fn is_temporary(&self) -> bool {
        matches!(
            self,
            TableKind::TemporaryView { .. } | TableKind::GlobalTemporaryView { .. }
        )
    }

    pub fn properties(&self) -> &[(String, String)] {
        match self {
            TableKind::Table { properties, .. }
            | TableKind::View { properties, .. }
            | TableKind::TemporaryView { properties, .. }
            | TableKind::GlobalTemporaryView { properties, .. } => properties,
        }
    }

    pub fn partition_columns(&self) -> Vec<&TableColumnStatus> {
        match self {
            TableKind::Table {
                columns,
                partition_by,
                ..
            } if !partition_by.is_empty() => columns.iter().filter(|c| c.is_partition).collect(),
            _ => vec![],
        }
    }

    pub fn format(&self) -> Option<&str> {
        match self {
            TableKind::Table { format, .. } => Some(format),
            _ => None,
        }
    }

    pub fn location(&self) -> Option<&str> {
        match self {
            TableKind::Table {
                location: Some(loc),
                ..
            } => Some(loc),
            _ => None,
        }
    }

    pub fn view_definition(&self) -> Option<&str> {
        match self {
            TableKind::View { definition, .. } if !definition.is_empty() => Some(definition),
            _ => None,
        }
    }
}

impl TableStatus {
    pub fn catalog_metadata_value(&self, key: &str) -> Option<&str> {
        self.catalog_metadata
            .iter()
            .rev()
            .find_map(|(k, v)| k.eq_ignore_ascii_case(key).then_some(v.as_str()))
    }

    /// Returns metadata key-value pairs for the DESCRIBE EXTENDED output,
    /// following Spark's CatalogTable.toLinkedHashMap row ordering.
    pub fn describe_extended_metadata(
        &self,
        redactor: &PropertyRedactor,
    ) -> Result<Vec<(String, String)>> {
        let mut rows = Vec::new();

        rows.push(("Database".to_string(), self.database.join(".")));
        rows.push(("Table".to_string(), self.name.clone()));
        if let Some(owner) = self
            .catalog_metadata_value("owner")
            .filter(|value| !value.is_empty())
        {
            rows.push(("Owner".to_string(), owner.to_string()));
        }
        rows.push(("Type".to_string(), self.kind.type_name().to_string()));

        if let Some(format) = self.kind.format() {
            rows.push(("Provider".to_string(), format.to_string()));
        }

        if let Some(comment) = self.kind.comment() {
            rows.push(("Comment".to_string(), comment));
        }

        if let Some(definition) = self.kind.view_definition() {
            rows.push(("View Text".to_string(), definition.to_string()));
        }

        let properties = self.kind.properties();
        if !properties.is_empty() {
            let props_str = properties
                .iter()
                .map(|(k, v)| Ok(format!("{k}={}", redactor.value(k, v)?)))
                .collect::<Result<Vec<_>>>()?
                .join(", ");
            rows.push(("Table Properties".to_string(), format!("[{props_str}]")));
        }

        if let Some(loc) = self.kind.location() {
            rows.push(("Location".to_string(), loc.to_string()));
        }

        Ok(rows)
    }

    pub fn show_table_extended_information(
        &self,
        formatter: &dyn PlanFormatter,
        redactor: &PropertyRedactor,
    ) -> Result<String> {
        let mut output = String::new();

        for (key, value) in self.describe_extended_metadata(redactor)? {
            output.push_str(&format!("{key}: {value}\n"));
        }

        output.push_str("Schema: root\n");
        for column in self.kind.columns() {
            let data_type = formatter
                .data_type_to_simple_string(&column.data_type)
                .unwrap_or_else(|_| "invalid".to_string());
            let nullable = if column.nullable { "true" } else { "false" };
            output.push_str(&format!(
                " |-- {}: {} (nullable = {})\n",
                column.name, data_type, nullable
            ));
        }

        Ok(output)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableColumnStatus {
    pub metadata: std::collections::BTreeMap<String, String>,
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
    pub comment: Option<String>,
    pub default: Option<String>,
    pub generated_always_as: Option<String>,
    pub identity: Option<super::CatalogTableColumnIdentity>,
    pub is_partition: bool,
    pub is_bucket: bool,
    pub is_cluster: bool,
}

impl TableColumnStatus {
    pub fn field(&self) -> Field {
        let mut metadata = self
            .metadata
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect::<std::collections::HashMap<_, _>>();
        if let Some(expr) = &self.generated_always_as {
            let builder = ColumnFeaturesBuilder::new().with_generation_expression(expr.clone());
            metadata.extend(builder.build());
        }
        metadata.remove(ColumnFeatureKey::CurrentDefault.as_str());
        if let Some(expr) = &self.default {
            let builder = ColumnFeaturesBuilder::new().with_current_default(expr.clone());
            metadata.extend(builder.build());
        }
        if let Some(identity) = &self.identity {
            let builder = ColumnFeaturesBuilder::new().with_identity(identity);
            metadata.extend(builder.build());
        }
        if let Some(comment) = &self.comment {
            metadata.insert("comment".to_string(), comment.clone());
        }
        let field = Field::new(self.name.clone(), self.data_type.clone(), self.nullable);
        if metadata.is_empty() {
            field
        } else {
            field.with_metadata(metadata)
        }
    }
}

/// Spark resolves a field only if the session resolver finds a unique match.
pub fn resolve_column_index<'a>(
    names: impl Iterator<Item = &'a str>,
    target: &str,
    case_sensitive: bool,
) -> Result<Option<usize>> {
    let mut matches = names.enumerate().filter(|(_, name)| {
        *name == target || (!case_sensitive && spark_case_insensitive_name_eq(name, target))
    });
    let index = matches.next().map(|(index, _)| index);
    if matches.next().is_some() {
        return plan_err!("[AMBIGUOUS_COLUMN_OR_FIELD] Column or field '{target}' is ambiguous");
    }
    Ok(index)
}

/// Hive may normalize names even for case-sensitive tables. After checking the
/// authoritative schema, prefer the exact stored spelling for catalog sync.
pub fn resolve_storage_column_index<'a>(
    names: impl Iterator<Item = &'a str> + Clone,
    target: &str,
    case_sensitive: bool,
) -> Option<usize> {
    let exact = names.clone().position(|name| name == target);
    if case_sensitive || exact.is_some() {
        return exact;
    }
    // An ambiguous fallback in a stale descriptor is unsafe to update.
    resolve_column_index(names, target, false).ok().flatten()
}

pub fn alter_column_type(
    columns: &mut [TableColumnStatus],
    path: &[String],
    data_type: DataType,
    metadata: Vec<(String, String)>,
    case_sensitive: bool,
) -> Result<()> {
    let Some((name, nested_path)) = path.split_first() else {
        return plan_err!("ALTER COLUMN TYPE requires a column name");
    };
    let column_index = resolve_column_index(
        columns.iter().map(|column| column.name.as_str()),
        name,
        case_sensitive,
    )?;
    let Some(column) = column_index.map(|i| &mut columns[i]) else {
        return plan_err!("column '{}' does not exist", path.join("."));
    };
    if nested_path.is_empty() {
        column.data_type = data_type;
        if column
            .metadata
            .get(EXTENSION_TYPE_NAME_KEY)
            .map(String::as_str)
            == Some(UUID_EXTENSION_NAME)
            || metadata
                .iter()
                .any(|(key, value)| key == EXTENSION_TYPE_NAME_KEY && value == UUID_EXTENSION_NAME)
        {
            column.metadata.remove(EXTENSION_TYPE_NAME_KEY);
            column.metadata.remove(EXTENSION_TYPE_METADATA_KEY);
        }
        column.metadata.extend(metadata);
    } else {
        column.data_type = alter_nested_data_type(
            &column.data_type,
            nested_path,
            data_type,
            &metadata,
            case_sensitive,
        )?;
    }
    Ok(())
}

pub fn alter_column_default(
    columns: &mut [TableColumnStatus],
    path: &[String],
    default: Option<String>,
) -> Result<()> {
    let [name] = path else {
        return plan_err!("ALTER COLUMN DEFAULT only supports top-level columns");
    };
    let Some(column) = columns.iter_mut().find(|column| column.name == *name) else {
        return plan_err!("column '{}' does not exist", path.join("."));
    };
    column.default = default;
    Ok(())
}

fn alter_type_field(
    field: &Field,
    path: &[String],
    data_type: DataType,
    metadata: &[(String, String)],
    case_sensitive: bool,
) -> Result<Field> {
    let data_type =
        alter_nested_data_type(field.data_type(), path, data_type, metadata, case_sensitive)?;
    let mut field = field.clone().with_data_type(data_type);
    if path.is_empty() {
        // Type markers come from the target, not the old storage-compatible type.
        if field.extension_type_name() == Some(UUID_EXTENSION_NAME)
            || metadata
                .iter()
                .any(|(key, value)| key == EXTENSION_TYPE_NAME_KEY && value == UUID_EXTENSION_NAME)
        {
            field.metadata_mut().remove(EXTENSION_TYPE_NAME_KEY);
            field.metadata_mut().remove(EXTENSION_TYPE_METADATA_KEY);
        }
        field.metadata_mut().extend(metadata.iter().cloned());
    }
    Ok(field)
}

fn alter_nested_data_type(
    current: &DataType,
    path: &[String],
    data_type: DataType,
    metadata: &[(String, String)],
    case_sensitive: bool,
) -> Result<DataType> {
    let Some((name, nested_path)) = path.split_first() else {
        return Ok(data_type);
    };
    match current {
        DataType::Struct(fields) => {
            let target_index = resolve_column_index(
                fields.iter().map(|field| field.name().as_str()),
                name,
                case_sensitive,
            )?
            .ok_or_else(|| {
                datafusion_common::plan_datafusion_err!(
                    "column path segment '{}' does not exist",
                    name
                )
            })?;
            let fields = fields
                .iter()
                .enumerate()
                .map(|(index, field)| {
                    if index == target_index {
                        Ok(Arc::new(alter_type_field(
                            field,
                            nested_path,
                            data_type.clone(),
                            metadata,
                            case_sensitive,
                        )?))
                    } else {
                        Ok(Arc::clone(field))
                    }
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(DataType::Struct(Fields::from(fields)))
        }
        DataType::List(field) if name == "element" => Ok(DataType::List(Arc::new(
            alter_type_field(field, nested_path, data_type, metadata, case_sensitive)?,
        ))),
        DataType::LargeList(field) if name == "element" => Ok(DataType::LargeList(Arc::new(
            alter_type_field(field, nested_path, data_type, metadata, case_sensitive)?,
        ))),
        DataType::Map(field, sorted) => {
            let DataType::Struct(entries) = field.data_type() else {
                return plan_err!("map field must contain key/value entries");
            };
            if entries.len() != 2 {
                return plan_err!("map field must contain key/value entries");
            }
            let target_index = if name == "key" {
                0
            } else if name == "value" {
                1
            } else {
                return plan_err!(
                    "expected 'key' or 'value' for map column path, found '{}'",
                    name
                );
            };
            let mut fields = entries.to_vec();
            fields[target_index] = Arc::new(alter_type_field(
                &entries[target_index],
                nested_path,
                data_type,
                metadata,
                case_sensitive,
            )?);
            Ok(DataType::Map(
                Arc::new(
                    Field::new(
                        field.name().clone(),
                        DataType::Struct(Fields::from(fields)),
                        field.is_nullable(),
                    )
                    .with_metadata(field.metadata().clone()),
                ),
                *sorted,
            ))
        }
        other => plan_err!(
            "cannot resolve ALTER COLUMN TYPE path segment '{}' through {}",
            name,
            other
        ),
    }
}

pub fn identity_partition_fields(columns: &[String]) -> Vec<CatalogPartitionField> {
    columns
        .iter()
        .cloned()
        .map(|column| CatalogPartitionField {
            column,
            transform: None,
        })
        .collect()
}

pub fn alter_columns(
    columns: &mut Vec<TableColumnStatus>,
    changes: &[sail_common::table::ColumnChange<DataType>],
    case_sensitive: bool,
) -> Result<()> {
    let schema = datafusion::arrow::datatypes::Schema::new(
        columns
            .iter()
            .map(TableColumnStatus::field)
            .collect::<Vec<_>>(),
    );
    let schema = crate::column_change::alter_schema(&schema, changes, case_sensitive)?;
    replace_columns(columns, &schema);
    Ok(())
}

pub fn replace_columns(
    columns: &mut Vec<TableColumnStatus>,
    schema: &datafusion::arrow::datatypes::Schema,
) {
    *columns = schema
        .fields()
        .iter()
        .map(|field| {
            let features = crate::column_features::ColumnFeatures::from_field(field);
            let previous = columns.iter().find(|column| column.name == *field.name());
            TableColumnStatus {
                metadata: field
                    .metadata()
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
                name: field.name().clone(),
                data_type: field.data_type().clone(),
                nullable: field.is_nullable(),
                comment: field.metadata().get("comment").cloned(),
                default: features.current_default(),
                generated_always_as: features.generation_expression(),
                identity: features.identity(),
                is_partition: previous.is_some_and(|column| column.is_partition),
                is_bucket: previous.is_some_and(|column| column.is_bucket),
                is_cluster: previous.is_some_and(|column| column.is_cluster),
            }
        })
        .collect();
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::Schema;
    use datafusion_common::ScalarValue;
    use sail_common::table::ColumnChange;

    use super::*;
    use crate::column_features::ColumnFeatures;
    use crate::schema_evolution::encode_field_default;

    #[test]
    fn alter_type_replaces_uuid_marker_and_preserves_column_metadata() -> Result<()> {
        let field = Field::new("u", DataType::FixedSizeBinary(16), false).with_metadata([
            (
                crate::uuid::UUID_METADATA_KEY.to_owned(),
                UUID_EXTENSION_NAME.to_owned(),
            ),
            ("custom".to_owned(), "retained".to_owned()),
            ("PARQUET:field_id".to_owned(), "7".to_owned()),
            ("comment".to_owned(), "retained doc".to_owned()),
            (
                ColumnFeatureKey::CurrentDefault.as_str().to_owned(),
                "NULL".to_owned(),
            ),
        ]);
        let mut columns = vec![];
        replace_columns(&mut columns, &Schema::new(vec![field.clone()]));
        alter_column_type(
            &mut columns,
            &["u".into()],
            DataType::FixedSizeBinary(16),
            vec![],
            true,
        )?;
        let mut fixed = field.clone();
        fixed.metadata_mut().remove(crate::uuid::UUID_METADATA_KEY);
        assert_eq!(columns[0].field(), fixed);
        let marker = vec![(
            crate::uuid::UUID_METADATA_KEY.into(),
            UUID_EXTENSION_NAME.into(),
        )];
        alter_column_type(
            &mut columns,
            &["u".into()],
            DataType::FixedSizeBinary(16),
            marker.clone(),
            true,
        )?;
        assert_eq!(columns[0].field(), field);
        let cases = [
            (
                DataType::Struct(vec![Arc::new(field.clone())].into()),
                vec!["u".into()],
            ),
            (
                DataType::List(Arc::new(field.clone())),
                vec!["element".into()],
            ),
            (
                DataType::LargeList(Arc::new(field.clone())),
                vec!["element".into()],
            ),
            (
                DataType::Map(
                    Arc::new(Field::new(
                        "entries",
                        DataType::Struct(
                            vec![
                                Arc::new(Field::new("key", DataType::Utf8, false)),
                                Arc::new(field.clone().with_name("value")),
                            ]
                            .into(),
                        ),
                        false,
                    )),
                    false,
                ),
                vec!["value".into()],
            ),
        ];
        for (data_type, path) in cases {
            let fixed = alter_nested_data_type(
                &data_type,
                &path,
                DataType::FixedSizeBinary(16),
                &[],
                true,
            )?;
            assert!(!crate::uuid::contains_uuid(&Field::new(
                "c",
                fixed.clone(),
                true
            )));
            let restored = alter_nested_data_type(
                &fixed,
                &path,
                DataType::FixedSizeBinary(16),
                &marker,
                true,
            )?;
            assert_eq!(restored, data_type);
        }
        Ok(())
    }

    #[test]
    fn alter_type_only_removes_uuid_extension_metadata() -> Result<()> {
        for name in [UUID_EXTENSION_NAME, "parquet.variant", "other.extension"] {
            let metadata = arrow_schema::Metadata::new()
                .with(EXTENSION_TYPE_NAME_KEY, name)
                .with(EXTENSION_TYPE_METADATA_KEY, "")
                .with("custom", "retained");
            let field =
                Field::new("u", DataType::FixedSizeBinary(16), true).with_metadata(metadata);
            let mut expected = field.clone();
            if name == UUID_EXTENSION_NAME {
                expected.metadata_mut().remove(EXTENSION_TYPE_NAME_KEY);
                expected.metadata_mut().remove(EXTENSION_TYPE_METADATA_KEY);
            }
            let mut columns = vec![];
            replace_columns(&mut columns, &Schema::new(vec![field.clone()]));
            alter_column_type(
                &mut columns,
                &["u".into()],
                DataType::FixedSizeBinary(16),
                vec![],
                true,
            )?;
            assert_eq!(columns[0].field(), expected);
            assert_eq!(
                alter_type_field(&field, &[], DataType::FixedSizeBinary(16), &[], true)?,
                expected
            );
        }
        Ok(())
    }

    #[test]
    fn alter_type_to_uuid_clears_former_extension_parameters() -> Result<()> {
        let source = Field::new("u", DataType::Binary, true).with_metadata([
            (
                EXTENSION_TYPE_NAME_KEY.to_owned(),
                "geoarrow.wkb".to_owned(),
            ),
            (
                EXTENSION_TYPE_METADATA_KEY.to_owned(),
                r#"{"crs":"EPSG:4326"}"#.to_owned(),
            ),
            ("custom".to_owned(), "retained".to_owned()),
        ]);
        let expected = Field::new("u", DataType::FixedSizeBinary(16), true)
            .with_metadata([("custom".to_owned(), "retained".to_owned())])
            .with_extension_type(arrow_schema::extension::Uuid);
        let marker = vec![(EXTENSION_TYPE_NAME_KEY.into(), UUID_EXTENSION_NAME.into())];
        let mut columns = vec![];
        replace_columns(&mut columns, &Schema::new(vec![source.clone()]));
        alter_column_type(
            &mut columns,
            &["u".into()],
            DataType::FixedSizeBinary(16),
            marker.clone(),
            true,
        )?;
        assert_eq!(columns[0].field(), expected);
        let nested = DataType::Struct(vec![Arc::new(source)].into());
        let result = alter_nested_data_type(
            &nested,
            &["u".into()],
            DataType::FixedSizeBinary(16),
            &marker,
            true,
        )?;
        assert_eq!(result, DataType::Struct(vec![Arc::new(expected)].into()));
        Ok(())
    }

    #[test]
    fn alter_nested_map_handles_hive_entry_names_and_case_sensitivity() -> Result<()> {
        let hive_map = DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(
                    vec![
                        Arc::new(Field::new("keys", DataType::Int32, false)),
                        Arc::new(Field::new(
                            "values",
                            DataType::Struct(
                                vec![Arc::new(Field::new("Val", DataType::Int32, true))].into(),
                            ),
                            true,
                        )),
                    ]
                    .into(),
                ),
                false,
            )),
            false,
        );
        let widened_key =
            alter_nested_data_type(&hive_map, &["key".into()], DataType::Int64, &[], false)?;
        let widened = alter_nested_data_type(
            &widened_key,
            &["value".into(), "val".into()],
            DataType::Int64,
            &[],
            false,
        )?;
        let DataType::Map(entries, _) = &widened else {
            return plan_err!("expected map");
        };
        let DataType::Struct(kv) = entries.data_type() else {
            return plan_err!("expected entries struct");
        };
        assert_eq!(kv[0].name(), "keys");
        assert_eq!(kv[0].data_type(), &DataType::Int64);
        assert_eq!(kv[1].name(), "values");
        let DataType::Struct(inner) = kv[1].data_type() else {
            return plan_err!("expected inner struct");
        };
        assert_eq!(inner[0].name(), "Val");
        assert_eq!(inner[0].data_type(), &DataType::Int64);

        assert!(
            alter_nested_data_type(
                &hive_map,
                &["value".into(), "val".into()],
                DataType::Int64,
                &[],
                true,
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn dropped_default_is_not_restored_by_column_changes() -> Result<()> {
        let typed_default = encode_field_default(&ScalarValue::Int32(None))?;
        let field = Field::new("x", DataType::Int32, true).with_metadata([
            (
                ColumnFeatureKey::CurrentDefault.as_str().to_owned(),
                "7".to_owned(),
            ),
            (
                ColumnFeatureKey::CurrentDefaultValue.as_str().to_owned(),
                typed_default.clone(),
            ),
            ("custom".to_owned(), "retained".to_owned()),
        ]);
        let uuid = Field::new("u", DataType::FixedSizeBinary(16), true)
            .with_extension_type(arrow_schema::extension::Uuid);
        let mut columns = vec![];
        replace_columns(&mut columns, &Schema::new(vec![field, uuid.clone()]));
        let changes = [ColumnChange::Comment {
            path: vec!["x".into()],
            comment: Some("updated".into()),
        }];
        alter_columns(&mut columns, &changes, false)?;
        assert_eq!(columns[0].default.as_deref(), Some("7"));
        alter_column_default(&mut columns, &["x".into()], Some("9".into()))?;
        assert_eq!(
            ColumnFeatures::from_field(&columns[0].field())
                .current_default()
                .as_deref(),
            Some("9")
        );
        alter_column_default(&mut columns, &["x".into()], None)?;
        alter_columns(&mut columns, &changes, false)?;
        assert_eq!(columns[0].default, None);
        assert_eq!(
            columns[0].field().metadata(),
            &arrow_schema::Metadata::new()
                .with(
                    ColumnFeatureKey::CurrentDefaultValue.as_str(),
                    typed_default
                )
                .with("custom", "retained")
                .with("comment", "updated")
        );
        assert_eq!(columns[1].field(), uuid);
        Ok(())
    }

    #[test]
    fn describe_extended_metadata_renders_owner_and_omits_table_type_from_envelope() -> Result<()> {
        let status = TableStatus {
            catalog: Some("uc".to_string()),
            database: vec!["default".to_string()],
            name: "items".to_string(),
            kind: TableKind::Table {
                columns: vec![],
                comment: Some("table doc".to_string()),
                constraints: vec![],
                location: Some("s3://bucket/items".to_string()),
                format: "delta".to_string(),
                partition_by: vec![],
                sort_by: vec![],
                bucket_by: None,
                properties: vec![("custom.key".to_string(), "val".to_string())],
                is_external: false,
            },
            catalog_metadata: vec![
                ("owner".to_string(), "alice".to_string()),
                ("table_type".to_string(), "MANAGED".to_string()),
                ("table_id".to_string(), "tbl-123".to_string()),
            ],
        };

        assert_eq!(status.catalog_metadata_value("OWNER"), Some("alice"));
        assert_eq!(status.catalog_metadata_value("table_id"), Some("tbl-123"));
        assert_eq!(status.catalog_metadata_value("missing"), None);

        let redactor = crate::catalog::display::PropertyRedaction::default().compile()?;
        let rows = status.describe_extended_metadata(&redactor)?;
        assert_eq!(
            rows,
            vec![
                ("Database".to_string(), "default".to_string()),
                ("Table".to_string(), "items".to_string()),
                ("Owner".to_string(), "alice".to_string()),
                ("Type".to_string(), "MANAGED".to_string()),
                ("Provider".to_string(), "delta".to_string()),
                ("Comment".to_string(), "table doc".to_string()),
                (
                    "Table Properties".to_string(),
                    "[custom.key=val]".to_string()
                ),
                ("Location".to_string(), "s3://bucket/items".to_string()),
            ]
        );
        assert_eq!(rows.iter().filter(|(k, _)| k == "Type").count(), 1);
        Ok(())
    }
}
