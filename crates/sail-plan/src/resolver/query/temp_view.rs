// SPDX-License-Identifier: Apache-2.0

//! Temporary view table reference refresh (Spark `V2Reference` model).
//!
//! When a temporary view is created, live catalog table and lakehouse path scans in its
//! resolved `LogicalPlan` are replaced with lightweight [`ViewTableReference`] placeholders
//! (skipping explicit time-travel and bounded change-data-feed scans, which remain pinned).
//! On every read of the view, each [`ViewTableReference`] is reloaded through the reading
//! statement's shared catalog lookup cache and [`LakeSnapshotPins`], and the entire captured
//! table schema is validated against Spark's `ALLOW_NEW_TOP_LEVEL_FIELDS` rules across all
//! Arrow data types.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use datafusion::datasource::source_as_provider;
use datafusion_common::tree_node::Transformed;
use datafusion_common::{Column, TableReference};
use datafusion_expr::expr::Cast;
use datafusion_expr::{
    Expr, LogicalPlan, Projection, ScalarUDF, SubqueryAlias, TableScan, TableScanBuilder,
    TableSource, Union, lit,
};
use sail_catalog::error::CatalogError;
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::CatalogProvider;
use sail_catalog::utils::quote_name_if_needed;
use sail_common::spec::{
    SAIL_SPARK_INTERVAL_METADATA_KEY, SAIL_SPARK_UDT_METADATA_KEY, SPARK_METADATA_JSON_KEY,
};
use sail_common_datafusion::catalog::{TableKind, TableStatus};
use sail_common_datafusion::datasource::DataSourceRegistry;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakerelation::LakeRelationResolution;
use sail_common_datafusion::rename::table_provider::RenameTableProvider;
use sail_common_datafusion::variant::VARIANT_METADATA_MARKER_KEY;
use sail_function::scalar::r#struct::struct_rename::StructRename;

use super::read::{CatalogTableRead, not_format_table_error, rename_source};
use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::lakehouse::split_fqn_database_and_table;
use crate::resolver::state::{CatalogTableLookup, PlanResolverState, ViewDefinitionReads, arc_id};
use crate::shared_cte::{transform_cte_definitions_up, visit_scans};

/// The logical metadata keys that distinguish distinct logical types sharing an Arrow type.
const LOGICAL_TYPE_METADATA_KEYS: [&str; 5] = [
    SAIL_SPARK_INTERVAL_METADATA_KEY,
    SAIL_SPARK_UDT_METADATA_KEY,
    EXTENSION_TYPE_NAME_KEY,
    EXTENSION_TYPE_METADATA_KEY,
    VARIANT_METADATA_MARKER_KEY,
];

/// What a live table scan inside a temporary view reads, reloaded on every view read.
#[derive(Debug)]
pub(in crate::resolver) enum TableOrigin {
    CatalogTable(CatalogTableOrigin),
    LakePath(LakePathOrigin),
}

impl TableOrigin {
    fn read_case_sensitive(&self) -> bool {
        match self {
            Self::CatalogTable(origin) => origin.read_case_sensitive,
            Self::LakePath(origin) => origin.read_case_sensitive,
        }
    }

    fn display_name(&self) -> String {
        match self {
            Self::CatalogTable(origin) => quote_names(&origin.name),
            Self::LakePath(origin) => {
                format!("{}.`{}`", origin.format, origin.paths.join(","))
            }
        }
    }
}

/// A live read of a Delta Lake or Iceberg table by path.
#[derive(Debug)]
pub(in crate::resolver) struct LakePathOrigin {
    pub format: String,
    pub schema: Option<Schema>,
    pub options: Vec<(String, String)>,
    pub paths: Vec<String>,
    pub read_case_sensitive: bool,
}

/// A live read of a catalog table (or lake metadata relation).
pub(in crate::resolver) struct CatalogTableOrigin {
    /// Fully qualified table name: `[catalog, database..., table]`.
    pub name: Vec<String>,
    /// Set ONLY for `GlobalTemporaryView` when the catalog is session-local (e.g.
    /// `MemoryCatalogProvider`) so cross-session reads can still access that table.
    pub session_catalog: Option<Arc<dyn CatalogProvider>>,
    /// Lake metadata relation name (e.g. `"snapshots"`), if any.
    pub lake_relation: Option<String>,
    pub format: String,
    pub format_required: bool,
    pub options: Vec<(String, String)>,
    pub read_case_sensitive: bool,
}

impl std::fmt::Debug for CatalogTableOrigin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CatalogTableOrigin")
            .field("name", &self.name)
            .field(
                "session_catalog",
                &self.session_catalog.as_ref().map(|p| p.get_name()),
            )
            .field("lake_relation", &self.lake_relation)
            .field("format", &self.format)
            .field("format_required", &self.format_required)
            .field("options", &self.options)
            .field("read_case_sensitive", &self.read_case_sensitive)
            .finish()
    }
}

/// Returns whether read options specify format-agnostic time travel.
pub(super) fn has_time_travel_option(options: &[(String, String)]) -> bool {
    options.iter().any(|(key, _)| {
        key.eq_ignore_ascii_case("versionAsOf")
            || key.eq_ignore_ascii_case("version_as_of")
            || key.eq_ignore_ascii_case("timestampAsOf")
            || key.eq_ignore_ascii_case("timestamp_as_of")
    })
}

/// Placeholder `TableSource` stored in a temporary view's `LogicalPlan` in place of a live
/// table scan, analogous to Spark's `V2Reference`.
#[derive(Debug)]
struct ViewTableReference {
    /// Projected scan output schema expected by parent nodes in the stored plan.
    schema: SchemaRef,
    /// Full captured table schema (pre-rename, pre-projection) for whole-schema validation.
    table: SchemaRef,
    /// Column indices in `table` projected by this scan.
    columns: Vec<usize>,
    origin: Arc<TableOrigin>,
}

impl TableSource for ViewTableReference {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

impl ViewTableReference {
    fn try_from_scan(scan: &TableScan) -> Option<&Self> {
        scan.source.downcast_ref::<Self>()
    }

    fn store(scan: TableScan, origin: &Arc<TableOrigin>) -> datafusion_common::Result<TableScan> {
        let schema = scan.source.schema();
        // If duplicate column names were disambiguated via `RenameTableProvider`, capture
        // the underlying table schema for validation while preserving the renamed `schema`.
        let table_schema = source_as_provider(&scan.source)
            .ok()
            .and_then(|provider| {
                provider
                    .downcast_ref::<RenameTableProvider>()
                    .map(|rename| rename.inner().schema())
            })
            .unwrap_or_else(|| Arc::clone(&schema));
        let (projected_schema, columns) = match &scan.projection {
            Some(projection) => (Arc::new(schema.project(projection)?), projection.clone()),
            None => (schema, (0..table_schema.fields().len()).collect()),
        };
        let reference = Arc::new(Self {
            schema: projected_schema,
            table: table_schema,
            columns,
            origin: Arc::clone(origin),
        });
        TableScanBuilder::new(scan.table_name, reference)
            .with_filters(scan.filters)
            .with_fetch(scan.fetch)
            .build()
    }

    /// Binds reloaded table `sources` into a `LogicalPlan` whose output schema matches
    /// `self.schema` exactly (same field names, qualifiers, types, nullability, and metadata),
    /// so parent nodes in the stored plan require no schema recomputation.
    fn bind_sources(
        &self,
        sources: Vec<Arc<dyn TableSource>>,
        matched: &[(usize, bool)],
        table_name: TableReference,
        filters: Vec<Expr>,
        fetch: Option<usize>,
    ) -> PlanResult<LogicalPlan> {
        // Compute a sorted, deduplicated projection for every underlying TableProvider scan.
        let mut scan_positions: Vec<usize> = self.columns.iter().map(|&i| matched[i].0).collect();
        scan_positions.sort_unstable();
        scan_positions.dedup();
        let scan_projection = if sources
            .first()
            .is_some_and(|s| scan_positions.len() == s.schema().fields().len())
        {
            None
        } else {
            Some(scan_positions.clone())
        };

        let mut scans = Vec::with_capacity(sources.len());
        let mut scan_output_schema: Option<SchemaRef> = None;
        for source in sources {
            let scan = TableScanBuilder::new(table_name.clone(), source)
                .with_projection(scan_projection.clone())
                .with_filters(filters.clone())
                .with_fetch(fetch)
                .build()?;
            if scan_output_schema.is_none() {
                scan_output_schema = Some(Arc::clone(scan.projected_schema.inner()));
            }
            scans.push(LogicalPlan::TableScan(scan));
        }

        let base = if scans.len() == 1 {
            scans
                .pop()
                .ok_or_else(|| PlanError::internal("empty scans"))?
        } else {
            let inputs = scans.into_iter().map(Arc::new).collect();
            LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
                Arc::new(LogicalPlan::Union(Union::try_new(inputs)?)),
                table_name.clone(),
            )?)
        };

        let scan_schema = scan_output_schema
            .ok_or_else(|| PlanError::internal("no table sources for temporary view"))?;
        // Fast path: the scan already produces the exact stored columns in order with matching
        // names, types, nullability, and client-visible Spark metadata.
        let exact_match = self.columns.len() == scan_positions.len()
            && self
                .columns
                .iter()
                .zip(scan_positions.iter())
                .enumerate()
                .all(|(idx, (&orig_col, &pos))| {
                    let (matched_pos, needs_cast) = matched[orig_col];
                    if matched_pos != pos || needs_cast {
                        return false;
                    }
                    let stored = self.schema.field(idx);
                    let current = scan_schema.field(idx);
                    stored.name() == current.name()
                        && stored.data_type() == current.data_type()
                        && stored.is_nullable() == current.is_nullable()
                        && stored.metadata().get(SPARK_METADATA_JSON_KEY)
                            == current.metadata().get(SPARK_METADATA_JSON_KEY)
                });
        if exact_match {
            return Ok(base);
        }

        let qualifier = Some(table_name);
        let expressions = self
            .columns
            .iter()
            .enumerate()
            .map(|(idx, &orig_col)| {
                let (matched_pos, needs_cast) = matched[orig_col];
                let scan_idx = scan_positions
                    .binary_search(&matched_pos)
                    .map_err(|_| PlanError::internal("missing projected column in view scan"))?;
                let stored = self.schema.field(idx);
                let current = scan_schema.field(scan_idx);
                let col_expr = Expr::Column(Column::new(qualifier.clone(), current.name().clone()));
                let metadata_differs = stored.metadata().get(SPARK_METADATA_JSON_KEY)
                    != current.metadata().get(SPARK_METADATA_JSON_KEY);
                if !needs_cast && stored.data_type() == current.data_type() {
                    if metadata_differs {
                        Ok(replace_view_column_metadata(
                            col_expr,
                            stored,
                            qualifier.clone(),
                        ))
                    } else {
                        Ok(col_expr.alias_qualified(qualifier.clone(), stored.name()))
                    }
                } else {
                    Ok(cast_view_column(col_expr, current.data_type(), stored)
                        .alias_qualified_with_metadata(
                            qualifier.clone(),
                            stored.name(),
                            Some(stored.metadata().into()),
                        ))
                }
            })
            .collect::<PlanResult<Vec<_>>>()?;
        Ok(LogicalPlan::Projection(Projection::try_new(
            expressions,
            Arc::new(base),
        )?))
    }
}

/// Replaces top-level field metadata on a column whose data type already matches `stored`.
///
/// Uses an explicit-field `Expr::Cast` (which is zero-copy when `from == to` and replaces
/// target metadata verbatim—including clearing absent keys—across optimizer passes), falling
/// back to [`StructRename`] for structs with duplicate field names where DataFusion's
/// name-based struct cast validator would reject identical types.
fn replace_view_column_metadata(
    expr: Expr,
    stored: &Field,
    qualifier: Option<TableReference>,
) -> Expr {
    let to = stored.data_type();
    if &unique_struct_field_names(to) != to {
        return ScalarUDF::new_from_impl(StructRename::new(to.clone()))
            .call(vec![expr])
            .alias_qualified_with_metadata(
                qualifier,
                stored.name(),
                Some(stored.metadata().into()),
            );
    }
    let cast_field_name = if stored.name().is_empty() {
        "__sail_view_cast"
    } else {
        stored.name()
    };
    Expr::Cast(Cast::new_from_field(
        Box::new(expr),
        Arc::new(
            Field::new(cast_field_name, to.clone(), stored.is_nullable())
                .with_metadata(stored.metadata().clone()),
        ),
    ))
    .alias_qualified(qualifier, stored.name())
}

/// Casts/renames a reloaded column to `stored`, using [`StructRename`] when nested
/// struct/list/map field names or metadata changed (since DataFusion's `Expr::Cast`
/// matches struct fields by exact case).
fn cast_view_column(expr: Expr, from: &DataType, stored: &Field) -> Expr {
    let to = stored.data_type();
    if from == to {
        return expr;
    }
    let renamed_direct = build_view_rename_target_type(from, to);
    if &renamed_direct == to {
        return ScalarUDF::new_from_impl(StructRename::new(to.clone())).call(vec![expr]);
    }
    let target = unique_struct_field_names(to);
    let renamed_type = if &target == to {
        renamed_direct
    } else {
        build_view_rename_target_type(from, &target)
    };
    let prepare_for_cast = &target != to && renamed_type != target;
    let renamed = if &renamed_type != from || prepare_for_cast {
        let arguments = if prepare_for_cast {
            vec![expr, lit(true)]
        } else {
            vec![expr]
        };
        ScalarUDF::new_from_impl(StructRename::new(renamed_type.clone())).call(arguments)
    } else {
        expr
    };
    let converted = if renamed_type == target {
        renamed
    } else {
        // Avoid DataFusion's `is_type_only` cast shortcut (triggered when the target field has
        // an empty name, is nullable, and has empty metadata), which would propagate source
        // metadata instead of replacing it with `stored.metadata()`.
        let cast_field_name = if stored.name().is_empty() {
            "__sail_view_cast"
        } else {
            stored.name()
        };
        Expr::Cast(Cast::new_from_field(
            Box::new(renamed),
            Arc::new(
                Field::new(cast_field_name, target.clone(), stored.is_nullable())
                    .with_metadata(stored.metadata().clone()),
            ),
        ))
    };
    if &target != to {
        ScalarUDF::new_from_impl(StructRename::new(to.clone())).call(vec![converted])
    } else {
        converted
    }
}

fn unique_struct_field_names(data_type: &DataType) -> DataType {
    let nested = |field: &Arc<Field>| {
        Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(unique_struct_field_names(field.data_type())),
        )
    };
    match data_type {
        DataType::Struct(fields) => {
            let mut names = HashSet::new();
            let duplicate = fields.iter().any(|field| !names.insert(field.name()));
            DataType::Struct(
                fields
                    .iter()
                    .enumerate()
                    .map(|(index, field)| {
                        let field = nested(field);
                        if duplicate {
                            Arc::new(
                                field
                                    .as_ref()
                                    .clone()
                                    .with_name(format!("__sail_view_cast_{index}")),
                            )
                        } else {
                            field
                        }
                    })
                    .collect(),
            )
        }
        DataType::List(field) => DataType::List(nested(field)),
        DataType::LargeList(field) => DataType::LargeList(nested(field)),
        DataType::FixedSizeList(field, size) => DataType::FixedSizeList(nested(field), *size),
        DataType::Map(field, sorted) => DataType::Map(nested(field), *sorted),
        _ => data_type.clone(),
    }
}

/// Builds a target type for [`StructRename`] with `to`'s nested field names/metadata
/// and `from`'s leaf data types.
fn build_view_rename_target_type(from: &DataType, to: &DataType) -> DataType {
    let rename_field = |src: &Field, tgt: &Field| {
        Arc::new(
            Field::new(
                tgt.name(),
                build_view_rename_target_type(src.data_type(), tgt.data_type()),
                tgt.is_nullable(),
            )
            .with_metadata(tgt.metadata().clone()),
        )
    };
    match (from, to) {
        (DataType::Struct(src_fields), DataType::Struct(tgt_fields))
            if src_fields.len() == tgt_fields.len() =>
        {
            let fields: Fields = src_fields
                .iter()
                .zip(tgt_fields.iter())
                .map(|(src, tgt)| rename_field(src, tgt))
                .collect();
            DataType::Struct(fields)
        }
        (DataType::List(src), DataType::List(tgt)) => DataType::List(rename_field(src, tgt)),
        (DataType::LargeList(src), DataType::LargeList(tgt)) => {
            DataType::LargeList(rename_field(src, tgt))
        }
        (DataType::FixedSizeList(src, sa), DataType::FixedSizeList(tgt, sb)) if sa == sb => {
            DataType::FixedSizeList(rename_field(src, tgt), *sa)
        }
        (DataType::Map(src, sa), DataType::Map(tgt, sb)) if sa == sb => {
            DataType::Map(rename_field(src, tgt), *sa)
        }
        _ => from.clone(),
    }
}

fn transform_view_plan_up(
    plan: LogicalPlan,
    map_node: &mut dyn FnMut(LogicalPlan) -> datafusion_common::Result<Transformed<LogicalPlan>>,
) -> datafusion_common::Result<LogicalPlan> {
    let mut next_index = 0usize;
    transform_cte_definitions_up(
        plan,
        &mut || {
            let id = next_index;
            next_index += 1;
            id
        },
        &mut |_| {},
        map_node,
    )
}

impl PlanResolver<'_> {
    /// Replaces recorded live catalog/path table scans (and Glue multi-scan `Union` groups)
    /// in a temporary view's resolved plan with [`ViewTableReference`] placeholders.
    pub(in crate::resolver) fn store_view_plan(
        plan: LogicalPlan,
        reads: &ViewDefinitionReads,
    ) -> PlanResult<LogicalPlan> {
        if reads.is_empty() {
            return Ok(plan);
        }
        let plan = transform_view_plan_up(plan, &mut |node| match node {
            LogicalPlan::Union(union) => {
                if let Some(LogicalPlan::TableScan(first_scan)) =
                    union.inputs.first().map(Arc::as_ref)
                    && let Some((origin, Some(group_id))) = reads.get(&first_scan.source)
                    && union.inputs[1..].iter().all(|input| {
                        matches!(
                            input.as_ref(),
                            LogicalPlan::TableScan(scan)
                                if matches!(reads.get(&scan.source), Some((_, Some(id))) if id == group_id)
                        )
                    })
                {
                    let stored = ViewTableReference::store(first_scan.clone(), origin)?;
                    return Ok(Transformed::yes(LogicalPlan::TableScan(stored)));
                }
                Ok(Transformed::no(LogicalPlan::Union(union)))
            }
            LogicalPlan::TableScan(scan) => {
                if let Some((origin, None)) = reads.get(&scan.source) {
                    let stored = ViewTableReference::store(scan, origin)?;
                    return Ok(Transformed::yes(LogicalPlan::TableScan(stored)));
                }
                Ok(Transformed::no(LogicalPlan::TableScan(scan)))
            }
            other => Ok(Transformed::no(other)),
        })?;
        Ok(plan)
    }

    /// Reloads all [`ViewTableReference`] scans in a stored temporary view plan through the
    /// reading statement's shared lookup cache and snapshot pins, validating the entire
    /// captured table schema under Spark's `ALLOW_NEW_TOP_LEVEL_FIELDS` rules.
    pub(super) async fn resolve_stored_view_plan(
        &self,
        plan: &LogicalPlan,
        view: &TableStatus,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let mut refs: Vec<(usize, Arc<dyn TableSource>)> = vec![];
        let mut seen = HashSet::new();
        visit_scans(plan, &mut |scan| {
            if ViewTableReference::try_from_scan(scan).is_some() {
                let key = arc_id(&scan.source);
                if seen.insert(key) {
                    refs.push((key, Arc::clone(&scan.source)));
                }
            }
            Ok(())
        })?;

        if refs.is_empty() {
            return if self.share_ctes {
                self.renew_shared_cte_definitions(
                    plan.clone(),
                    &mut |node| Ok(Transformed::no(node)),
                    state,
                )
            } else {
                Self::inline_shared_cte_references(plan.clone())
            };
        }

        type BoundViewSources = (Vec<Arc<dyn TableSource>>, Vec<(usize, bool)>);
        let mut bound_data: HashMap<usize, BoundViewSources> = HashMap::with_capacity(refs.len());
        for (key, source) in refs {
            let reference = source
                .downcast_ref::<ViewTableReference>()
                .ok_or_else(|| PlanError::internal("expected ViewTableReference"))?;
            let sources = match reference.origin.as_ref() {
                TableOrigin::CatalogTable(origin) => {
                    self.reload_catalog_table_origin(origin, view, state)
                        .await?
                }
                TableOrigin::LakePath(origin) => {
                    vec![self.create_path_source(origin, true, state).await?]
                }
            };
            let current_schema = sources
                .first()
                .ok_or_else(|| PlanError::internal("no table sources returned for view"))?
                .schema();
            let matched = validate_table_schema(
                &reference.table,
                &current_schema,
                reference.origin.read_case_sensitive(),
                view,
                &reference.origin,
            )?;
            let duplicate_names = {
                let mut seen = HashSet::new();
                current_schema
                    .fields()
                    .iter()
                    .any(|f| !seen.insert(f.name()))
                    .then(|| state.register_fields(current_schema.fields()))
            };
            let bound_sources = match &duplicate_names {
                Some(names) => sources
                    .into_iter()
                    .map(|s| rename_source(&s, names.clone()))
                    .collect::<PlanResult<Vec<_>>>()?,
                None => sources,
            };
            if let Some(reads) = state.view_definition_mut() {
                let effective_origin = if reads.is_global() {
                    let manager = self.ctx.extension::<CatalogManager>()?;
                    effective_origin_for_outer_global_view(&reference.origin, &manager)?
                } else {
                    Arc::clone(&reference.origin)
                };
                let group_id = (bound_sources.len() > 1).then(|| reads.next_group_id());
                for bound in &bound_sources {
                    reads.record_table_origin(bound, Arc::clone(&effective_origin), group_id);
                }
            }
            bound_data.insert(key, (bound_sources, matched));
        }

        let mut bind_error: Option<PlanError> = None;
        let mut map_node =
            |node: LogicalPlan| -> datafusion_common::Result<Transformed<LogicalPlan>> {
                let LogicalPlan::TableScan(scan) = node else {
                    return Ok(Transformed::no(node));
                };
                let key = arc_id(&scan.source);
                let Some((sources, matched)) = bound_data.get(&key) else {
                    return Ok(Transformed::no(LogicalPlan::TableScan(scan)));
                };
                let Some(reference) = scan.source.downcast_ref::<ViewTableReference>() else {
                    return Ok(Transformed::no(LogicalPlan::TableScan(scan)));
                };
                match reference.bind_sources(
                    sources.clone(),
                    matched,
                    scan.table_name,
                    scan.filters,
                    scan.fetch,
                ) {
                    Ok(bound) => Ok(Transformed::yes(bound)),
                    Err(e) => {
                        bind_error = Some(e);
                        Err(datafusion_common::DataFusionError::Internal(
                            "failed to bind view table sources".to_string(),
                        ))
                    }
                }
            };

        let result = if self.share_ctes {
            self.renew_shared_cte_definitions(plan.clone(), &mut map_node, state)
        } else {
            transform_view_plan_up(plan.clone(), &mut map_node)
                .map_err(PlanError::from)
                .and_then(Self::inline_shared_cte_references)
        };
        if let Some(error) = bind_error {
            return Err(error);
        }
        result
    }

    async fn reload_catalog_table_origin(
        &self,
        origin: &CatalogTableOrigin,
        view: &TableStatus,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<Arc<dyn TableSource>>> {
        let manager = self.ctx.extension::<CatalogManager>()?;
        // For GlobalTemporaryView over a session-local catalog (e.g. MemoryCatalogProvider):
        // if read in the same session, go through `manager` to share the outer statement's
        // lookup cache & snapshot pins; if read in another session, query the captured provider.
        let other_session_catalog = match (&origin.session_catalog, origin.name.first()) {
            (Some(provider), Some(catalog))
                if !manager.is_same_catalog_provider(catalog, provider)? =>
            {
                Some(provider)
            }
            (Some(provider), None) => Some(provider),
            _ => None,
        };
        let lookup = match other_session_catalog {
            Some(provider) => {
                Self::lookup_session_catalog_table(provider, &origin.name, state).await
            }
            None => Self::lookup_catalog_object(&manager, origin.name.clone(), state).await,
        };
        let lookup = match lookup {
            Ok(lookup) => lookup,
            Err(CatalogError::NotFound(object, _)) => {
                return Err(CatalogError::NotFound(
                    object,
                    format!(
                        "[TABLE_OR_VIEW_NOT_FOUND] The table {} referenced by temporary view {} cannot be found.",
                        quote_names(&origin.name),
                        quote_name_if_needed(&view.name),
                    ),
                )
                .into());
            }
            Err(error) => return Err(error.into()),
        };
        let (status, resolved) = lookup.as_ref();
        let TableKind::Table { format, .. } = &status.kind else {
            return Err(PlanError::AnalysisError(format!(
                "The table {} referenced by temporary view {} is no longer a table.",
                quote_names(&origin.name),
                quote_name_if_needed(&view.name),
            )));
        };
        if origin.format_required && !format.eq_ignore_ascii_case(&origin.format) {
            return Err(not_format_table_error(
                &origin.name.join("."),
                &origin.format,
            ));
        }
        let lake_relation = match &origin.lake_relation {
            Some(name) => {
                let relation = self
                    .ctx
                    .extension::<DataSourceRegistry>()?
                    .get_lake_source_if_supported(format)?
                    .and_then(|x| x.relation_provider())
                    .and_then(|provider| match provider.resolve_relation(name) {
                        LakeRelationResolution::Supported(relation) => Some((provider, relation)),
                        _ => None,
                    });
                let Some(relation) = relation else {
                    return Err(PlanError::AnalysisError(format!(
                        "[TABLE_OR_VIEW_NOT_FOUND] The table relation {} referenced by temporary view {} cannot be found.",
                        quote_name_if_needed(name),
                        quote_name_if_needed(&view.name),
                    )));
                };
                Some(relation)
            }
            None => None,
        };
        self.resolve_catalog_table_sources(
            CatalogTableRead {
                status,
                resolved: resolved.as_ref(),
                table_reference: &origin.name,
                options: &origin.options,
                temporal_options: &[],
                read_case_sensitive: origin.read_case_sensitive,
                session_catalog: other_session_catalog,
                lake_relation,
            },
            state,
        )
        .await
    }

    async fn lookup_session_catalog_table(
        provider: &Arc<dyn CatalogProvider>,
        name: &[String],
        state: &mut PlanResolverState,
    ) -> Result<CatalogTableLookup, CatalogError> {
        let catalog_id = Some(arc_id(provider));
        if let Some(lookup) = state.get_catalog_table_lookup(catalog_id, name) {
            return Ok(lookup);
        }
        let (database, table) = split_fqn_database_and_table(name)?;
        let request = Self::catalog_table_lookup_request(name);
        let (status, resolved) = provider
            .get_lakehouse_table(&database, table, request)
            .await?;
        Ok(state.share_catalog_table(catalog_id, name.to_vec(), status, resolved))
    }
}

fn effective_origin_for_outer_global_view(
    origin: &Arc<TableOrigin>,
    manager: &CatalogManager,
) -> PlanResult<Arc<TableOrigin>> {
    if let TableOrigin::CatalogTable(cat) = origin.as_ref()
        && cat.session_catalog.is_none()
        && let Some(catalog_name) = cat.name.first()
        && let Some(provider) = manager.session_local_catalog_provider(catalog_name)?
    {
        return Ok(Arc::new(TableOrigin::CatalogTable(CatalogTableOrigin {
            name: cat.name.clone(),
            session_catalog: Some(provider),
            lake_relation: cat.lake_relation.clone(),
            format: cat.format.clone(),
            format_required: cat.format_required,
            options: cat.options.clone(),
            read_case_sensitive: cat.read_case_sensitive,
        })));
    }
    Ok(Arc::clone(origin))
}

/// Validates the entire captured table schema against `current` using Spark's
/// `ALLOW_NEW_TOP_LEVEL_FIELDS` rules across all Arrow data types.
/// Returns `(current_col_index, needs_cast)` for each column in `stored`.
fn validate_table_schema(
    stored: &Schema,
    current: &Schema,
    case_sensitive: bool,
    view: &TableStatus,
    origin: &TableOrigin,
) -> PlanResult<Vec<(usize, bool)>> {
    if stored.fields() == current.fields() {
        return Ok((0..stored.fields().len()).map(|i| (i, false)).collect());
    }
    let mut changes = Vec::new();
    let matches = match_fields(stored.fields(), current.fields(), case_sensitive);
    let mut result = Vec::with_capacity(stored.fields().len());
    let mut path = Vec::new();
    for (field, found) in stored.fields().iter().zip(matches) {
        match found {
            FieldMatch::Found(pos) => {
                let current_field = current.field(pos);
                let needs_cast = if field.as_ref() == current_field {
                    false
                } else {
                    path.clear();
                    path.push(field.name().clone());
                    validate_field(
                        field,
                        current_field,
                        case_sensitive,
                        false,
                        true,
                        &mut path,
                        &mut changes,
                    )
                };
                result.push((pos, needs_cast));
            }
            FieldMatch::Missing => {
                changes.push(format!("{} has been removed", quote_names([field.name()])));
            }
            FieldMatch::Several(positions) => {
                let names: Vec<_> = positions
                    .iter()
                    .map(|&i| current.field(i).name().as_str())
                    .collect();
                changes.push(format!(
                    "{} matches more than one field: [{}]",
                    quote_names([field.name()]),
                    names.join(", ")
                ));
            }
        }
    }
    if !changes.is_empty() {
        let view_name = quote_names(view.database.iter().chain(std::iter::once(&view.name)));
        let details = changes
            .iter()
            .map(|c| format!("- {c}"))
            .collect::<Vec<_>>()
            .join("\n");
        return Err(PlanError::AnalysisError(format!(
            concat!(
                "[INCOMPATIBLE_COLUMN_CHANGES_AFTER_VIEW_WITH_PLAN_CREATION] View {view_name} plan ",
                "references table {table} whose data columns changed since the view plan was ",
                "initially captured.\nColumn changes:\n{details}\nThis indicates the table has ",
                "evolved and the view based on the plan must be recreated."
            ),
            view_name = view_name,
            table = origin.display_name(),
            details = details,
        )));
    }
    Ok(result)
}

fn validate_field(
    stored: &Field,
    current: &Field,
    case_sensitive: bool,
    is_nested: bool,
    allow_struct_rename: bool,
    path: &mut Vec<String>,
    changes: &mut Vec<String>,
) -> bool {
    if stored == current {
        return false;
    }
    if stored.is_nullable() != current.is_nullable() {
        changes.push(format!(
            "{} nullability has changed",
            quote_names(path.as_slice())
        ));
    }
    validate_logical_metadata(stored, current, path, changes);
    let needs_cast = validate_data_type(
        stored.data_type(),
        current.data_type(),
        case_sensitive,
        allow_struct_rename,
        path,
        changes,
    );
    needs_cast
        || (is_nested
            && stored.metadata().get(SPARK_METADATA_JSON_KEY)
                != current.metadata().get(SPARK_METADATA_JSON_KEY))
}

fn validate_logical_metadata(
    stored: &Field,
    current: &Field,
    path: &[String],
    changes: &mut Vec<String>,
) {
    for key in LOGICAL_TYPE_METADATA_KEYS {
        if stored.metadata().get(key) != current.metadata().get(key) {
            changes.push(format!(
                "{} logical type metadata ({key}) has changed",
                quote_names(path)
            ));
        }
    }
}

fn is_compatible_string_storage(a: &DataType, b: &DataType) -> bool {
    matches!(
        (a, b),
        (
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        ) | (
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView,
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView
        )
    )
}

fn validate_data_type(
    stored: &DataType,
    current: &DataType,
    case_sensitive: bool,
    allow_struct_rename: bool,
    path: &mut Vec<String>,
    changes: &mut Vec<String>,
) -> bool {
    if stored == current {
        return false;
    }
    match (stored, current) {
        (a, b) if is_compatible_string_storage(a, b) => true,
        (DataType::Struct(a), DataType::Struct(b)) => {
            let matches = match_fields(a, b, case_sensitive);
            let mut claimed = vec![false; b.len()];
            let mut needs_cast = false;
            for (i, (field, found)) in a.iter().zip(matches).enumerate() {
                path.push(field.name().clone());
                match found {
                    FieldMatch::Found(j) => {
                        claimed[j] = true;
                        if j != i {
                            changes.push(format!(
                                "{} field position has changed",
                                quote_names(path.as_slice())
                            ));
                        }
                        if field.name() != b[j].name() {
                            if allow_struct_rename {
                                needs_cast = true;
                            } else {
                                changes.push(format!(
                                    "{} field name has changed from {} to {}",
                                    quote_names(path.as_slice()),
                                    field.name(),
                                    b[j].name()
                                ));
                            }
                        }
                        needs_cast |= validate_field(
                            field,
                            &b[j],
                            case_sensitive,
                            true,
                            allow_struct_rename,
                            path,
                            changes,
                        );
                    }
                    FieldMatch::Missing => {
                        changes.push(format!("{} has been removed", quote_names(path.as_slice())));
                    }
                    FieldMatch::Several(positions) => {
                        let names: Vec<_> =
                            positions.iter().map(|&p| b[p].name().as_str()).collect();
                        changes.push(format!(
                            "{} matches more than one field: [{}]",
                            quote_names(path.as_slice()),
                            names.join(", ")
                        ));
                    }
                }
                path.pop();
            }
            for (j, field) in b.iter().enumerate() {
                if !claimed[j] {
                    path.push(field.name().clone());
                    changes.push(format!(
                        "nested field {} has been added",
                        quote_names(path.as_slice())
                    ));
                    path.pop();
                }
            }
            needs_cast
        }
        (DataType::List(a), DataType::List(b))
        | (DataType::LargeList(a), DataType::LargeList(b)) => validate_container_child(
            a,
            b,
            "element",
            case_sensitive,
            allow_struct_rename,
            path,
            changes,
        ),
        (DataType::ListView(a), DataType::ListView(b))
        | (DataType::LargeListView(a), DataType::LargeListView(b)) => {
            validate_container_child(a, b, "element", case_sensitive, false, path, changes)
        }
        (DataType::FixedSizeList(a, sa), DataType::FixedSizeList(b, sb)) if sa == sb => {
            validate_container_child(
                a,
                b,
                "element",
                case_sensitive,
                allow_struct_rename,
                path,
                changes,
            )
        }
        (DataType::Map(a, sa), DataType::Map(b, sb)) if sa == sb => {
            path.push("entries".to_string());
            if a.is_nullable() != b.is_nullable() {
                changes.push(format!(
                    "{} nullability has changed",
                    quote_names(path.as_slice())
                ));
            }
            validate_logical_metadata(a, b, path, changes);
            path.pop();
            let mut needs_cast = a.name() != b.name()
                || a.metadata().get(SPARK_METADATA_JSON_KEY)
                    != b.metadata().get(SPARK_METADATA_JSON_KEY);
            match (a.data_type(), b.data_type()) {
                (DataType::Struct(af), DataType::Struct(bf)) if af.len() == 2 && bf.len() == 2 => {
                    if af[0].name() != bf[0].name() || af[1].name() != bf[1].name() {
                        needs_cast = true;
                    }
                    path.push("key".to_string());
                    needs_cast |= validate_field(
                        &af[0],
                        &bf[0],
                        case_sensitive,
                        true,
                        allow_struct_rename,
                        path,
                        changes,
                    );
                    path.pop();
                    path.push("value".to_string());
                    needs_cast |= validate_field(
                        &af[1],
                        &bf[1],
                        case_sensitive,
                        true,
                        allow_struct_rename,
                        path,
                        changes,
                    );
                    path.pop();
                }
                _ => {
                    changes.push(format!(
                        "{} type has changed from {stored} to {current}",
                        quote_names(path.as_slice())
                    ));
                }
            }
            needs_cast
        }
        (DataType::Dictionary(ka, va), DataType::Dictionary(kb, vb)) if ka == kb => {
            validate_data_type(va, vb, case_sensitive, false, path, changes)
        }
        (DataType::RunEndEncoded(ra, va), DataType::RunEndEncoded(rb, vb)) if ra == rb => {
            let before_changes = changes.len();
            if va.name() != vb.name() {
                changes.push(format!(
                    "{} values field name has changed from {} to {}",
                    quote_names(path.as_slice()),
                    va.name(),
                    vb.name()
                ));
            }
            path.push("values".to_string());
            let _ = validate_field(va, vb, case_sensitive, true, false, path, changes);
            path.pop();
            // `stored != current` was checked above; Arrow cannot cast RunEndEncoded, so any
            // remaining difference (including nested non-Spark metadata) must be rejected here.
            if changes.len() == before_changes {
                changes.push(format!(
                    "{} type has changed from {stored} to {current}",
                    quote_names(path.as_slice())
                ));
            }
            false
        }
        (DataType::Union(af, am), DataType::Union(bf, bm)) if am == bm && af.len() == bf.len() => {
            let before_changes = changes.len();
            for ((ta, fa), (tb, fb)) in af.iter().zip(bf.iter()) {
                if ta != tb || fa.name() != fb.name() {
                    changes.push(format!(
                        "{} union member has changed from ({ta}, {}) to ({tb}, {})",
                        quote_names(path.as_slice()),
                        fa.name(),
                        fb.name()
                    ));
                } else {
                    path.push(fa.name().clone());
                    let _ = validate_field(fa, fb, case_sensitive, true, false, path, changes);
                    path.pop();
                }
            }
            // `stored != current` was checked above; Arrow cannot cast Union, so any
            // remaining difference (including nested non-Spark metadata) must be rejected here.
            if changes.len() == before_changes {
                changes.push(format!(
                    "{} type has changed from {stored} to {current}",
                    quote_names(path.as_slice())
                ));
            }
            false
        }
        _ => {
            changes.push(format!(
                "{} type has changed from {stored} to {current}",
                quote_names(path.as_slice())
            ));
            false
        }
    }
}

fn validate_container_child(
    stored: &Field,
    current: &Field,
    label: &str,
    case_sensitive: bool,
    allow_struct_rename: bool,
    path: &mut Vec<String>,
    changes: &mut Vec<String>,
) -> bool {
    path.push(label.to_string());
    let mut needs_cast = stored.name() != current.name();
    needs_cast |= validate_field(
        stored,
        current,
        case_sensitive,
        true,
        allow_struct_rename,
        path,
        changes,
    );
    path.pop();
    needs_cast
}

#[derive(Debug, PartialEq, Eq)]
enum FieldMatch {
    Found(usize),
    Missing,
    Several(Vec<usize>),
}

fn match_fields(stored: &Fields, current: &Fields, case_sensitive: bool) -> Vec<FieldMatch> {
    let mut stored_exact_counts: HashMap<&str, usize> = HashMap::with_capacity(stored.len());
    for field in stored {
        *stored_exact_counts
            .entry(field.name().as_str())
            .or_default() += 1;
    }
    let mut exact: HashMap<&str, VecDeque<usize>> = HashMap::with_capacity(current.len());
    for (i, field) in current.iter().enumerate() {
        exact.entry(field.name().as_str()).or_default().push_back(i);
    }
    let mut claimed = vec![false; current.len()];
    let mut matches: Vec<FieldMatch> = stored
        .iter()
        .map(|field| {
            let name = field.name().as_str();
            let stored_count = stored_exact_counts[name];
            match exact.get_mut(name) {
                Some(positions) if positions.len() > stored_count => {
                    FieldMatch::Several(positions.iter().copied().collect())
                }
                Some(positions) => match positions.pop_front() {
                    Some(i) => {
                        claimed[i] = true;
                        FieldMatch::Found(i)
                    }
                    None => FieldMatch::Missing,
                },
                None => FieldMatch::Missing,
            }
        })
        .collect();
    if case_sensitive {
        return matches;
    }
    let mut unmatched: HashMap<String, Vec<usize>> = HashMap::new();
    for (i, field) in stored.iter().enumerate() {
        if matches[i] == FieldMatch::Missing {
            unmatched
                .entry(field.name().to_lowercase())
                .or_default()
                .push(i);
        }
    }
    if unmatched.is_empty() {
        return matches;
    }
    let mut unclaimed: HashMap<String, Vec<usize>> = HashMap::new();
    for (i, field) in current.iter().enumerate() {
        if !claimed[i] {
            unclaimed
                .entry(field.name().to_lowercase())
                .or_default()
                .push(i);
        }
    }
    for (name, fields) in unmatched {
        let candidates = unclaimed.remove(&name).unwrap_or_default();
        if candidates.len() > fields.len() {
            for i in fields {
                matches[i] = FieldMatch::Several(candidates.clone());
            }
        } else {
            for (i, candidate) in fields.into_iter().zip(candidates) {
                matches[i] = FieldMatch::Found(candidate);
            }
        }
    }
    matches
}

fn quote_names<S: AsRef<str>>(names: impl IntoIterator<Item = S>) -> String {
    names
        .into_iter()
        .map(|name| quote_name_if_needed(name.as_ref()))
        .collect::<Vec<_>>()
        .join(".")
}

#[cfg(test)]
mod tests {
    use arrow_schema::{IntervalUnit, TimeUnit, UnionFields, UnionMode};

    use super::*;

    fn map_type(
        entries_name: &str,
        entries_nullable: bool,
        key_name: &str,
        key_type: DataType,
        val_name: &str,
        val_type: DataType,
        val_nullable: bool,
        keys_sorted: bool,
    ) -> DataType {
        DataType::Map(
            Arc::new(Field::new(
                entries_name,
                DataType::Struct(Fields::from(vec![
                    Field::new(key_name, key_type, false),
                    Field::new(val_name, val_type, val_nullable),
                ])),
                entries_nullable,
            )),
            keys_sorted,
        )
    }

    fn union_type(ids: Vec<i8>, fields: Vec<Field>, mode: UnionMode) -> PlanResult<DataType> {
        Ok(DataType::Union(UnionFields::try_new(ids, fields)?, mode))
    }

    fn dummy_view() -> TableStatus {
        TableStatus {
            catalog: None,
            database: vec![],
            name: "v".to_string(),
            kind: TableKind::Table {
                columns: vec![],
                comment: None,
                constraints: vec![],
                format: "parquet".to_string(),
                location: None,
                partition_by: vec![],
                sort_by: vec![],
                bucket_by: None,
                properties: vec![],
                is_external: false,
            },
        }
    }

    fn dummy_origin() -> TableOrigin {
        TableOrigin::LakePath(LakePathOrigin {
            format: "delta".to_string(),
            schema: None,
            options: vec![],
            paths: vec!["/tmp/t".to_string()],
            read_case_sensitive: false,
        })
    }

    #[test]
    fn allows_all_arrow_types_when_unchanged_and_top_level_added() -> PlanResult<()> {
        let map_entries = Arc::new(Field::new(
            "entries",
            DataType::Struct(Fields::from(vec![
                Field::new("key", DataType::Utf8, false),
                Field::new("value", DataType::Int64, true),
            ])),
            false,
        ));
        let union_fields = UnionFields::try_new(
            vec![0, 1],
            vec![
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Utf8, true),
            ],
        )?;
        let fields = vec![
            Field::new("null_col", DataType::Null, true),
            Field::new("bool_col", DataType::Boolean, false),
            Field::new("i8", DataType::Int8, true),
            Field::new("i16", DataType::Int16, true),
            Field::new("i32", DataType::Int32, true),
            Field::new("i64", DataType::Int64, true),
            Field::new("u8", DataType::UInt8, true),
            Field::new("u16", DataType::UInt16, true),
            Field::new("u32", DataType::UInt32, true),
            Field::new("u64", DataType::UInt64, true),
            Field::new("f16", DataType::Float16, true),
            Field::new("f32", DataType::Float32, true),
            Field::new("f64", DataType::Float64, true),
            Field::new("dec32", DataType::Decimal32(9, 2), true),
            Field::new("dec64", DataType::Decimal64(18, 4), true),
            Field::new("dec128", DataType::Decimal128(38, 10), true),
            Field::new("dec256", DataType::Decimal256(76, 10), true),
            Field::new("d32", DataType::Date32, true),
            Field::new("d64", DataType::Date64, true),
            Field::new("t32", DataType::Time32(TimeUnit::Millisecond), true),
            Field::new("t64", DataType::Time64(TimeUnit::Microsecond), true),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
            Field::new("dur", DataType::Duration(TimeUnit::Microsecond), true),
            Field::new("iv", DataType::Interval(IntervalUnit::MonthDayNano), true),
            Field::new("bin", DataType::Binary, true),
            Field::new("lbin", DataType::LargeBinary, true),
            Field::new("fbin", DataType::FixedSizeBinary(16), true),
            Field::new("vbin", DataType::BinaryView, true),
            Field::new("utf8", DataType::Utf8, true),
            Field::new("lutf8", DataType::LargeUtf8, true),
            Field::new("vutf8", DataType::Utf8View, true),
            Field::new(
                "list",
                DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
                true,
            ),
            Field::new(
                "llist",
                DataType::LargeList(Arc::new(Field::new("item", DataType::Int32, true))),
                true,
            ),
            Field::new(
                "fslist",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Int32, true)), 3),
                true,
            ),
            Field::new(
                "vlist",
                DataType::ListView(Arc::new(Field::new("item", DataType::Int32, true))),
                true,
            ),
            Field::new(
                "lvlist",
                DataType::LargeListView(Arc::new(Field::new("item", DataType::Int32, true))),
                true,
            ),
            Field::new(
                "struct_col",
                DataType::Struct(Fields::from(vec![Field::new("x", DataType::Int32, false)])),
                true,
            ),
            Field::new("map_col", DataType::Map(map_entries, false), true),
            Field::new(
                "union_col",
                DataType::Union(union_fields, UnionMode::Sparse),
                true,
            ),
            Field::new(
                "dict_col",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                true,
            ),
            Field::new(
                "ree_col",
                DataType::RunEndEncoded(
                    Arc::new(Field::new("run_ends", DataType::Int32, false)),
                    Arc::new(Field::new("values", DataType::Utf8, true)),
                ),
                true,
            ),
        ];
        let stored = Schema::new(fields.clone());
        let mut extended = fields;
        extended.push(Field::new("extra_top_level", DataType::Int64, true));
        let current = Schema::new(extended);
        let matched =
            validate_table_schema(&stored, &current, false, &dummy_view(), &dummy_origin())?;
        assert_eq!(matched.len(), stored.fields().len());
        assert!(
            matched
                .iter()
                .enumerate()
                .all(|(i, &(pos, cast))| pos == i && !cast)
        );
        Ok(())
    }

    #[test]
    fn rejects_map_entries_nullability_and_casts_child_field_renames() -> PlanResult<()> {
        let make_map = |entries_name: &str, entries_nullable: bool| {
            Schema::new(vec![Field::new(
                "m",
                map_type(
                    entries_name,
                    entries_nullable,
                    "key",
                    DataType::Utf8,
                    "value",
                    DataType::Int32,
                    true,
                    false,
                ),
                true,
            )])
        };
        // Map entries-field nullability change must fail.
        let err = validate_table_schema(
            &make_map("entries", false),
            &make_map("entries", true),
            false,
            &dummy_view(),
            &dummy_origin(),
        );
        assert!(err.is_err());

        // Map entries-field name change must request a cast.
        let matched = validate_table_schema(
            &make_map("entries", false),
            &make_map("key_value", false),
            false,
            &dummy_view(),
            &dummy_origin(),
        )?;
        assert_eq!(matched, vec![(0, true)]);

        // List child field name change ("item" -> "element") must request a cast.
        let list_a = Schema::new(vec![Field::new(
            "a",
            DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
            true,
        )]);
        let list_b = Schema::new(vec![Field::new(
            "a",
            DataType::List(Arc::new(Field::new("element", DataType::Int32, true))),
            true,
        )]);
        let matched =
            validate_table_schema(&list_a, &list_b, false, &dummy_view(), &dummy_origin())?;
        assert_eq!(matched, vec![(0, true)]);
        Ok(())
    }

    #[test]
    fn rejects_nested_struct_additions_reorders_and_nullability_changes() {
        let s1 = Schema::new(vec![Field::new(
            "s",
            DataType::Struct(Fields::from(vec![
                Field::new("a", DataType::Int32, false),
                Field::new("b", DataType::Utf8, true),
            ])),
            true,
        )]);
        let s_added = Schema::new(vec![Field::new(
            "s",
            DataType::Struct(Fields::from(vec![
                Field::new("a", DataType::Int32, false),
                Field::new("b", DataType::Utf8, true),
                Field::new("c", DataType::Int64, true),
            ])),
            true,
        )]);
        let s_reordered = Schema::new(vec![Field::new(
            "s",
            DataType::Struct(Fields::from(vec![
                Field::new("b", DataType::Utf8, true),
                Field::new("a", DataType::Int32, false),
            ])),
            true,
        )]);
        let s_nullable = Schema::new(vec![Field::new(
            "s",
            DataType::Struct(Fields::from(vec![
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Utf8, true),
            ])),
            true,
        )]);
        for bad in [&s_added, &s_reordered, &s_nullable] {
            assert!(
                validate_table_schema(&s1, bad, false, &dummy_view(), &dummy_origin()).is_err()
            );
        }
    }

    #[test]
    fn rejects_incompatible_mutations_and_nullability_flips_all_arrow_types() -> PlanResult<()> {
        let u_sparse = union_type(
            vec![0, 1],
            vec![
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Utf8, true),
            ],
            UnionMode::Sparse,
        )?;
        let u_dense = union_type(
            vec![0, 1],
            vec![
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Utf8, true),
            ],
            UnionMode::Dense,
        )?;
        let u_diff_id = union_type(
            vec![0, 2],
            vec![
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Utf8, true),
            ],
            UnionMode::Sparse,
        )?;
        let u_diff_name = union_type(
            vec![0, 1],
            vec![
                Field::new("a", DataType::Int32, true),
                Field::new("c", DataType::Utf8, true),
            ],
            UnionMode::Sparse,
        )?;

        let pairs: Vec<(&str, DataType, DataType)> = vec![
            ("Null", DataType::Null, DataType::Boolean),
            ("Boolean", DataType::Boolean, DataType::Int8),
            ("Int8", DataType::Int8, DataType::Int16),
            ("Int16", DataType::Int16, DataType::Int32),
            ("Int32", DataType::Int32, DataType::Int64),
            ("Int64", DataType::Int64, DataType::UInt64),
            ("UInt8", DataType::UInt8, DataType::UInt16),
            ("UInt16", DataType::UInt16, DataType::UInt32),
            ("UInt32", DataType::UInt32, DataType::UInt64),
            ("UInt64", DataType::UInt64, DataType::Int64),
            ("Float16", DataType::Float16, DataType::Float32),
            ("Float32", DataType::Float32, DataType::Float64),
            ("Float64", DataType::Float64, DataType::Float32),
            (
                "Decimal32",
                DataType::Decimal32(7, 2),
                DataType::Decimal32(8, 2),
            ),
            (
                "Decimal64",
                DataType::Decimal64(14, 3),
                DataType::Decimal64(14, 4),
            ),
            (
                "Decimal128",
                DataType::Decimal128(18, 4),
                DataType::Decimal128(20, 4),
            ),
            (
                "Decimal256",
                DataType::Decimal256(38, 6),
                DataType::Decimal256(38, 8),
            ),
            ("Date32", DataType::Date32, DataType::Date64),
            ("Date64", DataType::Date64, DataType::Date32),
            (
                "Time32",
                DataType::Time32(TimeUnit::Second),
                DataType::Time32(TimeUnit::Millisecond),
            ),
            (
                "Time64",
                DataType::Time64(TimeUnit::Microsecond),
                DataType::Time64(TimeUnit::Nanosecond),
            ),
            (
                "Timestamp_NoTz_vs_Tz",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            ),
            (
                "Timestamp_Tz_Change",
                DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
                DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("America/New_York"))),
            ),
            (
                "Timestamp_Unit_Change",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                DataType::Timestamp(TimeUnit::Nanosecond, None),
            ),
            (
                "Duration",
                DataType::Duration(TimeUnit::Microsecond),
                DataType::Duration(TimeUnit::Nanosecond),
            ),
            (
                "Interval_YearMonth",
                DataType::Interval(IntervalUnit::YearMonth),
                DataType::Interval(IntervalUnit::DayTime),
            ),
            (
                "Interval_MonthDayNano",
                DataType::Interval(IntervalUnit::MonthDayNano),
                DataType::Interval(IntervalUnit::DayTime),
            ),
            (
                "FixedSizeBinary",
                DataType::FixedSizeBinary(16),
                DataType::FixedSizeBinary(32),
            ),
            ("Utf8_vs_Binary", DataType::Utf8, DataType::Binary),
            (
                "List_vs_LargeList",
                DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
                DataType::LargeList(Arc::new(Field::new("item", DataType::Int32, true))),
            ),
            (
                "List_ChildNullability",
                DataType::List(Arc::new(Field::new("item", DataType::Int32, false))),
                DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
            ),
            (
                "ListView_vs_LargeListView",
                DataType::ListView(Arc::new(Field::new("item", DataType::Int64, false))),
                DataType::LargeListView(Arc::new(Field::new("item", DataType::Int64, false))),
            ),
            (
                "FixedSizeList_Len",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Int32, true)), 4),
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Int32, true)), 8),
            ),
            (
                "Map_KeysSorted",
                map_type(
                    "entries",
                    false,
                    "key",
                    DataType::Utf8,
                    "value",
                    DataType::Int32,
                    true,
                    false,
                ),
                map_type(
                    "entries",
                    false,
                    "key",
                    DataType::Utf8,
                    "value",
                    DataType::Int32,
                    true,
                    true,
                ),
            ),
            (
                "Map_ValueNullability",
                map_type(
                    "entries",
                    false,
                    "key",
                    DataType::Utf8,
                    "value",
                    DataType::Int32,
                    false,
                    false,
                ),
                map_type(
                    "entries",
                    false,
                    "key",
                    DataType::Utf8,
                    "value",
                    DataType::Int32,
                    true,
                    false,
                ),
            ),
            (
                "Dictionary_KeyType",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
                DataType::Dictionary(Box::new(DataType::Int16), Box::new(DataType::Utf8)),
            ),
            (
                "Dictionary_ValueType",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Int32)),
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Int64)),
            ),
            ("Union_SparseVsDense", u_sparse.clone(), u_dense),
            ("Union_TypeIdChange", u_sparse.clone(), u_diff_id),
            ("Union_FieldNameChange", u_sparse, u_diff_name),
            (
                "RunEndEncoded_RunEndsType",
                DataType::RunEndEncoded(
                    Arc::new(Field::new("run_ends", DataType::Int32, false)),
                    Arc::new(Field::new("values", DataType::Utf8, true)),
                ),
                DataType::RunEndEncoded(
                    Arc::new(Field::new("run_ends", DataType::Int64, false)),
                    Arc::new(Field::new("values", DataType::Utf8, true)),
                ),
            ),
            (
                "RunEndEncoded_ValueNullability",
                DataType::RunEndEncoded(
                    Arc::new(Field::new("run_ends", DataType::Int32, false)),
                    Arc::new(Field::new("values", DataType::Utf8, false)),
                ),
                DataType::RunEndEncoded(
                    Arc::new(Field::new("run_ends", DataType::Int32, false)),
                    Arc::new(Field::new("values", DataType::Utf8, true)),
                ),
            ),
        ];

        for (label, base_dt, mutated_dt) in pairs {
            let stored = Schema::new(vec![
                Field::new("c", base_dt.clone(), false),
                Field::new("keep", DataType::Int64, true),
            ]);
            let current_ok = Schema::new(vec![
                Field::new("extra", DataType::Utf8View, true),
                Field::new("keep", DataType::Int64, true),
                Field::new("c", base_dt.clone(), false),
            ]);
            assert!(
                validate_table_schema(&stored, &current_ok, false, &dummy_view(), &dummy_origin())
                    .is_ok(),
                "{label}: identical type with extra/reordered top-level column should succeed"
            );
            let current_mut = Schema::new(vec![
                Field::new("c", mutated_dt, false),
                Field::new("keep", DataType::Int64, true),
            ]);
            assert!(
                validate_table_schema(&stored, &current_mut, false, &dummy_view(), &dummy_origin())
                    .is_err(),
                "{label}: mutated type must be rejected"
            );
            let current_flip_to_null = Schema::new(vec![
                Field::new("c", base_dt.clone(), true),
                Field::new("keep", DataType::Int64, true),
            ]);
            assert!(
                validate_table_schema(
                    &stored,
                    &current_flip_to_null,
                    false,
                    &dummy_view(),
                    &dummy_origin()
                )
                .is_err(),
                "{label}: NOT NULL -> NULL must be rejected"
            );
            let stored_nullable = Schema::new(vec![Field::new("c", base_dt.clone(), true)]);
            let current_flip_to_not_null = Schema::new(vec![Field::new("c", base_dt, false)]);
            assert!(
                validate_table_schema(
                    &stored_nullable,
                    &current_flip_to_not_null,
                    false,
                    &dummy_view(),
                    &dummy_origin()
                )
                .is_err(),
                "{label}: NULL -> NOT NULL must be rejected"
            );
        }

        // Extension metadata removal must fail
        let mut meta = HashMap::new();
        meta.insert(
            EXTENSION_TYPE_NAME_KEY.to_string(),
            "arrow.uuid".to_string(),
        );
        let stored_ext = Schema::new(vec![
            Field::new("u", DataType::FixedSizeBinary(16), true).with_metadata(meta),
        ]);
        let current_no_ext =
            Schema::new(vec![Field::new("u", DataType::FixedSizeBinary(16), true)]);
        assert!(
            validate_table_schema(
                &stored_ext,
                &current_no_ext,
                false,
                &dummy_view(),
                &dummy_origin()
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn rejects_union_case_rename_and_run_end_encoded_mutations() -> PlanResult<()> {
        let u_lower = union_type(
            vec![0, 1],
            vec![
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Utf8, true),
            ],
            UnionMode::Sparse,
        )?;
        let u_upper = union_type(
            vec![0, 1],
            vec![
                Field::new("A", DataType::Int32, true),
                Field::new("b", DataType::Utf8, true),
            ],
            UnionMode::Sparse,
        )?;
        let u_utf8_view = union_type(
            vec![0, 1],
            vec![
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Utf8View, true),
            ],
            UnionMode::Sparse,
        )?;
        for bad in [&u_upper, &u_utf8_view] {
            let stored = Schema::new(vec![Field::new("u", u_lower.clone(), true)]);
            let current = Schema::new(vec![Field::new("u", bad.clone(), true)]);
            assert!(
                validate_table_schema(&stored, &current, false, &dummy_view(), &dummy_origin())
                    .is_err()
            );
        }

        let ree_base = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int32, false)),
            Arc::new(Field::new("values", DataType::Utf8, true)),
        );
        let ree_renamed = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int32, false)),
            Arc::new(Field::new("vals", DataType::Utf8, true)),
        );
        let ree_utf8_view = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int32, false)),
            Arc::new(Field::new("values", DataType::Utf8View, true)),
        );
        for bad in [&ree_renamed, &ree_utf8_view] {
            let stored = Schema::new(vec![Field::new("r", ree_base.clone(), true)]);
            let current = Schema::new(vec![Field::new("r", bad.clone(), true)]);
            assert!(
                validate_table_schema(&stored, &current, false, &dummy_view(), &dummy_origin())
                    .is_err()
            );
        }

        // Top-level comment/metadata change on Union or RunEndEncoded does not request a cast.
        let mut meta = HashMap::new();
        meta.insert(
            SPARK_METADATA_JSON_KEY.to_string(),
            r#"{"comment":"updated"}"#.to_string(),
        );
        for dt in [u_lower, ree_base] {
            let stored = Schema::new(vec![Field::new("c", dt.clone(), true)]);
            let current = Schema::new(vec![Field::new("C", dt, true).with_metadata(meta.clone())]);
            let matched =
                validate_table_schema(&stored, &current, false, &dummy_view(), &dummy_origin())?;
            assert_eq!(matched, vec![(0, false)]);
        }
        Ok(())
    }

    #[test]
    fn match_fields_reports_exact_duplicate_ambiguity() {
        let stored_one = Fields::from(vec![Field::new("a", DataType::Int32, true)]);
        let current_two = Fields::from(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("a", DataType::Int32, true),
        ]);
        for case_sensitive in [false, true] {
            assert_eq!(
                match_fields(&stored_one, &current_two, case_sensitive),
                vec![FieldMatch::Several(vec![0, 1])]
            );
        }

        // Exact matching count of duplicates binds positionally.
        let stored_two = Fields::from(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("a", DataType::Int32, true),
        ]);
        assert_eq!(
            match_fields(&stored_two, &current_two, false),
            vec![FieldMatch::Found(0), FieldMatch::Found(1)]
        );

        // Strictly more exact duplicates in current than stored is ambiguous.
        let current_three = Fields::from(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("a", DataType::Int32, true),
            Field::new("a", DataType::Int32, true),
        ]);
        assert_eq!(
            match_fields(&stored_two, &current_three, false),
            vec![
                FieldMatch::Several(vec![0, 1, 2]),
                FieldMatch::Several(vec![0, 1, 2]),
            ]
        );
    }

    #[test]
    fn struct_case_rename_allowed_in_supported_containers_and_rejected_in_list_view()
    -> PlanResult<()> {
        let s_lower = DataType::Struct(Fields::from(vec![Field::new("x", DataType::Int32, false)]));
        let s_upper = DataType::Struct(Fields::from(vec![Field::new("X", DataType::Int32, false)]));
        for (a, b) in [
            (s_lower.clone(), s_upper.clone()),
            (
                DataType::List(Arc::new(Field::new("element", s_lower.clone(), true))),
                DataType::List(Arc::new(Field::new("element", s_upper.clone(), true))),
            ),
            (
                map_type(
                    "entries",
                    false,
                    "key",
                    DataType::Utf8,
                    "value",
                    s_lower.clone(),
                    true,
                    false,
                ),
                map_type(
                    "entries",
                    false,
                    "key",
                    DataType::Utf8,
                    "value",
                    s_upper.clone(),
                    true,
                    false,
                ),
            ),
        ] {
            let stored = Schema::new(vec![Field::new("c", a, false)]);
            let current = Schema::new(vec![Field::new("c", b, false)]);
            let matched =
                validate_table_schema(&stored, &current, false, &dummy_view(), &dummy_origin())?;
            assert_eq!(matched, vec![(0, true)]);
        }

        // ListView<Struct<x>> -> ListView<Struct<X>> cannot be renamed by StructRename or arrow_cast.
        let lv_lower = Schema::new(vec![Field::new(
            "c",
            DataType::ListView(Arc::new(Field::new("element", s_lower, true))),
            true,
        )]);
        let lv_upper = Schema::new(vec![Field::new(
            "c",
            DataType::ListView(Arc::new(Field::new("element", s_upper, true))),
            true,
        )]);
        assert!(
            validate_table_schema(&lv_lower, &lv_upper, false, &dummy_view(), &dummy_origin())
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn rejects_non_spark_nested_metadata_changes_on_union_and_ree() -> PlanResult<()> {
        let mut meta_a = HashMap::new();
        meta_a.insert("PARQUET:field_id".to_string(), "1".to_string());
        let mut meta_b = HashMap::new();
        meta_b.insert("PARQUET:field_id".to_string(), "2".to_string());

        let u_a = union_type(
            vec![0, 1],
            vec![
                Field::new("a", DataType::Int32, true).with_metadata(meta_a.clone()),
                Field::new("b", DataType::Utf8, true),
            ],
            UnionMode::Sparse,
        )?;
        let u_b = union_type(
            vec![0, 1],
            vec![
                Field::new("a", DataType::Int32, true).with_metadata(meta_b.clone()),
                Field::new("b", DataType::Utf8, true),
            ],
            UnionMode::Sparse,
        )?;
        let stored_u = Schema::new(vec![Field::new("u", u_a, true)]);
        let current_u = Schema::new(vec![Field::new("u", u_b, true)]);
        assert!(
            validate_table_schema(&stored_u, &current_u, false, &dummy_view(), &dummy_origin())
                .is_err()
        );

        let ree_a = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int32, false)),
            Arc::new(Field::new("values", DataType::Utf8, true).with_metadata(meta_a)),
        );
        let ree_b = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int32, false)),
            Arc::new(Field::new("values", DataType::Utf8, true).with_metadata(meta_b)),
        );
        let stored_r = Schema::new(vec![Field::new("r", ree_a, true)]);
        let current_r = Schema::new(vec![Field::new("r", ree_b, true)]);
        assert!(
            validate_table_schema(&stored_r, &current_r, false, &dummy_view(), &dummy_origin())
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn cast_view_column_with_empty_name_replaces_metadata() -> PlanResult<()> {
        use datafusion_common::DFSchema;
        use datafusion_expr::ExprSchemable;

        let mut source_meta = HashMap::new();
        source_meta.insert(
            SPARK_METADATA_JSON_KEY.to_string(),
            r#"{"comment":"leaked"}"#.to_string(),
        );
        let df_schema = DFSchema::try_from(Schema::new(vec![
            Field::new("c", DataType::Utf8View, true).with_metadata(source_meta),
        ]))?;
        let stored = Field::new("", DataType::Utf8, true);
        let expr = cast_view_column(
            Expr::Column(Column::new_unqualified("c")),
            &DataType::Utf8View,
            &stored,
        );
        let (_, out_field) = expr.to_field(&df_schema)?;
        assert_eq!(out_field.data_type(), &DataType::Utf8);
        assert!(out_field.metadata().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn replace_view_column_metadata_survives_optimizer_and_execution() -> PlanResult<()> {
        use datafusion::datasource::empty::EmptyTable;
        use datafusion::datasource::{TableProvider, provider_as_source};
        use datafusion::optimizer::Optimizer;
        use datafusion::physical_plan::collect;
        use datafusion::prelude::SessionContext;

        let updated_meta =
            arrow_schema::Metadata::new().with(SPARK_METADATA_JSON_KEY, r#"{"comment":"updated"}"#);
        let original_meta = arrow_schema::Metadata::new()
            .with(SPARK_METADATA_JSON_KEY, r#"{"comment":"original"}"#);

        let union_dt = union_type(
            vec![0, 1],
            vec![
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Utf8, true),
            ],
            UnionMode::Sparse,
        )?;
        let ree_dt = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int32, false)),
            Arc::new(Field::new("values", DataType::Int32, true)),
        );
        let empty_struct_dt = DataType::Struct(Fields::empty());
        let dup_struct_dt = DataType::Struct(Fields::from(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("a", DataType::Binary, true),
        ]));

        let current_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true).with_metadata(updated_meta.clone()),
            Field::new("u", union_dt.clone(), true).with_metadata(updated_meta.clone()),
            Field::new("r", ree_dt.clone(), true),
            Field::new("e", empty_struct_dt.clone(), true).with_metadata(updated_meta.clone()),
            Field::new("d_clear", dup_struct_dt.clone(), true).with_metadata(updated_meta.clone()),
            Field::new("d_keep", dup_struct_dt.clone(), true),
            Field::new("", DataType::Int32, true).with_metadata(updated_meta),
        ]));
        let stored_fields = [
            Field::new("id", DataType::Int32, true),
            Field::new("u", union_dt, true),
            Field::new("r", ree_dt, true).with_metadata(original_meta.clone()),
            Field::new("e", empty_struct_dt, true),
            Field::new("d_clear", dup_struct_dt.clone(), true),
            Field::new("d_keep", dup_struct_dt, true).with_metadata(original_meta.clone()),
            Field::new("", DataType::Int32, true),
        ];

        let table = TableReference::bare("t");
        let inner: Arc<dyn TableProvider> = Arc::new(EmptyTable::new(Arc::clone(&current_schema)));
        let source = provider_as_source(inner);
        let scan = LogicalPlan::TableScan(TableScanBuilder::new(table.clone(), source).build()?);
        let exprs: Vec<Expr> = stored_fields
            .iter()
            .zip(current_schema.fields().iter())
            .map(|(stored, current)| {
                replace_view_column_metadata(
                    Expr::Column(Column::new(Some(table.clone()), current.name().clone())),
                    stored,
                    Some(table.clone()),
                )
            })
            .collect();
        let view_proj = LogicalPlan::Projection(Projection::try_new(exprs, Arc::new(scan))?);
        // Wrap in an outer Projection (like `SELECT * FROM view`) so OptimizeProjections merges.
        let outer_exprs: Vec<Expr> = stored_fields
            .iter()
            .map(|f| Expr::Column(Column::new(Some(table.clone()), f.name().clone())))
            .collect();
        let outer_proj =
            LogicalPlan::Projection(Projection::try_new(outer_exprs, Arc::new(view_proj))?);

        let ctx = SessionContext::new();
        let state = ctx.state();
        let optimized = Optimizer::new().optimize(outer_proj, &state, |_, _| {})?;
        assert!(optimized.schema().field(0).metadata().is_empty());
        assert!(optimized.schema().field(1).metadata().is_empty());
        assert_eq!(optimized.schema().field(2).metadata(), &original_meta);
        assert!(optimized.schema().field(3).metadata().is_empty());
        assert!(optimized.schema().field(4).metadata().is_empty());
        assert_eq!(optimized.schema().field(5).metadata(), &original_meta);
        assert!(optimized.schema().field(6).metadata().is_empty());

        let physical = state.create_physical_plan(&optimized).await?;
        assert!(physical.schema().field(0).metadata().is_empty());
        assert!(physical.schema().field(1).metadata().is_empty());
        assert_eq!(physical.schema().field(2).metadata(), &original_meta);
        assert!(physical.schema().field(3).metadata().is_empty());
        assert!(physical.schema().field(4).metadata().is_empty());
        assert_eq!(physical.schema().field(5).metadata(), &original_meta);
        assert!(physical.schema().field(6).metadata().is_empty());

        let batches = collect(physical, state.task_ctx()).await?;
        assert!(batches.is_empty());
        Ok(())
    }
}
