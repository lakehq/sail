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
    Expr, LogicalPlan, Projection, SubqueryAlias, TableScan, TableScanBuilder, TableSource, Union,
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

use super::read::{CatalogTableRead, not_format_table_error, rename_source};
use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::lakehouse::split_fqn_database_and_table;
use crate::resolver::state::{CatalogTableLookup, PlanResolverState, ViewDefinitionReads};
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
                if !needs_cast && !metadata_differs && stored.data_type() == current.data_type() {
                    Ok(col_expr.alias_qualified(qualifier.clone(), stored.name()))
                } else {
                    let target = Arc::new(stored.clone());
                    Ok(Expr::Cast(Cast::new_from_field(Box::new(col_expr), target))
                        .alias_qualified(qualifier.clone(), stored.name()))
                }
            })
            .collect::<PlanResult<Vec<_>>>()?;
        Ok(LogicalPlan::Projection(Projection::try_new(
            expressions,
            Arc::new(base),
        )?))
    }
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
        let mut next_index = 0usize;
        let plan = transform_cte_definitions_up(
            plan,
            &mut || {
                let id = next_index;
                next_index += 1;
                id
            },
            &mut |_| {},
            &mut |node| match node {
                LogicalPlan::Union(union) if !union.inputs.is_empty() => {
                    let group_origin = union
                        .inputs
                        .iter()
                        .try_fold(None::<(usize, Arc<TableOrigin>)>, |acc, input| {
                            let LogicalPlan::TableScan(scan) = input.as_ref() else {
                                return None;
                            };
                            let (origin, Some(group_id)) = reads.get(&scan.source)? else {
                                return None;
                            };
                            match acc {
                                None => Some(Some((*group_id, Arc::clone(origin)))),
                                Some((prev, prev_origin)) if prev == *group_id => {
                                    Some(Some((prev, prev_origin)))
                                }
                                Some(_) => None,
                            }
                        })
                        .flatten();
                    if let Some((_, origin)) = group_origin
                        && let LogicalPlan::TableScan(first_scan) = union.inputs[0].as_ref()
                    {
                        let stored = ViewTableReference::store(first_scan.clone(), &origin)?;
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
            },
        )?;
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
                let key = Arc::as_ptr(&scan.source) as *const () as usize;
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

        let manager = self.ctx.extension::<CatalogManager>()?;
        let is_outer_view = state.view_definition_mut().is_some();
        let is_outer_global = state
            .view_definition_mut()
            .is_some_and(|reads| reads.is_global());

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
            if is_outer_view {
                let effective_origin =
                    effective_origin_for_outer_view(&reference.origin, is_outer_global, &manager)?;
                if let Some(reads) = state.view_definition_mut() {
                    let group_id = (bound_sources.len() > 1).then(|| reads.next_group_id());
                    for bound in &bound_sources {
                        reads.record_table_origin(bound, Arc::clone(&effective_origin), group_id);
                    }
                }
            }
            bound_data.insert(key, (bound_sources, matched));
        }

        let mut bind_error: Option<PlanError> = None;
        let mut map_node =
            |node: LogicalPlan| -> datafusion_common::Result<Transformed<LogicalPlan>> {
                if bind_error.is_some() {
                    return Ok(Transformed::no(node));
                }
                let LogicalPlan::TableScan(scan) = node else {
                    return Ok(Transformed::no(node));
                };
                let key = Arc::as_ptr(&scan.source) as *const () as usize;
                let Some((sources, matched)) = bound_data.get(&key) else {
                    return Ok(Transformed::no(LogicalPlan::TableScan(scan)));
                };
                let source = Arc::clone(&scan.source);
                let Some(reference) = source.downcast_ref::<ViewTableReference>() else {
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
                        Ok(Transformed::no(LogicalPlan::EmptyRelation(
                            datafusion_expr::EmptyRelation {
                                produce_one_row: false,
                                schema: Arc::clone(&scan.projected_schema),
                            },
                        )))
                    }
                }
            };

        let result = if self.share_ctes {
            let mut definitions = vec![];
            let plan = transform_cte_definitions_up(
                plan.clone(),
                &mut || state.next_cte_definition_index(),
                &mut |definition| definitions.push(definition),
                &mut map_node,
            )?;
            for definition in definitions {
                state.register_shared_cte_definition(definition);
            }
            plan
        } else {
            let mut next_index = 0usize;
            let plan = transform_cte_definitions_up(
                plan.clone(),
                &mut || {
                    let id = next_index;
                    next_index += 1;
                    id
                },
                &mut |_| {},
                &mut map_node,
            )?;
            Self::inline_shared_cte_references(plan)?
        };
        if let Some(error) = bind_error {
            return Err(error);
        }
        Ok(result)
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
        let other_session_catalog = match &origin.session_catalog {
            Some(provider) if !manager.is_same_catalog_provider(provider)? => Some(provider),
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
        let catalog_id = Some(Arc::as_ptr(provider) as *const () as usize);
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

fn effective_origin_for_outer_view(
    origin: &Arc<TableOrigin>,
    is_outer_global: bool,
    manager: &CatalogManager,
) -> PlanResult<Arc<TableOrigin>> {
    if is_outer_global
        && let TableOrigin::CatalogTable(cat) = origin.as_ref()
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
pub(crate) fn validate_table_schema(
    stored: &Schema,
    current: &Schema,
    case_sensitive: bool,
    view: &TableStatus,
    origin: &TableOrigin,
) -> PlanResult<Vec<(usize, bool)>> {
    let mut changes = Vec::new();
    let matches = match_fields(stored.fields(), current.fields(), case_sensitive);
    let mut result = Vec::with_capacity(stored.fields().len());
    for (field, found) in stored.fields().iter().zip(matches) {
        let path = vec![field.name().clone()];
        match found {
            FieldMatch::Found(pos) => {
                let needs_cast = validate_field(
                    field,
                    current.field(pos),
                    case_sensitive,
                    &path,
                    &mut changes,
                );
                result.push((pos, needs_cast));
            }
            FieldMatch::Missing => {
                changes.push(format!("{} has been removed", quote_names(&path)));
            }
            FieldMatch::Several(positions) => {
                let names: Vec<_> = positions
                    .iter()
                    .map(|&i| current.field(i).name().as_str())
                    .collect();
                changes.push(format!(
                    "{} matches more than one field: [{}]",
                    quote_names(&path),
                    names.join(", ")
                ));
            }
        }
    }
    if !changes.is_empty() {
        let view_name = view
            .database
            .iter()
            .chain(std::iter::once(&view.name))
            .map(|n| quote_name_if_needed(n))
            .collect::<Vec<_>>()
            .join(".");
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
    path: &[String],
    changes: &mut Vec<String>,
) -> bool {
    if stored == current {
        return false;
    }
    if stored.is_nullable() != current.is_nullable() {
        changes.push(format!("{} nullability has changed", quote_names(path)));
    }
    validate_logical_metadata(stored, current, path, changes);
    let needs_cast = validate_data_type(
        stored.data_type(),
        current.data_type(),
        case_sensitive,
        path,
        changes,
    );
    needs_cast
        || stored.metadata().get(SPARK_METADATA_JSON_KEY)
            != current.metadata().get(SPARK_METADATA_JSON_KEY)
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

pub(crate) fn validate_data_type(
    stored: &DataType,
    current: &DataType,
    case_sensitive: bool,
    path: &[String],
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
                let mut child_path = path.to_vec();
                child_path.push(field.name().clone());
                match found {
                    FieldMatch::Found(j) => {
                        claimed[j] = true;
                        if j != i {
                            changes.push(format!(
                                "{} field position has changed",
                                quote_names(&child_path)
                            ));
                        }
                        if field.name() != b[j].name() {
                            needs_cast = true;
                        }
                        needs_cast |=
                            validate_field(field, &b[j], case_sensitive, &child_path, changes);
                    }
                    FieldMatch::Missing => {
                        changes.push(format!("{} has been removed", quote_names(&child_path)));
                    }
                    FieldMatch::Several(positions) => {
                        let names: Vec<_> =
                            positions.iter().map(|&p| b[p].name().as_str()).collect();
                        changes.push(format!(
                            "{} matches more than one field: [{}]",
                            quote_names(&child_path),
                            names.join(", ")
                        ));
                    }
                }
            }
            for (j, field) in b.iter().enumerate() {
                if !claimed[j] {
                    let mut child_path = path.to_vec();
                    child_path.push(field.name().clone());
                    changes.push(format!(
                        "nested field {} has been added",
                        quote_names(&child_path)
                    ));
                }
            }
            needs_cast
        }
        (DataType::List(a), DataType::List(b))
        | (DataType::LargeList(a), DataType::LargeList(b))
        | (DataType::ListView(a), DataType::ListView(b))
        | (DataType::LargeListView(a), DataType::LargeListView(b)) => {
            validate_container_child(a, b, "element", case_sensitive, path, changes)
        }
        (DataType::FixedSizeList(a, sa), DataType::FixedSizeList(b, sb)) if sa == sb => {
            validate_container_child(a, b, "element", case_sensitive, path, changes)
        }
        (DataType::Map(a, sa), DataType::Map(b, sb)) if sa == sb => {
            let mut entries_path = path.to_vec();
            entries_path.push("entries".to_string());
            if a.is_nullable() != b.is_nullable() {
                changes.push(format!(
                    "{} nullability has changed",
                    quote_names(&entries_path)
                ));
            }
            validate_logical_metadata(a, b, &entries_path, changes);
            let mut needs_cast = a.name() != b.name();
            match (a.data_type(), b.data_type()) {
                (DataType::Struct(af), DataType::Struct(bf)) if af.len() == 2 && bf.len() == 2 => {
                    let mut key_path = path.to_vec();
                    key_path.push("key".to_string());
                    let mut value_path = path.to_vec();
                    value_path.push("value".to_string());
                    if af[0].name() != bf[0].name() || af[1].name() != bf[1].name() {
                        needs_cast = true;
                    }
                    needs_cast |=
                        validate_field(&af[0], &bf[0], case_sensitive, &key_path, changes);
                    needs_cast |=
                        validate_field(&af[1], &bf[1], case_sensitive, &value_path, changes);
                }
                _ => {
                    changes.push(format!(
                        "{} type has changed from {stored} to {current}",
                        quote_names(path)
                    ));
                }
            }
            needs_cast
        }
        (DataType::Dictionary(ka, va), DataType::Dictionary(kb, vb)) if ka == kb => {
            validate_data_type(va, vb, case_sensitive, path, changes)
        }
        (DataType::RunEndEncoded(ra, va), DataType::RunEndEncoded(rb, vb)) if ra == rb => {
            validate_container_child(va, vb, "values", case_sensitive, path, changes)
        }
        (DataType::Union(af, am), DataType::Union(bf, bm)) if am == bm && af.len() == bf.len() => {
            let mut needs_cast = false;
            for ((ta, fa), (tb, fb)) in af.iter().zip(bf.iter()) {
                let mut child_path = path.to_vec();
                child_path.push(fa.name().clone());
                let name_matches = if case_sensitive {
                    fa.name() == fb.name()
                } else {
                    fa.name().eq_ignore_ascii_case(fb.name())
                };
                if ta != tb || !name_matches {
                    changes.push(format!(
                        "{} union member has changed from ({ta}, {}) to ({tb}, {})",
                        quote_names(path),
                        fa.name(),
                        fb.name()
                    ));
                } else {
                    if fa.name() != fb.name() {
                        needs_cast = true;
                    }
                    needs_cast |= validate_field(fa, fb, case_sensitive, &child_path, changes);
                }
            }
            needs_cast
        }
        _ => {
            changes.push(format!(
                "{} type has changed from {stored} to {current}",
                quote_names(path)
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
    path: &[String],
    changes: &mut Vec<String>,
) -> bool {
    let mut child_path = path.to_vec();
    child_path.push(label.to_string());
    let mut needs_cast = stored.name() != current.name();
    needs_cast |= validate_field(stored, current, case_sensitive, &child_path, changes);
    needs_cast
}

#[derive(Debug, PartialEq, Eq)]
enum FieldMatch {
    Found(usize),
    Missing,
    Several(Vec<usize>),
}

fn match_fields(stored: &Fields, current: &Fields, case_sensitive: bool) -> Vec<FieldMatch> {
    let stored_names: Vec<&str> = stored.iter().map(|f| f.name().as_str()).collect();
    let current_names: Vec<&str> = current.iter().map(|f| f.name().as_str()).collect();
    let mut exact: HashMap<&str, VecDeque<usize>> = HashMap::new();
    for (i, name) in current_names.iter().enumerate() {
        exact.entry(name).or_default().push_back(i);
    }
    let mut claimed = vec![false; current_names.len()];
    let mut matches: Vec<FieldMatch> = stored_names
        .iter()
        .map(
            |name| match exact.get_mut(name).and_then(VecDeque::pop_front) {
                Some(i) => {
                    claimed[i] = true;
                    FieldMatch::Found(i)
                }
                None => FieldMatch::Missing,
            },
        )
        .collect();
    if case_sensitive {
        return matches;
    }
    let mut unmatched: HashMap<String, Vec<usize>> = HashMap::new();
    for (i, name) in stored_names.iter().enumerate() {
        if matches[i] == FieldMatch::Missing {
            unmatched.entry(name.to_lowercase()).or_default().push(i);
        }
    }
    if unmatched.is_empty() {
        return matches;
    }
    let mut unclaimed: HashMap<String, Vec<usize>> = HashMap::new();
    for (i, name) in current_names.iter().enumerate() {
        if !claimed[i] {
            unclaimed.entry(name.to_lowercase()).or_default().push(i);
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

fn quote_names(names: &[String]) -> String {
    names
        .iter()
        .map(|name| quote_name_if_needed(name))
        .collect::<Vec<_>>()
        .join(".")
}

#[cfg(test)]
mod tests {
    use arrow_schema::{
        DataType, Field, Fields, IntervalUnit, Schema, TimeUnit, UnionFields, UnionMode,
    };
    use sail_common_datafusion::catalog::{TableKind, TableStatus};

    use super::*;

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
                DataType::Map(
                    Arc::new(Field::new(
                        entries_name,
                        DataType::Struct(Fields::from(vec![
                            Field::new("key", DataType::Utf8, false),
                            Field::new("value", DataType::Int32, true),
                        ])),
                        entries_nullable,
                    )),
                    false,
                ),
                true,
            )])
        };
        // REG-10: Map entries-field nullability change must fail!
        let err = validate_table_schema(
            &make_map("entries", false),
            &make_map("entries", true),
            false,
            &dummy_view(),
            &dummy_origin(),
        );
        assert!(err.is_err());

        // REG-10: Map entries-field name change must request cast (not Read::Same)!
        let matched = validate_table_schema(
            &make_map("entries", false),
            &make_map("key_value", false),
            false,
            &dummy_view(),
            &dummy_origin(),
        )?;
        assert_eq!(matched, vec![(0, true)]);

        // REG-10: List child field name change ("item" -> "element") must request cast!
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
        let make_map = |entries_name: &str,
                        entries_nullable: bool,
                        key_name: &str,
                        key_type: DataType,
                        val_name: &str,
                        val_type: DataType,
                        val_nullable: bool,
                        keys_sorted: bool| {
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
        };
        let u_sparse = DataType::Union(
            UnionFields::try_new(
                vec![0, 1],
                vec![
                    Field::new("a", DataType::Int32, true),
                    Field::new("b", DataType::Utf8, true),
                ],
            )?,
            UnionMode::Sparse,
        );
        let u_dense = DataType::Union(
            UnionFields::try_new(
                vec![0, 1],
                vec![
                    Field::new("a", DataType::Int32, true),
                    Field::new("b", DataType::Utf8, true),
                ],
            )?,
            UnionMode::Dense,
        );
        let u_diff_id = DataType::Union(
            UnionFields::try_new(
                vec![0, 2],
                vec![
                    Field::new("a", DataType::Int32, true),
                    Field::new("b", DataType::Utf8, true),
                ],
            )?,
            UnionMode::Sparse,
        );
        let u_diff_name = DataType::Union(
            UnionFields::try_new(
                vec![0, 1],
                vec![
                    Field::new("a", DataType::Int32, true),
                    Field::new("c", DataType::Utf8, true),
                ],
            )?,
            UnionMode::Sparse,
        );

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
                make_map(
                    "entries",
                    false,
                    "key",
                    DataType::Utf8,
                    "value",
                    DataType::Int32,
                    true,
                    false,
                ),
                make_map(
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
                make_map(
                    "entries",
                    false,
                    "key",
                    DataType::Utf8,
                    "value",
                    DataType::Int32,
                    false,
                    false,
                ),
                make_map(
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
}
