// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion_common::arrow::datatypes::{Field, FieldRef, Fields, Schema};
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion_common::{
    DFSchema, DFSchemaRef, HashMap, HashSet, ParamValues, ScalarValue, TableReference,
};
use datafusion_expr::{Expr, LogicalPlan, TableSource};
use sail_catalog::lakehouse::{LakehouseResolvedTable, catalog_table_id};
use sail_common::spec;
use sail_common_datafusion::catalog::lakehouse::CatalogTableIdentity;
use sail_common_datafusion::catalog::{TableKind, TableStatus, ViewResolutionContext};
use sail_common_datafusion::datasource::LakeSnapshotPins;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::query::{
    CatalogTableOrigin, CteInfo, CteKind, LakePathOrigin, MissingInputBoundaries,
    MissingInputResolution, TableOrigin,
};
use crate::shared_cte::CteDefinition;

type SchemaKey = Vec<(Option<TableReference>, String)>;

/// Controls how outer named join hints traverse a synthetic `INTERSECT`/`EXCEPT` join.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetOpHintBarrier {
    /// Outer named hints may traverse both branches and override any lifted left-branch hint.
    None,
    /// A non-relation barrier hint was lifted from the left branch; block left-branch traversal
    /// while still allowing outer named hints to reach the right branch.
    LeftOnly,
    /// An unnamed hint was placed directly on the set operation itself; block both branches.
    Both,
}

fn schema_key(schema: &DFSchema) -> SchemaKey {
    schema
        .iter()
        .map(|(qualifier, field)| (qualifier.cloned(), field.name().clone()))
        .collect()
}

/// Identifies what a catalog table read scans.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct TableSourceKey {
    pub catalog: Option<String>,
    pub database: Vec<String>,
    pub name: String,
    pub format: String,
    pub location: Option<String>,
    pub properties: Vec<(String, String)>,
    pub options: Vec<(String, String)>,
    pub temporal_options: Vec<(String, String)>,
    /// Case sensitivity of column matching when the scan was resolved.
    pub read_case_sensitive: bool,
    /// Catalog provider instance identity for cross-session global temporary views over
    /// session-local catalogs.
    pub session_catalog: Option<usize>,
}

/// Identifies a lookup of a name as written in the statement, preserving consistent
/// resolution if a temporary view or current database changes mid-statement.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct WrittenLookupKey {
    reference: Vec<String>,
    tables_only: bool,
}

impl WrittenLookupKey {
    pub fn new(reference: &[String], tables_only: bool) -> Self {
        Self {
            reference: reference.to_vec(),
            tables_only,
        }
    }
}

/// Identifies a read of a Delta Lake or Iceberg table by path within a statement.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct LakePathSourceKey {
    pub format: String,
    pub paths: Vec<String>,
    pub options: Vec<(String, String)>,
    pub schema: Option<Schema>,
    pub read_case_sensitive: bool,
}

struct SharedTableSources(Vec<Arc<dyn TableSource>>);

impl std::fmt::Debug for SharedTableSources {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("SharedTableSources").finish_non_exhaustive()
    }
}

#[inline]
pub(super) fn arc_id<T: ?Sized>(arc: &Arc<T>) -> usize {
    Arc::as_ptr(arc) as *const () as usize
}

struct SharedTableSource(Arc<dyn TableSource>);

impl std::fmt::Debug for SharedTableSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("SharedTableSource").finish_non_exhaustive()
    }
}

pub(super) struct RecordedViewRead {
    /// Holds the `TableSource` alive until `store_view_plan` completes so its address cannot be
    /// reused by a later allocation while view reads are being matched.
    _source: Arc<dyn TableSource>,
    pub origin: Arc<TableOrigin>,
    pub group_id: Option<usize>,
    pub metadata: Fields,
}

impl std::fmt::Debug for RecordedViewRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RecordedViewRead")
            .field("origin", &self.origin)
            .field("group_id", &self.group_id)
            .finish_non_exhaustive()
    }
}

/// Live table scan origins recorded while resolving a temporary view definition.
#[derive(Debug, Default)]
pub(super) struct ViewDefinitionReads {
    is_global: bool,
    origins: HashMap<usize, RecordedViewRead>,
    next_group: usize,
}

impl ViewDefinitionReads {
    pub fn new(is_global: bool) -> Self {
        Self {
            is_global,
            origins: HashMap::new(),
            next_group: 0,
        }
    }

    pub fn is_global(&self) -> bool {
        self.is_global
    }

    pub fn is_empty(&self) -> bool {
        self.origins.is_empty()
    }

    pub fn next_group_id(&mut self) -> usize {
        let id = self.next_group;
        self.next_group += 1;
        id
    }

    pub fn record_table_origin(
        &mut self,
        source: &Arc<dyn TableSource>,
        origin: Arc<TableOrigin>,
        group_id: Option<usize>,
        metadata: Fields,
    ) {
        let key = arc_id(source);
        match self.origins.get_mut(&key) {
            Some(existing) => match (existing.origin.as_ref(), origin.as_ref()) {
                (TableOrigin::CatalogTable(prev), TableOrigin::CatalogTable(next)) => {
                    let format_required = prev.format_required || next.format_required;
                    let read_case_sensitive = prev.read_case_sensitive || next.read_case_sensitive;
                    let session_catalog = prev
                        .session_catalog
                        .clone()
                        .or_else(|| next.session_catalog.clone());
                    if format_required == prev.format_required
                        && read_case_sensitive == prev.read_case_sensitive
                        && session_catalog.is_some() == prev.session_catalog.is_some()
                    {
                        return;
                    }
                    let base = if next.format_required && !prev.format_required {
                        next
                    } else {
                        prev
                    };
                    existing.origin = Arc::new(TableOrigin::CatalogTable(CatalogTableOrigin {
                        name: base.name.clone(),
                        session_catalog,
                        lake_relation: base.lake_relation.clone(),
                        format: base.format.clone(),
                        format_required,
                        options: base.options.clone(),
                        read_case_sensitive,
                    }));
                    existing.group_id = group_id;
                }
                (TableOrigin::LakePath(prev), TableOrigin::LakePath(next)) => {
                    let read_case_sensitive = prev.read_case_sensitive || next.read_case_sensitive;
                    if read_case_sensitive == prev.read_case_sensitive {
                        return;
                    }
                    existing.origin = Arc::new(TableOrigin::LakePath(LakePathOrigin {
                        format: prev.format.clone(),
                        schema: prev.schema.clone(),
                        options: prev.options.clone(),
                        paths: prev.paths.clone(),
                        read_case_sensitive,
                    }));
                    existing.group_id = group_id;
                }
                _ => {
                    existing.origin = origin;
                    existing.group_id = group_id;
                }
            },
            None => {
                self.origins.insert(
                    key,
                    RecordedViewRead {
                        _source: Arc::clone(source),
                        metadata,
                        origin,
                        group_id,
                    },
                );
            }
        }
    }

    pub fn get(&self, source: &Arc<dyn TableSource>) -> Option<&RecordedViewRead> {
        self.origins.get(&arc_id(source))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SharedCatalogTableKey {
    session_catalog: Option<usize>,
    catalog: Option<String>,
    database: Vec<String>,
    name: String,
    format: Option<String>,
    unity_table_id: Option<String>,
    table_identity: CatalogTableIdentity,
}

#[derive(Debug, Clone, Copy)]
enum FieldVisibility {
    Visible,
    /// A hidden input such as a USING join key, available to qualified references.
    Hidden,
    /// A temporary binding for a previous expression in the same SELECT list.
    Lateral,
    /// Scan metadata can be referenced by name, but never expanded by a star.
    Metadata {
        through_projection: bool,
    },
}

/// The field information for fields in the logical plan.
#[derive(Debug, Clone)]
pub(super) struct FieldInfo {
    /// The set of plan IDs, if any, that reference this field.
    plan_ids: HashSet<i64>,
    /// Attribute identity, preserved by identity projections.
    origin: usize,
    /// The user-facing name of the field.
    name: String,
    visibility: FieldVisibility,
}

impl FieldInfo {
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the attribute identity, shared by the identity projections of the field.
    pub fn origin(&self) -> usize {
        self.origin
    }

    pub fn plan_ids(&self) -> impl Iterator<Item = i64> + '_ {
        self.plan_ids.iter().copied()
    }

    pub fn is_hidden(&self) -> bool {
        !matches!(self.visibility, FieldVisibility::Visible)
    }

    pub fn visible_in_wildcard(&self, qualified: bool) -> bool {
        match self.visibility {
            FieldVisibility::Visible => true,
            FieldVisibility::Hidden => qualified,
            FieldVisibility::Lateral | FieldVisibility::Metadata { .. } => false,
        }
    }

    pub fn is_metadata(&self) -> bool {
        matches!(self.visibility, FieldVisibility::Metadata { .. })
    }

    pub fn projects_metadata(&self) -> bool {
        matches!(
            self.visibility,
            FieldVisibility::Metadata {
                through_projection: true
            }
        )
    }

    pub fn matches(&self, name: &str, plan_id: Option<i64>) -> bool {
        self.name.eq_ignore_ascii_case(name)
            && match plan_id {
                Some(plan_id) => self.plan_ids.contains(&plan_id),
                None => true,
            }
    }
}

#[derive(Debug, Clone, Default)]
pub(super) struct PlanResolverStateConfig {
    /// Persistent view being analyzed and the session defaults captured before analysis.
    pub persistent_view: Option<(String, ViewResolutionContext)>,
    pub arrow_allow_large_var_types: bool,
    /// Check resolved built-in scalar calls before they are lowered to DataFusion expressions.
    pub validate_scalar_function: Option<fn(&str) -> PlanResult<()>>,
    /// Bind omitted dotted struct fields to typed NULL when evaluating write constraints.
    pub omitted_struct_fields: Option<Fields>,
    /// Keep source columns in COUNT arguments while resolving SQL PIVOT aggregates.
    /// Implicit pivot grouping needs those references before the aggregate is rewritten.
    pub preserve_count_argument_columns: bool,
}

#[derive(Debug, Default)]
pub(super) enum AggregateState {
    Lateral {
        projections: Vec<NamedExpr>,
    },
    /// The expressions in the `GROUP BY` clause is being resolved.
    Grouping {
        projections: Vec<NamedExpr>,
    },
    /// The expressions in the `HAVING` clause is being resolved.
    Having {
        projections: Vec<NamedExpr>,
        grouping: Vec<NamedExpr>,
    },
    /// There is no aggregate being resolved.
    #[default]
    None,
}

#[derive(Debug)]
pub(super) struct PlanResolverState {
    next_id: usize,
    next_lateral_id: usize,
    pub metadata_references: Vec<spec::ObjectName>,
    pub has_metadata_distinct: bool,
    /// Whether this statement has entered a subquery scope, even after returning to its parent.
    pub has_subqueries: bool,
    /// Metadata fields already referenced by a resolved child operator.
    pub bound_metadata: HashSet<String>,
    next_origin: usize,
    /// Multipart relation names represented by opaque DataFusion qualifiers.
    relation_names: HashMap<TableReference, Vec<String>>,
    /// Original relation boundaries, including temporary views without a SubqueryAlias.
    hint_relations: Vec<(
        std::mem::Discriminant<LogicalPlan>,
        SchemaKey,
        Option<SchemaKey>,
        TableReference,
    )>,
    /// Synthetic semi/anti joins lowered from INTERSECT/EXCEPT set operations:
    /// `(left_schema_key, right_schema_key, barrier)`.
    synthetic_set_op_joins: Vec<(SchemaKey, SchemaKey, SetOpHintBarrier)>,
    /// A map from the generated opaque field ID to field information.
    fields: HashMap<String, FieldInfo>,
    /// An output schema of each DataFrame plan ID, for checking references against it.
    plan_schemas: HashMap<i64, DFSchemaRef>,
    /// The outer query schema for the current subquery.
    outer_query_schema: Option<DFSchemaRef>,
    /// The type-checking schema and ordered name-resolution schemas for expressions
    /// that can recover missing inputs (e.g. a filter predicate).
    missing_input_resolution: Option<MissingInputResolution>,
    /// Outputs whose descendants cannot participate in missing-reference resolution.
    missing_input_boundaries: MissingInputBoundaries,
    /// The aggregate state for the current query.
    aggregate_state: AggregateState,
    /// Persistent views currently being expanded, using the statement lookup cache's identities.
    active_views: Vec<CatalogTableLookup>,
    /// The CTEs for the current query.
    ctes: HashMap<TableReference, Arc<CteInfo>>,
    /// Output attributes of the CTE definitions referenced so far; later references renew them.
    cte_reference_origins: HashSet<usize>,
    /// The number of CTE definitions resolved so far.
    next_cte_definition_index: usize,
    /// The CTE definitions with references that are scans.
    shared_cte_definitions: Vec<Arc<CteDefinition>>,
    /// Output attributes of the parameter views referenced so far, including renewed ones.
    parameter_view_origins: HashSet<usize>,
    /// Unresolved subquery references from a WithRelations node, keyed by plan_id.
    subquery_references: HashMap<i64, spec::QueryPlan>,
    config: PlanResolverStateConfig,
    /// Named parameter values available while resolving a `WithParameters` query node.
    /// These provide placeholder types and support early `IDENTIFIER` evaluation.
    param_values: std::collections::HashMap<String, ScalarValue>,
    /// Positional parameter values available alongside `param_values`.
    positional_param_values: Vec<ScalarValue>,
    /// Stack of in-scope lambda parameter frames (innermost last).
    /// Each frame holds the declared parameter names of one enclosing lambda
    /// function, along with the parameter field when the enclosing
    /// higher-order function provides it.
    lambda_param_scopes: Vec<Vec<(String, Option<FieldRef>)>>,
    /// The named windows defined in the current query, keyed by window name.
    windows: std::collections::HashMap<String, spec::Window>,
    /// The sources of the catalog tables read so far, shared by repeated references to
    /// the same table within the query.
    table_sources: HashMap<TableSourceKey, SharedTableSources>,
    /// The sources of Delta Lake / Iceberg path reads in this statement.
    lake_path_sources: HashMap<LakePathSourceKey, SharedTableSource>,
    /// Lazily initialized per-statement table snapshot pins (zero allocation for queries without lake reads/writes).
    lake_snapshot_pins: Option<Arc<LakeSnapshotPins>>,
    /// Per-statement lookups by written reference (preserving mid-statement consistency).
    written_lookups: HashMap<WrittenLookupKey, CatalogTableLookup>,
    /// Per-statement catalog lookups by canonical FQN (deduplicating `t`, `db.t`, `cat.db.t`).
    catalog_table_lookups: HashMap<(Option<usize>, Vec<String>), CatalogTableLookup>,
    /// Coalesces distinct spellings that resolve to the same catalog table identity (e.g., case-insensitive HMS).
    shared_catalog_tables: HashMap<SharedCatalogTableKey, CatalogTableLookup>,
    /// Live table origins recorded while resolving a temporary view definition.
    view_definition: Option<ViewDefinitionReads>,
}

/// A catalog table or view, with the lakehouse resolution of a catalog table, shared via `Arc`
/// to avoid cloning wide `TableStatus` schemas across statement lookup caches.
pub(super) type CatalogTableLookup = Arc<(TableStatus, Option<LakehouseResolvedTable>)>;

impl Default for PlanResolverState {
    fn default() -> Self {
        Self::new()
    }
}

impl PlanResolverState {
    pub fn new() -> Self {
        Self {
            next_id: 0,
            next_lateral_id: 0,
            metadata_references: vec![],
            has_metadata_distinct: false,
            has_subqueries: false,
            bound_metadata: HashSet::new(),
            next_origin: 0,
            relation_names: HashMap::new(),
            hint_relations: vec![],
            synthetic_set_op_joins: vec![],
            fields: HashMap::new(),
            plan_schemas: HashMap::new(),
            outer_query_schema: None,
            missing_input_resolution: None,
            missing_input_boundaries: MissingInputBoundaries::default(),
            aggregate_state: AggregateState::default(),
            ctes: HashMap::new(),
            active_views: Vec::new(),
            cte_reference_origins: HashSet::new(),
            next_cte_definition_index: 0,
            shared_cte_definitions: Vec::new(),
            parameter_view_origins: HashSet::new(),
            subquery_references: HashMap::new(),
            config: PlanResolverStateConfig::default(),
            param_values: std::collections::HashMap::new(),
            positional_param_values: Vec::new(),
            lambda_param_scopes: Vec::new(),
            windows: std::collections::HashMap::new(),
            table_sources: HashMap::new(),
            lake_path_sources: HashMap::new(),
            lake_snapshot_pins: None,
            written_lookups: HashMap::new(),
            catalog_table_lookups: HashMap::new(),
            shared_catalog_tables: HashMap::new(),
            view_definition: None,
        }
    }

    pub fn register_relation_name(&mut self, name: Vec<String>) -> TableReference {
        let reference = TableReference::bare(format!("#relation:{}", uuid::Uuid::new_v4()));
        self.relation_names.insert(reference.clone(), name);
        reference
    }

    pub fn register_hint_relation(&mut self, plan: &LogicalPlan, name: TableReference) {
        let input = plan
            .inputs()
            .first()
            .map(|input| schema_key(input.schema()));
        self.hint_relations.push((
            std::mem::discriminant(plan),
            schema_key(plan.schema()),
            input,
            name,
        ));
    }

    pub fn hint_relation(&self, plan: &LogicalPlan) -> Option<&TableReference> {
        let discriminant = std::mem::discriminant(plan);
        let output = schema_key(plan.schema());
        let input = plan
            .inputs()
            .first()
            .map(|input| schema_key(input.schema()));
        self.hint_relations.iter().rev().find_map(
            |(expected_kind, expected_output, expected_input, name)| {
                (*expected_kind == discriminant
                    && *expected_output == output
                    && *expected_input == input)
                    .then_some(name)
            },
        )
    }

    pub fn register_synthetic_set_op_join(
        &mut self,
        plan: &LogicalPlan,
        barrier: SetOpHintBarrier,
    ) {
        if let LogicalPlan::Join(join) = plan {
            self.synthetic_set_op_joins.push((
                schema_key(join.left.schema()),
                schema_key(join.right.schema()),
                barrier,
            ));
        }
    }

    pub fn is_synthetic_set_op_join(&self, join: &datafusion_expr::Join) -> bool {
        let left = schema_key(join.left.schema());
        let right = schema_key(join.right.schema());
        self.synthetic_set_op_joins
            .iter()
            .any(|(l, r, _)| *l == left && *r == right)
    }

    pub fn set_op_hint_barrier(&self, join: &datafusion_expr::Join) -> SetOpHintBarrier {
        let left = schema_key(join.left.schema());
        let right = schema_key(join.right.schema());
        self.synthetic_set_op_joins
            .iter()
            .rev()
            .find(|(l, r, _)| *l == left && *r == right)
            .map_or(SetOpHintBarrier::None, |(_, _, barrier)| *barrier)
    }

    pub fn set_set_op_hint_barrier(
        &mut self,
        join: &datafusion_expr::Join,
        barrier: SetOpHintBarrier,
    ) {
        let left = schema_key(join.left.schema());
        let right = schema_key(join.right.schema());
        if let Some(entry) = self
            .synthetic_set_op_joins
            .iter_mut()
            .rev()
            .find(|(l, r, _)| *l == left && *r == right)
        {
            entry.2 = barrier;
        }
    }

    pub fn relation_name<'a>(&'a self, reference: &'a TableReference) -> Vec<&'a str> {
        if let Some(name) = self.relation_names.get(reference) {
            return name.iter().map(String::as_str).collect();
        }
        match reference {
            TableReference::Bare { table } => vec![table],
            TableReference::Partial { schema, table } => vec![schema, table],
            TableReference::Full {
                catalog,
                schema,
                table,
            } => vec![catalog, schema, table],
        }
    }

    pub fn is_multipart_relation(&self, reference: &TableReference) -> bool {
        self.relation_names.contains_key(reference)
    }

    pub fn next_field_id(&mut self) -> String {
        let id = self.next_id;
        self.next_id += 1;
        format!("#{id}")
    }

    /// Reserve a typed lateral binding without consuming output field IDs.
    /// Most select lists never use these bindings, so keep their namespace separate.
    pub fn register_lateral_field(&mut self, source: Option<&str>) -> PlanResult<String> {
        let (origin, plan_ids) = match source {
            Some(source) => {
                let info = self.get_field_info(source)?;
                (info.origin, info.plan_ids.clone())
            }
            None => (self.next_origin(), HashSet::new()),
        };
        let field_id = format!("#lateral{}", self.next_lateral_id);
        self.next_lateral_id += 1;
        self.fields.insert(
            field_id.clone(),
            FieldInfo {
                plan_ids,
                origin,
                name: String::new(),
                visibility: FieldVisibility::Lateral,
            },
        );
        Ok(field_id)
    }

    /// Returns a new attribute identity.
    pub fn next_origin(&mut self) -> usize {
        let origin = self.next_origin;
        self.next_origin += 1;
        origin
    }

    fn register_field_info(&mut self, name: impl Into<String>, hidden: bool) -> String {
        let origin = self.next_origin();
        self.register_field_with_origin(name.into(), hidden, origin, HashSet::new())
    }

    /// Registers a field of the attribute identity and returns its generated field ID.
    pub fn register_field_with_origin(
        &mut self,
        name: String,
        hidden: bool,
        origin: usize,
        plan_ids: HashSet<i64>,
    ) -> String {
        let field_id = self.next_field_id();
        let info = FieldInfo {
            plan_ids,
            origin,
            name,
            visibility: if hidden {
                FieldVisibility::Hidden
            } else {
                FieldVisibility::Visible
            },
        };
        self.fields.insert(field_id.clone(), info);
        field_id
    }

    /// Registers a field and returns a generated opaque string ID for the field.
    /// The field ID is unique within the plan resolver state.
    /// No assumption should be made about the format of the field ID.
    pub fn register_field_name(&mut self, name: impl Into<String>) -> String {
        self.register_field_info(name, false)
    }

    /// Registers a hidden field and returns a generated opaque string ID for the field.
    /// This is similar to [`Self::register_field_name`] but the field is marked as hidden.
    pub fn register_hidden_field_name(&mut self, name: impl Into<String>) -> String {
        self.register_field_info(name, true)
    }

    /// Sets the display name of a materialized field, registering an internal field
    /// when it becomes referenceable (e.g. an unnested `window` grouping column).
    pub fn set_field_name(&mut self, field_id: &str, name: impl Into<String>) {
        let name = name.into();
        if let Some(info) = self.fields.get_mut(field_id) {
            info.name = name;
        } else {
            let info = FieldInfo {
                plan_ids: HashSet::new(),
                origin: self.next_origin(),
                name,
                visibility: FieldVisibility::Visible,
            };
            self.fields.insert(field_id.to_string(), info);
        }
    }

    pub fn register_metadata_field(&mut self, name: &str, through_projection: bool) -> String {
        let id = self.next_field_id();
        let origin = self.next_origin();
        self.fields.insert(
            id.clone(),
            FieldInfo {
                plan_ids: HashSet::new(),
                origin,
                name: name.to_owned(),
                visibility: FieldVisibility::Metadata { through_projection },
            },
        );
        id
    }

    pub fn register_field(&mut self, field: impl AsRef<Field>) -> String {
        self.register_field_info(field.as_ref().name(), false)
    }

    /// Registers each field and returns unique internal names to avoid column name collisions.
    pub fn register_fields(
        &mut self,
        fields: impl IntoIterator<Item = impl AsRef<Field>>,
    ) -> Vec<String> {
        fields
            .into_iter()
            .map(|field| self.register_field(field))
            .collect()
    }

    /// Registers each name and returns unique internal IDs, like `register_fields` but for plain strings.
    pub fn register_field_names(
        &mut self,
        names: impl IntoIterator<Item = impl Into<String>>,
    ) -> Vec<String> {
        names
            .into_iter()
            .map(|name| self.register_field_name(name))
            .collect()
    }

    pub fn clear_field_plan_ids(&mut self, field_id: &str) -> PlanResult<()> {
        let field_info = self
            .fields
            .get_mut(field_id)
            .ok_or_else(|| PlanError::internal(format!("unknown field: {field_id}")))?;
        field_info.plan_ids.clear();
        Ok(())
    }

    pub fn register_plan_id_for_field(&mut self, field_id: &str, plan_id: i64) -> PlanResult<()> {
        let field_info = self
            .fields
            .get_mut(field_id)
            .ok_or_else(|| PlanError::internal(format!("unknown field: {field_id}")))?;
        field_info.plan_ids.insert(plan_id);
        Ok(())
    }

    pub fn register_plan_schema(&mut self, schema: &DFSchemaRef, plan_id: i64) -> PlanResult<()> {
        // Every instance has the same output names. Keep one to resolve roots against.
        self.plan_schemas
            .entry(plan_id)
            .or_insert_with(|| Arc::clone(schema));
        for field in schema.fields() {
            self.register_plan_id_for_field(field.name(), plan_id)?;
        }
        Ok(())
    }

    pub fn get_plan_schema(&self, plan_id: i64) -> Option<&DFSchemaRef> {
        self.plan_schemas.get(&plan_id)
    }

    pub fn get_field_info(&self, field_id: &str) -> PlanResult<&FieldInfo> {
        self.fields
            .get(field_id)
            .ok_or_else(|| PlanError::internal(format!("unknown field: {field_id}")))
    }

    pub fn get_outer_query_schema(&self) -> Option<&DFSchemaRef> {
        self.outer_query_schema.as_ref()
    }

    /// Returns the missing-input resolution whose type-checking schema is `schema`.
    pub fn missing_input(&self, schema: &DFSchemaRef) -> Option<&MissingInputResolution> {
        self.missing_input_resolution
            .as_ref()
            .filter(|input| input.applies_to(schema))
    }

    pub fn missing_input_mut(
        &mut self,
        schema: &DFSchemaRef,
    ) -> Option<&mut MissingInputResolution> {
        self.missing_input_resolution
            .as_mut()
            .filter(|input| input.applies_to(schema))
    }

    /// Returns the registered missing-input boundaries.
    pub fn missing_input_boundaries(&self) -> &MissingInputBoundaries {
        &self.missing_input_boundaries
    }

    pub fn register_missing_input_boundary(&mut self, plan: &LogicalPlan) {
        self.missing_input_boundaries.register(plan);
    }

    pub fn enter_missing_input_scope(
        &mut self,
        resolution: MissingInputResolution,
    ) -> MissingInputScope<'_> {
        let previous = self.missing_input_resolution.replace(resolution);
        MissingInputScope {
            state: self,
            previous,
        }
    }

    pub fn get_lateral_projections(&self) -> &[NamedExpr] {
        match &self.aggregate_state {
            AggregateState::Lateral { projections } => projections,
            _ => &[],
        }
    }

    pub fn get_projections_for_grouping(&self) -> &[NamedExpr] {
        match &self.aggregate_state {
            AggregateState::Grouping { projections } => projections.as_ref(),
            _ => &[],
        }
    }

    pub fn get_projections_for_having(&self) -> &[NamedExpr] {
        match &self.aggregate_state {
            AggregateState::Having { projections, .. } => projections.as_ref(),
            _ => &[],
        }
    }

    pub fn get_grouping_for_having(&self) -> &[NamedExpr] {
        match &self.aggregate_state {
            AggregateState::Having { grouping, .. } => grouping.as_ref(),
            _ => &[],
        }
    }

    pub fn enter_query_scope(&mut self, schema: DFSchemaRef) -> QueryScope<'_> {
        self.has_subqueries = true;
        QueryScope::new(self, schema)
    }

    pub fn enter_aggregate_scope(&mut self, aggregate_state: AggregateState) -> AggregateScope<'_> {
        AggregateScope::new(self, aggregate_state)
    }

    pub fn enter_cte_scope(&mut self) -> CteScope<'_> {
        CteScope::new(self)
    }

    pub fn enter_view_scope(&mut self, view: &CatalogTableLookup) -> PlanResult<ViewScope<'_>> {
        if self
            .active_views
            .iter()
            .any(|active| Arc::ptr_eq(active, view))
        {
            return Err(PlanError::invalid(format!(
                "Recursive view: {}",
                view.0.name
            )));
        }
        self.active_views.push(Arc::clone(view));
        Ok(ViewScope {
            previous_ctes: std::mem::take(&mut self.ctes),
            state: self,
        })
    }

    pub fn view_context(&self) -> Option<&ViewResolutionContext> {
        match &self.active_views.last()?.0.kind {
            TableKind::View {
                resolution_context, ..
            } => resolution_context.as_ref(),
            _ => None,
        }
    }

    pub fn get_cte(&self, table_ref: &TableReference) -> Option<Arc<CteInfo>> {
        self.ctes.get(table_ref).cloned()
    }

    pub fn insert_cte(
        &mut self,
        table_ref: TableReference,
        plan: LogicalPlan,
        kind: CteKind,
    ) -> PlanResult<()> {
        let cte = CteInfo::try_new(plan, kind, self)?;
        self.ctes.insert(table_ref, Arc::new(cte));
        Ok(())
    }

    pub fn insert_cte_info(&mut self, table_ref: TableReference, cte: CteInfo) {
        self.ctes.insert(table_ref, Arc::new(cte));
    }

    pub fn next_cte_definition_index(&mut self) -> usize {
        let index = self.next_cte_definition_index;
        self.next_cte_definition_index += 1;
        index
    }

    pub fn register_shared_cte_definition(&mut self, definition: Arc<CteDefinition>) {
        self.shared_cte_definitions.push(definition);
    }

    pub fn shared_cte_definitions(&self) -> &[Arc<CteDefinition>] {
        &self.shared_cte_definitions
    }

    pub fn ctes(&self) -> impl Iterator<Item = &Arc<CteInfo>> {
        self.ctes.values()
    }

    pub fn get_table_sources(&self, key: &TableSourceKey) -> Option<Vec<Arc<dyn TableSource>>> {
        self.table_sources.get(key).map(|sources| sources.0.clone())
    }

    pub fn insert_table_sources(
        &mut self,
        key: TableSourceKey,
        sources: Vec<Arc<dyn TableSource>>,
    ) {
        self.table_sources.insert(key, SharedTableSources(sources));
    }

    pub fn get_lake_path_source(&self, key: &LakePathSourceKey) -> Option<Arc<dyn TableSource>> {
        self.lake_path_sources.get(key).map(|x| Arc::clone(&x.0))
    }

    pub fn insert_lake_path_source(
        &mut self,
        key: LakePathSourceKey,
        source: Arc<dyn TableSource>,
    ) {
        self.lake_path_sources
            .insert(key, SharedTableSource(source));
    }

    pub fn lake_snapshot_pins(&mut self) -> Arc<LakeSnapshotPins> {
        Arc::clone(self.lake_snapshot_pins.get_or_insert_with(Arc::default))
    }

    pub fn existing_lake_snapshot_pins(&self) -> Option<Arc<LakeSnapshotPins>> {
        self.lake_snapshot_pins.clone()
    }

    pub fn get_written_lookup(&self, key: &WrittenLookupKey) -> Option<CatalogTableLookup> {
        self.written_lookups.get(key).cloned()
    }

    pub fn insert_written_lookup(&mut self, key: WrittenLookupKey, lookup: CatalogTableLookup) {
        self.written_lookups.insert(key, lookup);
    }

    pub fn get_catalog_table_lookup(
        &self,
        session_catalog: Option<usize>,
        table: &[String],
    ) -> Option<CatalogTableLookup> {
        self.catalog_table_lookups
            .get(&(session_catalog, table.to_vec()))
            .cloned()
    }

    pub fn insert_catalog_table_lookup(
        &mut self,
        session_catalog: Option<usize>,
        table: Vec<String>,
        lookup: CatalogTableLookup,
    ) {
        self.catalog_table_lookups
            .insert((session_catalog, table), lookup);
    }

    /// Stores a resolved catalog table, coalescing aliases (e.g., case variants in a
    /// case-insensitive catalog) onto the first lookup for that table identity.
    pub fn share_catalog_table(
        &mut self,
        session_catalog: Option<usize>,
        name: Vec<String>,
        status: TableStatus,
        resolved: LakehouseResolvedTable,
    ) -> CatalogTableLookup {
        let (format, unity_table_id) = match &status.kind {
            TableKind::Table { format, .. } => {
                (Some(format.to_ascii_lowercase()), catalog_table_id(&status))
            }
            _ => (None, None),
        };
        let key = SharedCatalogTableKey {
            session_catalog,
            catalog: name.first().cloned(),
            database: status.database.clone(),
            name: status.name.clone(),
            format,
            unity_table_id,
            table_identity: resolved.execution.table_identity.clone(),
        };
        let lookup = Arc::clone(
            self.shared_catalog_tables
                .entry(key)
                .or_insert_with(|| Arc::new((status, Some(resolved)))),
        );
        self.catalog_table_lookups
            .insert((session_catalog, name), Arc::clone(&lookup));
        lookup
    }

    pub fn begin_view_definition(&mut self, is_global: bool) {
        self.view_definition = Some(ViewDefinitionReads::new(is_global));
    }

    pub fn end_view_definition(&mut self) -> ViewDefinitionReads {
        self.view_definition.take().unwrap_or_default()
    }

    pub fn view_definition_mut(&mut self) -> Option<&mut ViewDefinitionReads> {
        self.view_definition.as_mut()
    }

    /// Returns the output attributes of the CTE definitions referenced so far.
    pub fn cte_reference_origins_mut(&mut self) -> &mut HashSet<usize> {
        &mut self.cte_reference_origins
    }

    /// Returns the output attributes of the parameter views referenced so far,
    /// including renewed ones.
    pub fn parameter_view_origins_mut(&mut self) -> &mut HashSet<usize> {
        &mut self.parameter_view_origins
    }

    /// Registers a field of the same attribute as the source field.
    pub fn register_identity_field(&mut self, name: String, source: &str) -> PlanResult<String> {
        let source = self.get_field_info(source)?;
        let (origin, plan_ids) = (source.origin, source.plan_ids.clone());
        Ok(self.register_field_with_origin(name, false, origin, plan_ids))
    }

    /// Returns a reference to a subquery reference plan from state by plan_id.
    pub fn subquery_reference(&self, plan_id: i64) -> Option<&spec::QueryPlan> {
        self.subquery_references.get(&plan_id)
    }

    /// Returns a subquery reference plan from state by plan_id.
    pub fn get_subquery_reference(&self, plan_id: i64) -> Option<spec::QueryPlan> {
        self.subquery_references.get(&plan_id).cloned()
    }

    /// Stores a subquery reference plan in state, returning the previous value if any.
    pub fn insert_subquery_reference(
        &mut self,
        plan_id: i64,
        plan: spec::QueryPlan,
    ) -> Option<spec::QueryPlan> {
        self.subquery_references.insert(plan_id, plan)
    }

    pub fn enter_with_relations_scope(&mut self) -> WithRelationsScope<'_> {
        WithRelationsScope::new(self)
    }

    pub fn enter_config_scope(&mut self) -> ConfigScope<'_> {
        ConfigScope::new(self)
    }

    pub fn set_windows(
        &mut self,
        windows: std::collections::HashMap<String, spec::Window>,
    ) -> std::collections::HashMap<String, spec::Window> {
        std::mem::replace(&mut self.windows, windows)
    }

    pub fn get_window(&self, name: &str) -> Option<&spec::Window> {
        self.windows.get(name)
    }

    // TODO:
    //  1. It's unclear which `PySparkUdfType`s rely on the `arrow_use_large_var_types` config.
    //     While searching through the Spark codebase provides insight into this config's usage,
    //      the relationship remains unclear since we use Arrow for all UDFs.
    //      For now, we're applying this config to all UDFs.
    //      https://github.com/search?q=repo%3Aapache%2Fspark%20%22useLargeVarTypes%22&type=code
    //  2. We are likely overly liberal in setting this flag to `true`.
    //     Evaluate if we are unnecessarily setting this flag to `true` anywhere.

    pub fn config(&self) -> &PlanResolverStateConfig {
        &self.config
    }

    pub fn config_mut(&mut self) -> &mut PlanResolverStateConfig {
        &mut self.config
    }

    pub fn placeholder_value(&self, id: &str) -> Option<&ScalarValue> {
        let key = id.get(1..)?;
        self.param_values.get(key).or_else(|| {
            let index = key.parse::<usize>().ok()?.checked_sub(1)?;
            self.positional_param_values.get(index)
        })
    }

    /// Binds parameters in expressions that must be evaluated during resolution.
    pub fn bind_query_parameters(&self, expr: Expr) -> datafusion_common::Result<Expr> {
        expr.transform(|expr| {
            if let Expr::Placeholder(parameter) = &expr
                && let Some(value) = self.placeholder_value(&parameter.id)
            {
                return Ok(Transformed::yes(Expr::Literal(value.clone(), None)));
            }
            Ok(Transformed::no(expr))
        })
        .data()
    }

    /// Enters a scope where the given lambda function parameters are in scope.
    /// The frame is popped when the scope is dropped.
    pub fn enter_lambda_scope(
        &mut self,
        params: Vec<(String, Option<FieldRef>)>,
    ) -> LambdaScope<'_> {
        LambdaScope::new(self, params)
    }

    /// Resolves a name against the in-scope lambda parameters, innermost first.
    /// Returns the declared spelling of the parameter so that the emitted
    /// lambda variable matches the lambda parameter list exactly, along with
    /// the parameter field if known.
    pub fn resolve_lambda_parameter(&self, name: &str) -> Option<(&str, Option<&FieldRef>)> {
        self.lambda_param_scopes
            .iter()
            .rev()
            .find_map(|frame| frame.iter().find(|(p, _)| p.eq_ignore_ascii_case(name)))
            .map(|(p, f)| (p.as_str(), f.as_ref()))
    }

    pub fn in_lambda_scope(&self) -> bool {
        !self.lambda_param_scopes.is_empty()
    }

    /// Replaces the parameters in the plan by the parameter values in scope.
    pub fn bind_param_values(&self, plan: LogicalPlan) -> PlanResult<LogicalPlan> {
        let plan = if self.positional_param_values.is_empty() {
            plan
        } else {
            plan.with_param_values(ParamValues::from(self.positional_param_values.clone()))?
        };
        if self.param_values.is_empty() {
            Ok(plan)
        } else {
            Ok(plan.with_param_values(ParamValues::from(self.param_values.clone()))?)
        }
    }

    /// Enters a scope where named and positional parameter values are set.
    /// The previous parameter values are restored when the scope is dropped.
    pub fn enter_param_values_scope(
        &mut self,
        named: std::collections::HashMap<String, ScalarValue>,
        positional: Vec<ScalarValue>,
    ) -> ParamValuesScope<'_> {
        ParamValuesScope::new(self, named, positional)
    }
}

/// Scope for parameter values used by IDENTIFIER clause evaluation.
pub(crate) struct ParamValuesScope<'a> {
    state: &'a mut PlanResolverState,
    previous_param_values: std::collections::HashMap<String, ScalarValue>,
    previous_positional_param_values: Vec<ScalarValue>,
}

impl<'a> ParamValuesScope<'a> {
    fn new(
        state: &'a mut PlanResolverState,
        named: std::collections::HashMap<String, ScalarValue>,
        positional: Vec<ScalarValue>,
    ) -> Self {
        let previous_param_values = std::mem::replace(&mut state.param_values, named);
        let previous_positional_param_values =
            std::mem::replace(&mut state.positional_param_values, positional);
        Self {
            state,
            previous_param_values,
            previous_positional_param_values,
        }
    }

    pub(crate) fn state(&mut self) -> &mut PlanResolverState {
        self.state
    }
}

impl Drop for ParamValuesScope<'_> {
    fn drop(&mut self) {
        self.state.param_values = std::mem::take(&mut self.previous_param_values);
        self.state.positional_param_values =
            std::mem::take(&mut self.previous_positional_param_values);
    }
}

pub(crate) struct MissingInputScope<'a> {
    state: &'a mut PlanResolverState,
    previous: Option<MissingInputResolution>,
}

impl MissingInputScope<'_> {
    pub(crate) fn state(&mut self) -> &mut PlanResolverState {
        self.state
    }
}

impl Drop for MissingInputScope<'_> {
    fn drop(&mut self) {
        self.state.missing_input_resolution = self.previous.take();
    }
}

pub(crate) struct QueryScope<'a> {
    state: &'a mut PlanResolverState,
    previous_outer_query_schema: Option<DFSchemaRef>,
    previous_aggregate_state: AggregateState,
}

impl<'a> QueryScope<'a> {
    fn new(state: &'a mut PlanResolverState, schema: DFSchemaRef) -> Self {
        // Subqueries cannot recover missing local inputs solely for correlation.
        // TODO: Resolve the filter's local references before its subqueries so that
        // directly recovered inputs become visible to correlation in either order.
        let schema = PlanResolver::local_schema(&schema, state);
        let previous_outer_query_schema = state.outer_query_schema.replace(schema);
        // Select aliases and grouping bindings belong to their own query scope.
        let previous_aggregate_state = std::mem::take(&mut state.aggregate_state);
        Self {
            state,
            previous_outer_query_schema,
            previous_aggregate_state,
        }
    }

    pub(crate) fn state(&mut self) -> &mut PlanResolverState {
        self.state
    }
}

impl Drop for QueryScope<'_> {
    fn drop(&mut self) {
        self.state.outer_query_schema = self.previous_outer_query_schema.take();
        self.state.aggregate_state = std::mem::take(&mut self.previous_aggregate_state);
    }
}

pub(crate) struct AggregateScope<'a> {
    state: &'a mut PlanResolverState,
    previous_aggregate_state: AggregateState,
}

impl<'a> AggregateScope<'a> {
    fn new(state: &'a mut PlanResolverState, aggregate_state: AggregateState) -> Self {
        let previous_aggregate_state =
            std::mem::replace(&mut state.aggregate_state, aggregate_state);
        Self {
            state,
            previous_aggregate_state,
        }
    }

    pub(crate) fn state(&mut self) -> &mut PlanResolverState {
        self.state
    }
}

impl Drop for AggregateScope<'_> {
    fn drop(&mut self) {
        self.state.aggregate_state = std::mem::take(&mut self.previous_aggregate_state);
    }
}

pub(crate) struct CteScope<'a> {
    state: &'a mut PlanResolverState,
    previous_ctes: HashMap<TableReference, Arc<CteInfo>>,
}

impl<'a> CteScope<'a> {
    fn new(state: &'a mut PlanResolverState) -> Self {
        let previous_ctes = state.ctes.clone();
        Self {
            state,
            previous_ctes,
        }
    }

    pub(crate) fn state(&mut self) -> &mut PlanResolverState {
        self.state
    }
}

impl Drop for CteScope<'_> {
    fn drop(&mut self) {
        self.state.ctes = std::mem::take(&mut self.previous_ctes);
    }
}

pub(crate) struct ViewScope<'a> {
    state: &'a mut PlanResolverState,
    previous_ctes: HashMap<TableReference, Arc<CteInfo>>,
}

impl ViewScope<'_> {
    pub(crate) fn state(&mut self) -> &mut PlanResolverState {
        self.state
    }
}

impl Drop for ViewScope<'_> {
    fn drop(&mut self) {
        self.state.active_views.pop();
        self.state.ctes = std::mem::take(&mut self.previous_ctes);
    }
}

pub(crate) struct ConfigScope<'a> {
    state: &'a mut PlanResolverState,
    previous_config: PlanResolverStateConfig,
}

impl<'a> ConfigScope<'a> {
    fn new(state: &'a mut PlanResolverState) -> Self {
        let previous_config = state.config.clone();
        Self {
            state,
            previous_config,
        }
    }

    pub(crate) fn state(&mut self) -> &mut PlanResolverState {
        self.state
    }
}

impl Drop for ConfigScope<'_> {
    fn drop(&mut self) {
        self.state.config = std::mem::take(&mut self.previous_config);
    }
}

/// Scope for the parameter names of a lambda function being resolved.
pub(crate) struct LambdaScope<'a> {
    state: &'a mut PlanResolverState,
}

impl<'a> LambdaScope<'a> {
    fn new(state: &'a mut PlanResolverState, params: Vec<(String, Option<FieldRef>)>) -> Self {
        state.lambda_param_scopes.push(params);
        Self { state }
    }

    pub(crate) fn state(&mut self) -> &mut PlanResolverState {
        self.state
    }
}

impl Drop for LambdaScope<'_> {
    fn drop(&mut self) {
        self.state.lambda_param_scopes.pop();
    }
}

/// Scope for WithRelations subquery references.
pub(crate) struct WithRelationsScope<'a> {
    state: &'a mut PlanResolverState,
    previous_subquery_references: HashMap<i64, spec::QueryPlan>,
}

impl<'a> WithRelationsScope<'a> {
    fn new(state: &'a mut PlanResolverState) -> Self {
        let previous_subquery_references = std::mem::take(&mut state.subquery_references);
        Self {
            state,
            previous_subquery_references,
        }
    }

    pub(crate) fn state(&mut self) -> &mut PlanResolverState {
        self.state
    }
}

impl Drop for WithRelationsScope<'_> {
    fn drop(&mut self) {
        self.state.subquery_references = std::mem::take(&mut self.previous_subquery_references);
    }
}
