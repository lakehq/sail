// SPDX-License-Identifier: Apache-2.0

use std::any::Any;
use std::collections::HashSet;
use std::sync::Arc;

use arrow::array::BooleanArray;
use arrow::record_batch::RecordBatch;
use arrow_schema::{Field, Schema};
use async_trait::async_trait;
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{Result as DataFusionResult, exec_datafusion_err};
use educe::Educe;
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::{CreateTemporaryViewColumnOptions, CreateTemporaryViewOptions};
use sail_common_datafusion::catalog::{
    TemporaryViewPlan, TemporaryViewSource, UnifiedViewCapturedSource,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::registry::PinnedPlanBuilder;
use sail_plan_core::graph::{
    ColumnReference, Expression, ExpressionKind, Metadata, MetadataEntry, Origin, PlanGraph,
    PlanRoot, Project, Relation, RelationKind, SelectItem, SurfaceRelationOp, UnresolvedColumn,
};

use crate::operation::StoredUnifiedView;
use crate::services::command::bool_result_schema;

#[derive(Debug, Clone)]
pub(super) struct PlannedViewColumn {
    pub(super) name: String,
    pub(super) comment: Option<String>,
}

pub(super) struct CreateTempViewBuilder {
    pub(super) view_name: String,
    pub(super) is_global: bool,
    pub(super) columns: Option<Vec<PlannedViewColumn>>,
    pub(super) if_not_exists: bool,
    pub(super) replace: bool,
    pub(super) comment: Option<String>,
    pub(super) properties: Vec<(String, String)>,
    pub(super) orig_schema: Arc<Schema>,
    pub(super) stored_view: StoredUnifiedView,
    pub(super) captured_sources: Vec<UnifiedViewCapturedSource>,
    pub(super) source: Option<TemporaryViewSource>,
}

#[async_trait]
impl PinnedPlanBuilder for CreateTempViewBuilder {
    fn requires_driver_handle(&self) -> bool {
        true
    }

    async fn build(
        &self,
        _inputs: Vec<Arc<dyn ExecutionPlan>>,
        _state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let orig_schema = Arc::clone(&self.orig_schema);
        let (schema, column_options) = if let Some(cols) = &self.columns {
            if cols.len() != orig_schema.fields().len() {
                return Err(PlanBackendError::Unsupported(format!(
                    "temporary view column count ({}) does not match input schema ({})",
                    cols.len(),
                    orig_schema.fields().len()
                )));
            }
            let renamed_fields: Vec<Arc<Field>> = orig_schema
                .fields()
                .iter()
                .zip(cols.iter())
                .map(|(f, c)| Arc::new(f.as_ref().clone().with_name(c.name.clone())))
                .collect();
            let renamed_schema = Arc::new(Schema::new_with_metadata(
                renamed_fields,
                orig_schema.metadata().clone(),
            ));
            let col_opts = cols
                .iter()
                .map(|c| CreateTemporaryViewColumnOptions {
                    comment: c.comment.clone(),
                })
                .collect();
            (renamed_schema, col_opts)
        } else {
            (Arc::clone(&orig_schema), Vec::new())
        };
        let stored_view = if !orig_schema.fields().is_empty()
            && has_unique_case_insensitive_fields(orig_schema.as_ref())
            && (has_output_column_change(&self.stored_view.graph)
                || !self.captured_sources.is_empty()
                || self.columns.is_some())
        {
            let mut graph = (*self.stored_view.graph).clone();
            if let PlanRoot::Relation(root_relation) = graph.root() {
                let mut items = Vec::with_capacity(orig_schema.fields().len());
                for (orig_f, out_f) in orig_schema.fields().iter().zip(schema.fields().iter()) {
                    let orig_sym = graph.intern_symbol(orig_f.name())?;
                    let out_sym = graph.intern_symbol(out_f.name())?;
                    let mut col_expr = graph.add_expression(Expression::new(
                        ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                            qualifier: Vec::new(),
                            name: orig_sym,
                            plan_id: None,
                            is_metadata_column: false,
                            resolved_index: None,
                        })),
                        Origin::none(),
                    ))?;
                    if arrow_type_contains_struct(out_f.data_type())
                        && let Ok(target_dt) =
                            add_arrow_data_type_to_graph(&mut graph, out_f.data_type())
                    {
                        col_expr = graph.add_expression(Expression::new(
                            ExpressionKind::Cast(sail_plan_core::graph::CastExpression {
                                expression: col_expr,
                                target_type: target_dt,
                                naming: sail_plan_core::graph::CastNaming::Cast,
                                is_try: false,
                            }),
                            Origin::none(),
                        ))?;
                    }
                    let metadata = if out_f.metadata().is_empty() {
                        Some(Metadata::empty())
                    } else {
                        let mut entries = Vec::with_capacity(out_f.metadata().len());
                        for (k, v) in out_f.metadata() {
                            entries.push(MetadataEntry {
                                key: graph.intern_symbol(k)?,
                                value: graph.intern_symbol(v)?,
                            });
                        }
                        Some(Metadata { entries })
                    };
                    items.push(SelectItem::Expression {
                        expression: col_expr,
                        alias: Some(out_sym),
                        metadata,
                    });
                }
                let proj_id = graph.add_relation_detached(Relation::new(
                    RelationKind::Project(Project {
                        input: root_relation,
                        items,
                    }),
                    Origin::none(),
                ))?;
                graph.set_relation_root(proj_id)?;
                graph = graph.compact()?;
            }
            StoredUnifiedView {
                graph: Arc::new(graph),
                resources: self.stored_view.resources.clone(),
                origins: self.stored_view.origins.clone(),
            }
        } else {
            self.stored_view.clone()
        };
        let definition: Arc<dyn Any + Send + Sync> = Arc::new(stored_view);
        Ok(Arc::new(CreateUnifiedTempViewExec::new(
            CreateUnifiedTempViewSpec {
                view_name: self.view_name.clone(),
                is_global: self.is_global,
                definition,
                view_schema: schema,
                captured_sources: self.captured_sources.clone(),
                columns: column_options,
                if_not_exists: self.if_not_exists,
                replace: self.replace,
                comment: self.comment.clone(),
                properties: self.properties.clone(),
                source: self.source.clone(),
            },
        )))
    }
}

#[derive(Educe)]
#[educe(Debug)]
struct CreateUnifiedTempViewSpec {
    view_name: String,
    is_global: bool,
    #[educe(Debug(ignore))]
    definition: Arc<dyn Any + Send + Sync>,
    view_schema: Arc<Schema>,
    captured_sources: Vec<UnifiedViewCapturedSource>,
    columns: Vec<CreateTemporaryViewColumnOptions>,
    if_not_exists: bool,
    replace: bool,
    comment: Option<String>,
    properties: Vec<(String, String)>,
    source: Option<TemporaryViewSource>,
}

#[derive(Debug)]
struct CreateUnifiedTempViewExec {
    spec: CreateUnifiedTempViewSpec,
    output_schema: Arc<Schema>,
    plan_properties: Arc<PlanProperties>,
}

impl CreateUnifiedTempViewExec {
    fn new(spec: CreateUnifiedTempViewSpec) -> Self {
        let output_schema = bool_result_schema();
        let plan_properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&output_schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            spec,
            output_schema,
            plan_properties,
        }
    }
}

impl DisplayAs for CreateUnifiedTempViewExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "CreateUnifiedTempViewExec: {} (global={})",
            self.spec.view_name, self.spec.is_global
        )
    }
}

impl ExecutionPlan for CreateUnifiedTempViewExec {
    fn name(&self) -> &str {
        "CreateUnifiedTempViewExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.plan_properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DataFusionResult<TreeNodeRecursion>,
    ) -> DataFusionResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        _partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let view_name = self.spec.view_name.clone();
        let is_global = self.spec.is_global;
        let options = CreateTemporaryViewOptions {
            input: TemporaryViewPlan::Unified {
                definition: Arc::clone(&self.spec.definition),
                schema: Arc::clone(&self.spec.view_schema),
                captured_sources: self.spec.captured_sources.clone(),
            },
            columns: self.spec.columns.clone(),
            if_not_exists: self.spec.if_not_exists,
            replace: self.spec.replace,
            comment: self.spec.comment.clone(),
            properties: self.spec.properties.clone(),
            source: self.spec.source.clone(),
        };
        let output_schema = Arc::clone(&self.output_schema);
        let stream_schema = Arc::clone(&output_schema);
        let stream = futures::stream::once(async move {
            let manager = context.extension::<CatalogManager>()?;
            if is_global {
                manager
                    .create_global_temporary_view(&view_name, options)
                    .await
                    .map_err(|e| exec_datafusion_err!("{e}"))?;
            } else {
                manager
                    .create_temporary_view(&view_name, options)
                    .await
                    .map_err(|e| exec_datafusion_err!("{e}"))?;
            }
            let batch = RecordBatch::try_new(
                output_schema,
                vec![Arc::new(BooleanArray::from(vec![true]))],
            )?;
            Ok(batch)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            stream_schema,
            stream,
        )))
    }
}

fn has_output_column_change(graph: &PlanGraph) -> bool {
    let PlanRoot::Relation(mut cur) = graph.root() else {
        return false;
    };
    let mut visited = vec![false; graph.relations().len()];
    loop {
        let idx = cur.0 as usize;
        if idx >= visited.len() || visited[idx] {
            return false;
        }
        visited[idx] = true;
        let Some(relation) = graph.relation(cur) else {
            return false;
        };
        match &relation.kind {
            RelationKind::Scan(_) => return true,
            RelationKind::Project(project) => {
                return project.items.iter().any(|item| match item {
                    SelectItem::Wildcard { .. } | SelectItem::Regex { .. } => true,
                    SelectItem::Expression { expression, .. } => matches!(
                        graph.expression(*expression).map(|e| &e.kind),
                        Some(ExpressionKind::Wildcard { .. })
                    ),
                });
            }
            RelationKind::Filter(f) => cur = f.input,
            RelationKind::SubqueryAlias(s) => cur = s.input,
            RelationKind::Sort(s) => cur = s.input,
            RelationKind::Limit(l) => cur = l.input,
            RelationKind::Tail(t) => cur = t.input,
            RelationKind::Repartition(r) => cur = r.input,
            RelationKind::Sample(s) => cur = s.input,
            RelationKind::Distinct(d) => cur = d.input,
            RelationKind::WithCtes(w) => cur = w.input,
            RelationKind::WithRelations(w) => cur = w.root,
            RelationKind::SurfaceOp(
                SurfaceRelationOp::TableSample { input, .. }
                | SurfaceRelationOp::Deduplicate { input, .. },
            ) => cur = *input,
            _ => return false,
        }
    }
}

fn has_unique_case_insensitive_fields(schema: &Schema) -> bool {
    let mut seen = HashSet::with_capacity(schema.fields().len());
    schema
        .fields()
        .iter()
        .all(|f| seen.insert(f.name().to_ascii_lowercase()))
}

fn arrow_type_contains_struct(dt: &arrow_schema::DataType) -> bool {
    match dt {
        arrow_schema::DataType::Struct(_) => true,
        arrow_schema::DataType::List(f)
        | arrow_schema::DataType::LargeList(f)
        | arrow_schema::DataType::FixedSizeList(f, _)
        | arrow_schema::DataType::ListView(f)
        | arrow_schema::DataType::LargeListView(f)
        | arrow_schema::DataType::Map(f, _) => arrow_type_contains_struct(f.data_type()),
        _ => false,
    }
}

fn add_arrow_data_type_to_graph(
    graph: &mut PlanGraph,
    dt: &arrow_schema::DataType,
) -> PlanBackendResult<sail_plan_core::graph::DataTypeId> {
    use sail_plan_core::graph::{DataType, Field, TimeUnit, TimestampZone};

    let convert_field =
        |graph: &mut PlanGraph, f: &arrow_schema::Field| -> PlanBackendResult<Field> {
            let name = graph.intern_symbol(f.name())?;
            let data_type = add_arrow_data_type_to_graph(graph, f.data_type())?;
            let mut entries = Vec::with_capacity(f.metadata().len());
            for (k, v) in f.metadata() {
                entries.push(MetadataEntry {
                    key: graph.intern_symbol(k)?,
                    value: graph.intern_symbol(v)?,
                });
            }
            Ok(Field {
                name,
                data_type,
                nullable: f.is_nullable(),
                metadata: Metadata { entries },
            })
        };
    let conv = match dt {
        arrow_schema::DataType::Null => DataType::Null,
        arrow_schema::DataType::Boolean => DataType::Boolean,
        arrow_schema::DataType::Int8 => DataType::Int8,
        arrow_schema::DataType::Int16 => DataType::Int16,
        arrow_schema::DataType::Int32 => DataType::Int32,
        arrow_schema::DataType::Int64 => DataType::Int64,
        arrow_schema::DataType::UInt8 => DataType::UInt8,
        arrow_schema::DataType::UInt16 => DataType::UInt16,
        arrow_schema::DataType::UInt32 => DataType::UInt32,
        arrow_schema::DataType::UInt64 => DataType::UInt64,
        arrow_schema::DataType::Float16 => DataType::Float16,
        arrow_schema::DataType::Float32 => DataType::Float32,
        arrow_schema::DataType::Float64 => DataType::Float64,
        arrow_schema::DataType::Decimal32(p, s)
        | arrow_schema::DataType::Decimal64(p, s)
        | arrow_schema::DataType::Decimal128(p, s) => DataType::Decimal128 {
            precision: *p,
            scale: *s,
        },
        arrow_schema::DataType::Decimal256(p, s) => DataType::Decimal256 {
            precision: *p,
            scale: *s,
        },
        arrow_schema::DataType::Utf8 => DataType::Utf8,
        arrow_schema::DataType::LargeUtf8 => DataType::LargeUtf8,
        arrow_schema::DataType::Utf8View => DataType::Utf8View,
        arrow_schema::DataType::Binary => DataType::Binary,
        arrow_schema::DataType::LargeBinary => DataType::LargeBinary,
        arrow_schema::DataType::BinaryView => DataType::BinaryView,
        arrow_schema::DataType::FixedSizeBinary(size) => DataType::FixedSizeBinary { size: *size },
        arrow_schema::DataType::Date32 => DataType::Date32,
        arrow_schema::DataType::Date64 => DataType::Date64,
        arrow_schema::DataType::Time32(unit) => DataType::Time32 {
            unit: match unit {
                arrow_schema::TimeUnit::Second => TimeUnit::Second,
                arrow_schema::TimeUnit::Millisecond => TimeUnit::Millisecond,
                arrow_schema::TimeUnit::Microsecond => TimeUnit::Microsecond,
                arrow_schema::TimeUnit::Nanosecond => TimeUnit::Nanosecond,
            },
        },
        arrow_schema::DataType::Time64(unit) => DataType::Time64 {
            unit: match unit {
                arrow_schema::TimeUnit::Second => TimeUnit::Second,
                arrow_schema::TimeUnit::Millisecond => TimeUnit::Millisecond,
                arrow_schema::TimeUnit::Microsecond => TimeUnit::Microsecond,
                arrow_schema::TimeUnit::Nanosecond => TimeUnit::Nanosecond,
            },
        },
        arrow_schema::DataType::Timestamp(unit, tz) => DataType::Timestamp {
            unit: match unit {
                arrow_schema::TimeUnit::Second => TimeUnit::Second,
                arrow_schema::TimeUnit::Millisecond => TimeUnit::Millisecond,
                arrow_schema::TimeUnit::Microsecond => TimeUnit::Microsecond,
                arrow_schema::TimeUnit::Nanosecond => TimeUnit::Nanosecond,
            },
            zone: match tz {
                Some(z) => TimestampZone::Named(graph.intern_symbol(z.as_ref())?),
                None => TimestampZone::None,
            },
        },
        arrow_schema::DataType::List(f) => DataType::List {
            item: convert_field(graph, f.as_ref())?,
        },
        arrow_schema::DataType::LargeList(f) => DataType::LargeList {
            item: convert_field(graph, f.as_ref())?,
        },
        arrow_schema::DataType::FixedSizeList(f, len) => DataType::FixedSizeList {
            item: convert_field(graph, f.as_ref())?,
            length: *len,
        },
        arrow_schema::DataType::Struct(fields) => {
            let mut out = Vec::with_capacity(fields.len());
            for f in fields {
                out.push(convert_field(graph, f.as_ref())?);
            }
            DataType::Struct { fields: out }
        }
        arrow_schema::DataType::Map(entry, keys_sorted) => {
            let arrow_schema::DataType::Struct(kv) = entry.data_type() else {
                return Err(PlanBackendError::Admission("invalid map entry".to_string()));
            };
            if kv.len() != 2 {
                return Err(PlanBackendError::Admission("invalid map arity".to_string()));
            }
            let entry_name = graph.intern_symbol(entry.name())?;
            let key = convert_field(graph, kv[0].as_ref())?;
            let value = convert_field(graph, kv[1].as_ref())?;
            DataType::Map {
                entry_name,
                key,
                value,
                keys_sorted: *keys_sorted,
            }
        }
        _ => {
            return Err(PlanBackendError::Admission(format!(
                "unsupported view cast data type: {dt:?}"
            )));
        }
    };
    Ok(graph.add_data_type(conv)?)
}
