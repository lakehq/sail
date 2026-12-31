// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::Schema;
use chrono::{DateTime, SecondsFormat};
use datafusion_common::ScalarValue;
use sail_common_datafusion::datasource::{DataSourceRegistry, OptionLayer, SourceInfo};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_plan_analyzer::analysis::ExternalSourceDescription;
use sail_plan_backend::error::PlanBackendError;
use sail_plan_backend::registry::{
    PinnedSource, ResourceBindingKey, ResourceRegistry, SnapshotAcquisitionKey,
};
use sail_plan_core::graph::{
    CastExpression, CastNaming, DataType, Expression, ExpressionFragment, ExpressionKind, Origin,
    PlanRoot, RelationKind, SelectItem, TimeUnit, TimestampZone,
};
use sail_plan_engine::runtime::SnapshotLookupSelector;

use crate::compile;
use crate::config::next_operation_id;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::{CatalogLookupState, PlanningOperation};
use crate::services::function::{ConstantEvalOutcome, evaluate_constant_expression};
use crate::services::source::SourceResolutionContext;
use crate::services::source::helpers::{
    DataSourceScanAdapter, apply_hidden_metadata_columns, build_external_description_with_hidden,
    format_temporal_selector_tag, metadata_selector_tag,
};

impl SourceResolutionContext<'_> {
    pub(in crate::services::source) async fn resolve_data_source_by_path(
        &self,
        registry: &mut ResourceRegistry,
        catalog_state: &CatalogLookupState,
        format: String,
        paths: Vec<String>,
        mut options: Vec<(String, String)>,
        explicit_schema: Option<Schema>,
    ) -> PlanServiceResult<ExternalSourceDescription> {
        let selector_opts = self.selector_options(&format, catalog_state).await?;
        let temporal_tag = format_temporal_selector_tag(&selector_opts);
        options.extend(selector_opts);
        let identifier = paths.join(",");
        let meta_tag = metadata_selector_tag(self.metadata_references);
        let has_explicit_schema = explicit_schema.is_some();
        let acquisition_key = SnapshotAcquisitionKey {
            format: format.clone(),
            identifier: identifier.clone(),
            selector: format!("{}{temporal_tag}{meta_tag}", self.selector_key),
        };

        let mut hidden_columns = Vec::new();
        let pinned = if self.metadata_references.is_empty()
            && !has_explicit_schema
            && let Some(existing) = registry.pins().get(&acquisition_key)
        {
            existing
        } else {
            let data_source_registry = self.context.extension::<DataSourceRegistry>()?;
            let data_source = data_source_registry.get_data_source(&format)?;
            let source_info = SourceInfo {
                paths,
                lakehouse_table: None,
                schema: explicit_schema,
                constraints: Default::default(),
                partition_by: vec![],
                bucket_by: None,
                sort_order: vec![],
                options: vec![OptionLayer::OptionList { items: options }],
                read_case_sensitive: self.config.case_sensitive,
                snapshot_pins: None,
            };
            let table_source = data_source
                .create_source(&self.context.state(), source_info)
                .await?;
            let (table_source, added_hidden) = apply_hidden_metadata_columns(
                data_source_registry.as_ref(),
                table_source,
                self.metadata_references,
                self.config.case_sensitive,
            )?;
            hidden_columns = added_hidden;
            let provider =
                DataSourceScanAdapter::into_pinned_provider(Arc::clone(&data_source), table_source);
            let arrow_schema = provider.schema();
            let snapshot_version = (!temporal_tag.is_empty() || self.selector_key != "latest")
                .then(|| format!("{}{temporal_tag}", self.selector_key));
            let binding_key = ResourceBindingKey {
                format,
                identifier,
                snapshot_version: snapshot_version.clone(),
            };
            let pinned = PinnedSource {
                binding_key,
                provider,
                arrow_schema,
                snapshot_version,
            };
            if hidden_columns.is_empty() && !has_explicit_schema {
                registry.pins().get_or_insert(acquisition_key, pinned)
            } else {
                pinned
            }
        };

        registry.register_source(self.scope_id, pinned.clone());
        build_external_description_with_hidden(&pinned, &hidden_columns)
    }

    pub(in crate::services::source) async fn selector_options(
        &self,
        format: &str,
        catalog_state: &CatalogLookupState,
    ) -> PlanServiceResult<Vec<(String, String)>> {
        let lake_source = self
            .context
            .extension::<DataSourceRegistry>()
            .ok()
            .and_then(|reg| reg.get_lake_source(&format.to_ascii_lowercase()).ok());
        let version_key = lake_source
            .as_ref()
            .map(|src| src.version_option_key())
            .unwrap_or("versionAsOf");
        let ref_key = if lake_source
            .as_ref()
            .is_some_and(|src| src.write_capabilities().staged_table_replace)
        {
            "ref"
        } else {
            version_key
        };
        match self.selector {
            SnapshotLookupSelector::Latest => Ok(Vec::new()),
            SnapshotLookupSelector::Version(version) => {
                Ok(vec![(version_key.to_string(), version.to_string())])
            }
            SnapshotLookupSelector::TimestampMicroseconds(micros) => {
                let seconds = micros.div_euclid(1_000_000);
                let nanos = (micros.rem_euclid(1_000_000) * 1_000) as u32;
                let dt = DateTime::from_timestamp(seconds, nanos).ok_or_else(|| {
                    PlanServiceError::InvalidInput(format!(
                        "invalid time travel timestamp: {micros}"
                    ))
                })?;
                Ok(vec![(
                    "timestampAsOf".to_string(),
                    dt.to_rfc3339_opts(SecondsFormat::Micros, true),
                )])
            }
            SnapshotLookupSelector::BranchOrTag(reference) => {
                Ok(vec![(ref_key.to_string(), reference.clone())])
            }
            SnapshotLookupSelector::VersionExpression { fragment, .. } => {
                let scalar = self
                    .evaluate_temporal_fragment(fragment, false, catalog_state)
                    .await?;
                match scalar {
                    ScalarValue::Int64(Some(v)) => {
                        Ok(vec![(version_key.to_string(), v.to_string())])
                    }
                    ScalarValue::Int32(Some(v)) => {
                        Ok(vec![(version_key.to_string(), v.to_string())])
                    }
                    ScalarValue::Int16(Some(v)) => {
                        Ok(vec![(version_key.to_string(), v.to_string())])
                    }
                    ScalarValue::Int8(Some(v)) => {
                        Ok(vec![(version_key.to_string(), v.to_string())])
                    }
                    ScalarValue::Utf8(Some(s))
                    | ScalarValue::LargeUtf8(Some(s))
                    | ScalarValue::Utf8View(Some(s)) => Ok(vec![(ref_key.to_string(), s)]),
                    other => Err(PlanServiceError::InvalidInput(format!(
                        "invalid time travel version value: {other}"
                    ))),
                }
            }
            SnapshotLookupSelector::TimestampExpression { fragment, .. } => {
                let scalar = self
                    .evaluate_temporal_fragment(fragment, true, catalog_state)
                    .await?;
                match scalar {
                    ScalarValue::TimestampMicrosecond(Some(micros), _) => {
                        let seconds = micros.div_euclid(1_000_000);
                        let nanos = (micros.rem_euclid(1_000_000) * 1_000) as u32;
                        let dt = DateTime::from_timestamp(seconds, nanos).ok_or_else(|| {
                            PlanServiceError::InvalidInput(format!(
                                "invalid time travel timestamp: {micros}"
                            ))
                        })?;
                        Ok(vec![(
                            "timestampAsOf".to_string(),
                            dt.to_rfc3339_opts(SecondsFormat::Micros, true),
                        )])
                    }
                    ScalarValue::Utf8(Some(s))
                    | ScalarValue::LargeUtf8(Some(s))
                    | ScalarValue::Utf8View(Some(s)) => Ok(vec![("timestampAsOf".to_string(), s)]),
                    other => Err(PlanServiceError::InvalidInput(format!(
                        "invalid time travel timestamp value: {other}"
                    ))),
                }
            }
        }
    }

    async fn evaluate_temporal_fragment(
        &self,
        fragment: &ExpressionFragment,
        cast_to_timestamp: bool,
        catalog_state: &CatalogLookupState,
    ) -> PlanServiceResult<ScalarValue> {
        let mut eval_graph = fragment.to_eval_graph().map_err(PlanBackendError::from)?;
        if cast_to_timestamp
            && let PlanRoot::Relation(root_id) = eval_graph.root()
            && let Some(RelationKind::Project(proj)) =
                eval_graph.relation(root_id).map(|r| &r.kind).cloned()
            && let Some(SelectItem::Expression {
                expression,
                alias,
                metadata,
            }) = proj.items.first().cloned()
        {
            let origin = eval_graph
                .expression(expression)
                .map(|e| e.origin)
                .unwrap_or(Origin::none());
            let target_type = eval_graph
                .add_data_type(DataType::Timestamp {
                    unit: TimeUnit::Microsecond,
                    zone: TimestampZone::Local,
                })
                .map_err(PlanBackendError::from)?;
            let cast_expr = eval_graph
                .add_expression(Expression::new(
                    ExpressionKind::Cast(CastExpression {
                        expression,
                        target_type,
                        naming: CastNaming::Cast,
                        is_try: false,
                    }),
                    origin,
                ))
                .map_err(PlanBackendError::from)?;
            if let Some(relation) = eval_graph.relation_mut(root_id)
                && let RelationKind::Project(p) = &mut relation.kind
            {
                p.items = vec![SelectItem::Expression {
                    expression: cast_expr,
                    alias,
                    metadata,
                }];
            }
        }
        let mut child_eval = self.eval_context.clone();
        child_eval.operation_id = next_operation_id();
        eval_graph.set_operation_id(child_eval.operation_id);
        let mut child_op = PlanningOperation::with_snapshot(
            self.context,
            self.config,
            Arc::clone(&self.kernels),
            child_eval,
            catalog_state.clone(),
            self.sql_frontend.clone(),
        );
        let analyzed = Box::pin(compile::analyze(&mut child_op, eval_graph)).await?;
        let analyzed_graph = analyzed.graph();
        let PlanRoot::Relation(analyzed_root) = analyzed_graph.root() else {
            return Err(PlanServiceError::InvalidInput(
                "time travel expression produced invalid plan".to_string(),
            ));
        };
        let Some(RelationKind::Project(proj)) =
            analyzed_graph.relation(analyzed_root).map(|r| &r.kind)
        else {
            return Err(PlanServiceError::InvalidInput(
                "time travel expression produced invalid projection".to_string(),
            ));
        };
        let Some(SelectItem::Expression { expression, .. }) = proj.items.first() else {
            return Err(PlanServiceError::InvalidInput(
                "time travel expression produced no value".to_string(),
            ));
        };
        match evaluate_constant_expression(
            analyzed_graph,
            *expression,
            child_op.kernels.as_ref(),
            &child_op.registry,
        ) {
            ConstantEvalOutcome::Value(scalar) => Ok(scalar),
            ConstantEvalOutcome::NotFoldable => Err(PlanServiceError::InvalidInput(
                "time travel expression must be a foldable constant".to_string(),
            )),
            ConstantEvalOutcome::Error(err) => Err(err),
        }
    }
}

pub(in crate::services::source) fn looks_like_url(path: &str) -> bool {
    path.split_once("://").is_some_and(|(scheme, _)| {
        scheme.len() > 1
            && scheme
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
    })
}
