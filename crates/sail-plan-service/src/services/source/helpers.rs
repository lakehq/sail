// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::Schema;
use async_trait::async_trait;
use datafusion::datasource::source_as_provider;
use datafusion::execution::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_expr::{Expr, TableProviderFilterPushDown, TableSource};
use sail_common_datafusion::datasource::{DataSource, DataSourceRegistry};
use sail_common_datafusion::streaming::source::{StreamSource, StreamSourceTableProvider};
use sail_physical_plan::streaming::source_unwrap::StreamSourceUnwrapExec;
use sail_plan_analyzer::analysis::ExternalSourceDescription;
use sail_plan_backend::arrow::schema_from_arrow;
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::registry::{PinnedScanProvider, PinnedSource, TableProviderScanAdapter};
use sail_plan_core::graph::{SourceCapabilities, SymbolTable};
use sail_plan_engine::runtime::{DecodedSourceOption, SnapshotLookupSelector};

use crate::error::PlanServiceResult;

const HIDDEN_METADATA_FIELD_KEY: &str = "__sail_hidden_metadata";

pub(in crate::services::source) struct DataSourceScanAdapter {
    data_source: Arc<dyn DataSource>,
    table_source: Arc<dyn TableSource>,
}

impl DataSourceScanAdapter {
    pub(in crate::services::source) fn into_pinned_provider(
        data_source: Arc<dyn DataSource>,
        table_source: Arc<dyn TableSource>,
    ) -> Arc<dyn PinnedScanProvider> {
        if let Ok(provider) = source_as_provider(&table_source) {
            if let Some(stream_provider) = provider.downcast_ref::<StreamSourceTableProvider>() {
                return Arc::new(StreamSourceScanAdapter {
                    source: Arc::clone(stream_provider.source()),
                });
            }
            Arc::new(TableProviderScanAdapter::new(provider))
        } else {
            Arc::new(Self {
                data_source,
                table_source,
            })
        }
    }
}

#[async_trait]
impl PinnedScanProvider for DataSourceScanAdapter {
    fn schema(&self) -> Arc<Schema> {
        self.table_source.schema()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> PlanBackendResult<Vec<TableProviderFilterPushDown>> {
        Ok(self.table_source.supports_filters_pushdown(filters)?)
    }

    async fn scan(
        &self,
        state: &SessionState,
        projection: Option<&[usize]>,
        filters: &[Expr],
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        if let Ok(provider) = source_as_provider(&self.table_source)
            && let Some(stream_provider) = provider.downcast_ref::<StreamSourceTableProvider>()
        {
            let proj_vec = projection.map(|p| p.to_vec());
            let raw = stream_provider
                .source()
                .scan(state, proj_vec.as_ref(), filters, None)
                .await?;
            return Ok(Arc::new(StreamSourceUnwrapExec::try_new(raw)?));
        }
        let plan = self
            .data_source
            .create_physical_scan(
                state,
                Arc::clone(&self.table_source),
                projection,
                filters,
                None,
            )
            .await?;
        Ok(plan)
    }
}

struct StreamSourceScanAdapter {
    source: Arc<dyn StreamSource>,
}

#[async_trait]
impl PinnedScanProvider for StreamSourceScanAdapter {
    fn schema(&self) -> Arc<Schema> {
        self.source.data_schema()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> PlanBackendResult<Vec<TableProviderFilterPushDown>> {
        Ok(vec![
            TableProviderFilterPushDown::Unsupported;
            filters.len()
        ])
    }

    async fn scan(
        &self,
        state: &SessionState,
        projection: Option<&[usize]>,
        filters: &[Expr],
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let proj_vec = projection.map(|p| p.to_vec());
        let raw = self
            .source
            .scan(state, proj_vec.as_ref(), filters, None)
            .await?;
        Ok(Arc::new(StreamSourceUnwrapExec::try_new(raw)?))
    }
}

pub(in crate::services::source) fn option_pairs(
    options: &[DecodedSourceOption],
) -> Vec<(String, String)> {
    options
        .iter()
        .map(|option| (option.key.clone(), option.value.clone()))
        .collect()
}

pub(in crate::services::source) fn format_temporal_selector_tag(
    options: &[(String, String)],
) -> String {
    if options.is_empty() {
        return String::new();
    }
    let mut out = String::from("|temporal:");
    for (i, (k, v)) in options.iter().enumerate() {
        if i > 0 {
            out.push('&');
        }
        out.push_str(k);
        out.push('=');
        out.push_str(v);
    }
    out
}

pub(in crate::services::source) fn selector_tag(selector: &SnapshotLookupSelector) -> String {
    match selector {
        SnapshotLookupSelector::Latest => "latest".to_string(),
        SnapshotLookupSelector::Version(version) => format!("version:{version}"),
        SnapshotLookupSelector::TimestampMicroseconds(timestamp) => {
            format!("timestamp:{timestamp}")
        }
        SnapshotLookupSelector::BranchOrTag(reference) => format!("ref:{reference}"),
        SnapshotLookupSelector::VersionExpression { expression, .. } => {
            format!("version_expr:{}", expression.0)
        }
        SnapshotLookupSelector::TimestampExpression { expression, .. } => {
            format!("timestamp_expr:{}", expression.0)
        }
    }
}

pub(in crate::services::source) fn metadata_selector_tag(
    metadata_references: &[Vec<String>],
) -> String {
    if metadata_references.is_empty() {
        String::new()
    } else {
        format!(":meta={}", metadata_references.len())
    }
}

pub(in crate::services::source) fn apply_hidden_metadata_columns(
    data_source_registry: &DataSourceRegistry,
    table_source: Arc<dyn TableSource>,
    metadata_references: &[Vec<String>],
    case_sensitive: bool,
) -> PlanServiceResult<(Arc<dyn TableSource>, Vec<String>)> {
    if metadata_references.is_empty() {
        return Ok((table_source, Vec::new()));
    }
    let base_schema = table_source.schema();
    let matches = |a: &str, b: &str| {
        if case_sensitive {
            a == b
        } else {
            a.eq_ignore_ascii_case(b)
        }
    };
    let requested = |name: &str, child: Option<&str>| {
        if base_schema.fields().iter().any(|f| matches(f.name(), name)) {
            return false;
        }
        metadata_references.iter().any(|parts| {
            for split in 0..parts.len() {
                let root = &parts[split];
                if !matches(name, root) {
                    continue;
                }
                let inner = &parts[(split + 1)..];
                if inner.is_empty()
                    || child.is_some_and(|child_name| matches(inner[0].as_str(), child_name))
                {
                    return true;
                }
            }
            false
        })
    };
    for (_, lake) in data_source_registry.lake_sources()? {
        if let Some(scan) = lake.with_metadata_columns(table_source.as_ref(), &requested)? {
            let metadata_schema = scan.source.schema();
            let hidden = metadata_schema
                .fields()
                .iter()
                .filter(|f| {
                    !base_schema
                        .fields()
                        .iter()
                        .any(|bf| matches(bf.name(), f.name()))
                })
                .map(|f| f.name().clone())
                .collect::<Vec<_>>();
            return Ok((scan.source, hidden));
        }
    }
    Ok((table_source, Vec::new()))
}

pub(in crate::services::source) fn build_external_description(
    pinned: &PinnedSource,
) -> PlanServiceResult<ExternalSourceDescription> {
    build_external_description_with_hidden(pinned, &[])
}

pub(in crate::services::source) fn build_external_description_with_hidden(
    pinned: &PinnedSource,
    hidden_columns: &[String],
) -> PlanServiceResult<ExternalSourceDescription> {
    let mut symbols = SymbolTable::new();
    let mut data_types = Vec::new();
    let key_format = symbols
        .intern(&pinned.binding_key.format)
        .map_err(PlanBackendError::from)?;
    let key_identifier = symbols
        .intern(&pinned.binding_key.identifier)
        .map_err(PlanBackendError::from)?;
    let snapshot_version = pinned
        .snapshot_version
        .as_deref()
        .map(|version| symbols.intern(version).map_err(PlanBackendError::from))
        .transpose()?;
    let arrow_schema = if hidden_columns.is_empty() {
        Arc::clone(&pinned.arrow_schema)
    } else {
        let fields = pinned
            .arrow_schema
            .fields()
            .iter()
            .map(|f| {
                if hidden_columns.iter().any(|h| h == f.name()) {
                    let mut meta = f.metadata().clone();
                    meta.insert(HIDDEN_METADATA_FIELD_KEY.to_string(), "true".to_string());
                    Arc::new(f.as_ref().clone().with_metadata(meta))
                } else {
                    Arc::clone(f)
                }
            })
            .collect::<Vec<_>>();
        Arc::new(Schema::new_with_metadata(
            fields,
            pinned.arrow_schema.metadata().clone(),
        ))
    };
    let schema = schema_from_arrow(&mut symbols, &mut data_types, arrow_schema.as_ref())?;
    Ok(ExternalSourceDescription {
        symbols,
        data_types,
        key_format,
        key_identifier,
        schema,
        capabilities: SourceCapabilities::batch_default(),
        snapshot_version,
        snapshot_row_count_exact: None,
    })
}
