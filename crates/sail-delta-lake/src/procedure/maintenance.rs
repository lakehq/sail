// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::fmt::Formatter;
use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::Session;
use datafusion::common::{DFSchema, DFSchemaRef, Result, internal_err, not_impl_err, plan_err};
use datafusion::execution::{SessionStateBuilder, TaskContext};
use datafusion::logical_expr::{Expr, LogicalPlan, UserDefinedLogicalNodeCore};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};
use datafusion_common::tree_node::TreeNodeRecursion;
use educe::Educe;
use futures::TryStreamExt;
use sail_common_datafusion::catalog::LakehouseExecutionContext;
use sail_common_datafusion::catalog::delta::DeltaCatalogManaged;
use sail_common_datafusion::datasource::{OptionLayer, SourceInfo};
use sail_common_datafusion::lakeprocedure::{
    LakeProcedureCall, LakeProcedureExecutionTarget, LakeProcedurePredicate,
};
use sail_data_source::options::ResolveOptions;
use sail_physical_plan::lake_procedure::prepare_lake_procedure_execution;
use url::Url;

use super::optimize::DeltaOptimizePlan;
use super::{generate, managed, optimize, restore, vacuum};
use crate::DeltaLakeSource;
use crate::catalog::coordinator::DeltaCatalogManagedTable;
use crate::options::r#gen::DeltaReadOptions;
use crate::spec::TableFeature;
use crate::table::{DeltaPinAccess, load_delta_read_state, resolved_delta_catalog_context};
use crate::transaction::PROTOCOL;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Educe)]
#[educe(PartialOrd)]
pub(crate) struct DeltaMaintenanceNode {
    pub call: LakeProcedureCall,
    pub options: BTreeMap<String, String>,
    pub paths: Vec<String>,
    pub read_options: Vec<OptionLayer>,
    pub lakehouse_table: Option<LakehouseExecutionContext>,
    #[educe(PartialOrd(ignore))]
    pub predicate: Option<LakeProcedurePredicate>,
    #[educe(PartialOrd(ignore))]
    schema: DFSchemaRef,
}

impl DeltaMaintenanceNode {
    pub fn try_new(
        call: LakeProcedureCall,
        info: SourceInfo,
        mut predicates: Vec<LakeProcedurePredicate>,
    ) -> Result<Self> {
        if predicates.len() > 1 {
            return plan_err!("Delta maintenance accepts one predicate");
        }
        let predicate = predicates.pop();
        call.validate()?;
        let options = info
            .options
            .clone()
            .into_iter()
            .flat_map(|layer| layer.into_opaque_options())
            .collect();
        let schema = Arc::new(DFSchema::try_from(call.invocation.procedure.schema())?);
        Ok(Self {
            call,
            options,
            paths: info.paths,
            read_options: info.options,
            lakehouse_table: info.lakehouse_table,
            predicate,
            schema,
        })
    }
}

impl UserDefinedLogicalNodeCore for DeltaMaintenanceNode {
    fn name(&self) -> &str {
        "DeltaMaintenance"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }
    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(
            f,
            "DeltaMaintenance: procedure={}",
            self.call.invocation.procedure.name
        )
    }
    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        if !exprs.is_empty() || !inputs.is_empty() {
            return internal_err!("DeltaMaintenance is a leaf");
        }
        Ok(self.clone())
    }
}

/// Reacquires catalog access on the coordinator before applying maintenance changes.
#[derive(Debug, Clone)]
pub struct DeltaMaintenanceExec {
    call: LakeProcedureCall,
    options: BTreeMap<String, String>,
    predicate: Option<DeltaMaintenancePredicate>,
    input: Option<Arc<dyn ExecutionPlan>>,
    optimize: Option<DeltaOptimizePlan>,
    properties: Arc<PlanProperties>,
}

impl DeltaMaintenanceExec {
    pub fn try_new(
        call: LakeProcedureCall,
        options: BTreeMap<String, String>,
        predicate: Option<DeltaMaintenancePredicate>,
    ) -> Result<Self> {
        call.validate()?;
        if !matches!(
            call.invocation.procedure.name.as_str(),
            "optimize" | "reorg" | "drop_feature" | "vacuum" | "restore" | "generate"
        ) {
            return plan_err!("Unknown Delta maintenance operation");
        }
        if super::optional_string(&call.invocation, "predicate")?.is_some() != predicate.is_some() {
            return plan_err!("Delta maintenance predicate does not match its invocation");
        }
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(call.invocation.procedure.schema()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Ok(Self {
            call,
            options,
            predicate,
            input: None,
            optimize: None,
            properties,
        })
    }

    pub fn with_optimize(
        mut self,
        input: Arc<dyn ExecutionPlan>,
        plan: DeltaOptimizePlan,
    ) -> Result<Self> {
        if !matches!(
            self.call.invocation.procedure.name.as_str(),
            "optimize" | "reorg" | "drop_feature"
        ) || input.schema() != crate::physical_plan::delta_action_schema()?
            || plan.version < 0
            || plan.parallelism == 0
            || plan.considered < plan.removed.len()
        {
            return plan_err!("Invalid Delta OPTIMIZE rewrite plan");
        }
        self.input = Some(input);
        self.optimize = Some(plan);
        Ok(self)
    }

    pub fn input(&self) -> Option<&Arc<dyn ExecutionPlan>> {
        self.input.as_ref()
    }

    pub fn optimize_plan(&self) -> Option<&DeltaOptimizePlan> {
        self.optimize.as_ref()
    }
    pub fn call(&self) -> &LakeProcedureCall {
        &self.call
    }
    pub fn options(&self) -> &BTreeMap<String, String> {
        &self.options
    }
    pub fn predicate(&self) -> Option<&DeltaMaintenancePredicate> {
        self.predicate.as_ref()
    }
}

impl DisplayAs for DeltaMaintenanceExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(
            f,
            "DeltaMaintenanceExec: procedure={}",
            self.call.invocation.procedure.name
        )
    }
}

impl ExecutionPlan for DeltaMaintenanceExec {
    fn name(&self) -> &'static str {
        "DeltaMaintenanceExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.input.iter().collect()
    }
    fn required_input_distribution(&self) -> Vec<datafusion::physical_expr::Distribution> {
        self.input
            .iter()
            .map(|_| datafusion::physical_expr::Distribution::SinglePartition)
            .collect()
    }
    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        self.input.iter().map(|_| false).collect()
    }
    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    #[expect(deprecated)]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _: datafusion::physical_plan::ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        match (self.optimize.as_ref(), children.as_slice()) {
            (Some(plan), [input]) => Ok(Arc::new(
                Self::try_new(
                    self.call.clone(),
                    self.options.clone(),
                    self.predicate.clone(),
                )?
                .with_optimize(input.clone(), plan.clone())?,
            )),
            (None, []) => Ok(self),
            _ => internal_err!("Delta maintenance child count does not match its operation"),
        }
    }
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return internal_err!("Delta maintenance expects partition zero");
        }
        let call = self.call.clone();
        let options = self.options.clone();
        let input = self.input.clone();
        let optimize = self.optimize.clone();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            futures::stream::once(
                async move { execute(context, call, options, input, optimize).await },
            ),
        )))
    }
}

async fn execute(
    context: Arc<TaskContext>,
    call: LakeProcedureCall,
    options: BTreeMap<String, String>,
    input: Option<Arc<dyn ExecutionPlan>>,
    optimize: Option<DeltaOptimizePlan>,
) -> Result<RecordBatch> {
    let started = chrono::Utc::now().timestamp_millis();
    let LakeProcedureExecutionTarget::Table(mut info) =
        prepare_lake_procedure_execution(context.as_ref(), &call).await?
    else {
        return plan_err!("Delta maintenance requires a table");
    };
    let session = SessionStateBuilder::new()
        .with_session_id(context.session_id())
        .with_default_features()
        .with_config(context.session_config().clone())
        .with_runtime_env(context.runtime_env())
        .with_scalar_functions(context.scalar_functions().values().cloned().collect())
        .build();
    let table_url = DeltaLakeSource::parse_table_url(&session, info.paths).await?;
    let mut read_options = resolve_maintenance_read_options(
        &session,
        info.options,
        optimize.as_ref().map(|plan| plan.version),
    )?;
    if optimize
        .as_ref()
        .is_some_and(|plan| plan.removed.is_empty())
    {
        // No-op OPTIMIZE / REORG commits nothing and does not need active Add actions.
        read_options.metadata_as_data_read = true;
    }
    if let Some(plan) = &optimize
        && table_url.as_str() != plan.table_url
    {
        return plan_err!("OPTIMIZE table location changed after planning");
    }
    // Serialize concurrent manifest refreshes per table before loading the snapshot
    // so an older snapshot or cancelled local work cannot clobber a newer refresh.
    let generation = if call.invocation.procedure.name == "generate" {
        Some(generate::lock_table(&table_url).await?)
    } else {
        None
    };
    let (snapshot, log_store) = load_maintenance_snapshot(
        &session,
        table_url,
        read_options,
        &call.invocation,
        &mut info.lakehouse_table,
    )
    .await?;
    match call.invocation.procedure.name.as_str() {
        "drop_feature" if optimize.is_none() => {
            super::drop_feature::execute(
                &session,
                snapshot,
                log_store,
                &call.invocation,
                crate::options::session_user_metadata(context.session_config())?,
                None,
            )
            .await
        }
        "optimize" | "reorg" | "drop_feature" => {
            let (Some(input), Some(plan)) = (input, optimize) else {
                return internal_err!("OPTIMIZE is missing its rewrite plan");
            };
            if snapshot.metadata().id() != plan.table_id {
                return plan_err!("OPTIMIZE table identity changed after planning");
            }
            let mut output = input.execute(0, context.clone())?;
            let mut added = Vec::new();
            while let Some(batch) = output.try_next().await? {
                added.extend(crate::physical_plan::decode_adds_from_batch(&batch)?);
            }
            if call.invocation.procedure.name == "drop_feature" {
                return super::drop_feature::execute(
                    &session,
                    snapshot,
                    log_store,
                    &call.invocation,
                    crate::options::session_user_metadata(context.session_config())?,
                    Some((plan, added)),
                )
                .await;
            }
            optimize::finish(
                context.as_ref(),
                info.lakehouse_table.as_ref(),
                snapshot,
                log_store,
                &call.invocation,
                &plan,
                added,
                started,
            )
            .await
        }
        "vacuum" => vacuum::execute(&context, snapshot, log_store, &call, &options).await,
        "restore" => {
            restore::execute(
                &session,
                info.lakehouse_table.as_ref(),
                snapshot,
                log_store,
                &call.invocation,
                &options,
            )
            .await
        }
        "generate" => {
            let Some(generation) = generation else {
                return internal_err!("missing table generation lock for GENERATE");
            };
            generate::execute(&session, snapshot, log_store, &call.invocation, generation).await
        }
        _ => internal_err!("Unknown Delta maintenance operation"),
    }
}

async fn load_maintenance_snapshot(
    session: &dyn Session,
    table_url: Url,
    read_options: DeltaReadOptions,
    invocation: &sail_common_datafusion::lakeprocedure::LakeProcedureInvocation,
    lakehouse_table: &mut Option<LakehouseExecutionContext>,
) -> Result<(
    std::sync::Arc<crate::snapshot::DeltaSnapshot>,
    crate::delta_log::LogStoreRef,
)> {
    if let Some(state) = lakehouse_table
        .as_mut()
        .and_then(|table| table.delta.as_mut())
    {
        match invocation.procedure.name.as_str() {
            "vacuum" => vacuum::prepare_catalog_read(state)?,
            // RESTORE requires existing history and must never initialize a legacy table.
            "restore" => state.registered_before_log = false,
            "generate" => {
                if state.catalog_managed == DeltaCatalogManaged::Yes {
                    return not_impl_err!(
                        "[DELTA_UNSUPPORTED_CATALOG_MANAGED_TABLE_OPERATION] GENERATE_SYMLINK_FORMAT_MANIFEST is not supported for catalog-managed tables"
                    );
                }
                // GENERATE is read-only on table state and must never bootstrap version zero.
                state.registered_before_log = false;
            }
            _ => {}
        }
    }
    let (snapshot, log_store, _) = load_delta_read_state(
        session,
        table_url,
        None,
        read_options,
        false,
        false,
        lakehouse_table.clone(),
        DeltaPinAccess::None,
    )
    .await?;
    validate_snapshot(&snapshot, invocation, lakehouse_table.as_ref())?;
    Ok((snapshot, log_store))
}

/// Maintenance needs complete file state, not a metadata-only, CDF, or historical read.
/// Only rewrite execution may pin the snapshot version selected during planning.
pub(super) fn resolve_maintenance_read_options(
    session: &dyn Session,
    options: Vec<OptionLayer>,
    planned_version: Option<i64>,
) -> Result<DeltaReadOptions> {
    let mut options = DeltaReadOptions::resolve(session, options)?;
    options.metadata_as_data_read = false;
    options.read_change_feed = false;
    options.version_as_of = planned_version;
    options.timestamp_as_of = None;
    Ok(options)
}

pub(super) fn validate_snapshot(
    snapshot: &crate::snapshot::DeltaSnapshot,
    invocation: &sail_common_datafusion::lakeprocedure::LakeProcedureInvocation,
    lakehouse_table: Option<&LakehouseExecutionContext>,
) -> Result<()> {
    if invocation.procedure.name == "generate" {
        PROTOCOL
            .can_read_from_protocol(snapshot.protocol())
            .map_err(crate::spec::DeltaError::from)?;
    } else {
        PROTOCOL
            .can_write_to_protocol(snapshot.protocol())
            .map_err(crate::spec::DeltaError::from)?;
    }
    if matches!(invocation.procedure.name.as_str(), "vacuum" | "restore")
        && snapshot.load_config().catalog_managed_commits.is_some()
        && !snapshot.protocol().is_catalog_managed()
    {
        return plan_err!(
            "Catalog-managed Delta {} requires the catalogManaged protocol feature",
            invocation.procedure.name.to_ascii_uppercase()
        );
    }
    if snapshot.protocol().is_catalog_managed() {
        if invocation.procedure.name == "vacuum" {
            vacuum::validate_catalog(snapshot, lakehouse_table)?;
        } else if invocation.procedure.name == "restore" {
            // RESTORE changes data. The catalog authorizes the commit, independently
            // of the grants to reorganize files or delete expired data.
            let Some(lakehouse) = resolved_delta_catalog_context(lakehouse_table) else {
                return plan_err!(
                    "catalog-managed Delta writes require a managed catalog table reference"
                );
            };
            managed::validate_catalog_identity(snapshot, lakehouse, "RESTORE")?;
            let Some(commits) = &snapshot.load_config().catalog_managed_commits else {
                return plan_err!("RESTORE requires ratified Delta commits from the catalog");
            };
            // The legacy UC Preview API reports -1 before the first coordinated
            // commit. An existing version-zero log can only be restored to itself.
            let initial_log = snapshot.version() == 0
                && commits.latest_table_version == -1
                && commits.commits.is_empty();
            if !initial_log && commits.latest_table_version != snapshot.version() {
                return plan_err!("RESTORE requires the latest ratified Delta version");
            }
        } else if matches!(invocation.procedure.name.as_str(), "optimize" | "reorg") {
            let Some(lakehouse) = resolved_delta_catalog_context(lakehouse_table) else {
                return plan_err!(
                    "catalog-managed Delta writes require a managed catalog table reference"
                );
            };
            if DeltaCatalogManagedTable::from_context(lakehouse).is_none() {
                return plan_err!(
                    "Missing catalog table identity for catalog-managed Delta commit"
                );
            }
            if (invocation.procedure.name == "reorg"
                || super::optional_string(invocation, "zorder")?.is_some()
                || snapshot
                    .protocol()
                    .supports_writer_feature(&TableFeature::RowTracking))
                && !lakehouse
                    .delta
                    .as_ref()
                    .is_some_and(|state| state.data_reorganization_allowed)
            {
                return plan_err!(
                    "[DELTA_UNSUPPORTED_CATALOG_MANAGED_TABLE_OPERATION] {} requires DATA_REORGANIZATION permission from the managing catalog",
                    invocation.procedure.name.to_ascii_uppercase()
                );
            }
        } else if invocation.procedure.name == "generate" {
            return not_impl_err!(
                "[DELTA_UNSUPPORTED_CATALOG_MANAGED_TABLE_OPERATION] GENERATE_SYMLINK_FORMAT_MANIFEST is not supported for catalog-managed tables"
            );
        } else {
            return not_impl_err!(
                "Delta {} is not supported for catalog-managed tables",
                invocation.procedure.name
            );
        }
    }
    Ok(())
}

#[derive(Debug, Clone)]
pub struct DeltaMaintenancePredicate {
    pub schema: SchemaRef,
    pub expr: Arc<dyn PhysicalExpr>,
}

#[cfg(test)]
mod tests {
    use datafusion::prelude::SessionContext;

    use super::*;
    use crate::options::DeltaLogReplayStrategy;

    #[test]
    fn maintenance_ignores_scan_modes_and_time_travel() -> Result<()> {
        let session = SessionContext::new().state();
        // CDF and time travel are read options, not catalog table properties.
        for (metadata, cdf) in [(false, false), (true, false), (false, true), (true, true)] {
            let layers = vec![OptionLayer::OptionList {
                items: vec![
                    ("metadataAsDataRead".to_string(), metadata.to_string()),
                    ("readChangeFeed".to_string(), cdf.to_string()),
                    ("versionAsOf".to_string(), "1".to_string()),
                    ("timestampAsOf".to_string(), "2020-01-01".to_string()),
                    ("deltaLogReplayStrategy".to_string(), "sort".to_string()),
                ],
            }];
            let normal = DeltaReadOptions::resolve(&session, layers.clone())?;
            assert_eq!(normal.metadata_as_data_read, metadata);
            assert_eq!(normal.read_change_feed, cdf);
            assert_eq!(normal.version_as_of, Some(1));
            assert_eq!(normal.timestamp_as_of.as_deref(), Some("2020-01-01"));
            for planned_version in [None, Some(7)] {
                let options =
                    resolve_maintenance_read_options(&session, layers.clone(), planned_version)?;
                assert!(!options.metadata_as_data_read);
                assert!(!options.read_change_feed);
                assert_eq!(options.version_as_of, planned_version);
                assert!(options.timestamp_as_of.is_none());
                assert_eq!(
                    options.delta_log_replay_strategy,
                    DeltaLogReplayStrategy::Sort
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn validate_snapshot_catalog_managed_rules() -> Result<()> {
        use std::collections::HashMap;

        use object_store::memory::InMemory;
        use sail_common_datafusion::catalog::delta::{
            DeltaCatalogManaged, DeltaCatalogState, DeltaRatifiedCommits,
        };
        use sail_common_datafusion::catalog::{
            CatalogProviderId, CatalogTableIdentity, CommitAuthority, LakehouseAuthority,
            LakehouseFormat, LakehouseOperation, MetadataPointerAuthority, ScanAuthority,
            TableLifecycle,
        };
        use sail_common_datafusion::lakeprocedure::{LakeProcedureInvocation, LakeProcedureValue};
        use url::Url;

        use crate::delta_log::{StorageConfig, default_logstore};
        use crate::snapshot::{DeltaSnapshot, DeltaSnapshotConfig};
        use crate::spec::{
            CommitAction, DataType, DeltaOperation, Metadata, Protocol, SaveMode, StructField,
            StructType, TableFeature,
        };
        use crate::transaction::CommitBuilder;

        let store = Arc::new(InMemory::new());
        let url = Url::parse("memory:///validate-catalog-managed/")
            .map_err(|e| datafusion_common::DataFusionError::External(Box::new(e)))?;
        let log_store = default_logstore(store.clone(), store, &url, &StorageConfig);
        let protocol = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::CatalogManaged]),
            Some(vec![
                TableFeature::CatalogManaged,
                TableFeature::InCommitTimestamp,
            ]),
        );
        let metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new([StructField::not_null("id", DataType::LONG)])?,
            vec![],
            0,
            HashMap::from([(
                "delta.enableInCommitTimestamps".to_string(),
                "true".to_string(),
            )]),
        )?;
        CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(metadata.clone()),
            ])
            .build(
                None,
                log_store.clone(),
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: url.to_string(),
                    protocol: Box::new(protocol),
                    metadata: Box::new(metadata),
                },
            )
            .await?;
        let snapshot = DeltaSnapshot::try_new(
            log_store.as_ref(),
            DeltaSnapshotConfig::default(),
            Some(0),
            None,
        )
        .await?;

        let make_invocation = |kind: crate::spec::inspection::DeltaCommandType| {
            let procedure = super::super::descriptor(kind);
            LakeProcedureInvocation {
                arguments: vec![LakeProcedureValue::Null; procedure.parameters.len()],
                procedure,
            }
        };
        let optimize_inv = make_invocation(crate::spec::inspection::DeltaCommandType::Optimize);
        let vacuum_inv = make_invocation(crate::spec::inspection::DeltaCommandType::Vacuum);

        let catalog_context = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("unity".to_string()),
            vec!["unity".into(), "db".into(), "t".into()],
            CatalogTableIdentity {
                table_id: Some("table-id-1".to_string()),
                table_uri: Some(url.to_string()),
            },
            LakehouseOperation::Maintenance,
            LakehouseFormat::Delta,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::Managed,
                pointer: MetadataPointerAuthority::DeltaRatifiedCommits,
                commit: CommitAuthority::DeltaRatifiedCommit,
            },
            ScanAuthority::ClientLakeSource,
        );

        // OPTIMIZE with valid catalog context succeeds.
        validate_snapshot(&snapshot, &optimize_inv, Some(&catalog_context))?;

        let reorg_inv = make_invocation(crate::spec::inspection::DeltaCommandType::Reorg);
        let generate_inv = make_invocation(crate::spec::inspection::DeltaCommandType::Generate);
        assert!(matches!(
            validate_snapshot(&snapshot, &generate_inv, Some(&catalog_context)),
            Err(datafusion_common::DataFusionError::NotImplemented(message))
                if message.contains("DELTA_UNSUPPORTED_CATALOG_MANAGED_TABLE_OPERATION")
        ));
        assert!(matches!(
            validate_snapshot(&snapshot, &generate_inv, None),
            Err(datafusion_common::DataFusionError::NotImplemented(message))
                if message.contains("DELTA_UNSUPPORTED_CATALOG_MANAGED_TABLE_OPERATION")
        ));
        assert!(matches!(
            validate_snapshot(&snapshot, &reorg_inv, Some(&catalog_context)),
            Err(datafusion_common::DataFusionError::Plan(message))
                if message.contains("DATA_REORGANIZATION")
        ));
        let mut allowed = catalog_context.clone();
        allowed
            .delta
            .get_or_insert_default()
            .data_reorganization_allowed = true;
        validate_snapshot(&snapshot, &reorg_inv, Some(&allowed))?;

        // Path-based OPTIMIZE without catalog context is rejected.
        let err = match validate_snapshot(&snapshot, &optimize_inv, None) {
            Err(err) => err,
            Ok(()) => return internal_err!("expected path-based OPTIMIZE to fail"),
        };
        assert!(
            err.to_string()
                .contains("catalog-managed Delta writes require a managed catalog table reference"),
            "unexpected error: {err}"
        );

        // OPTIMIZE with missing table identity is rejected.
        let mut missing_id = catalog_context.clone();
        missing_id.table_identity.table_id = None;
        let err = match validate_snapshot(&snapshot, &optimize_inv, Some(&missing_id)) {
            Err(err) => err,
            Ok(()) => return internal_err!("expected OPTIMIZE without table_id to fail"),
        };
        assert!(
            err.to_string()
                .contains("Missing catalog table identity for catalog-managed Delta commit"),
            "unexpected error: {err}"
        );

        let mut granted = catalog_context.clone();
        granted.delta = Some(DeltaCatalogState {
            catalog_managed: DeltaCatalogManaged::Yes,
            data_cleanup_allowed: true,
            commits: Some(DeltaRatifiedCommits::default()),
            ..Default::default()
        });
        validate_snapshot(&snapshot, &vacuum_inv, Some(&granted))?;
        for context in [None, Some(&catalog_context), Some(&missing_id)] {
            assert!(validate_snapshot(&snapshot, &vacuum_inv, context).is_err());
        }
        let mut unavailable = granted.clone();
        unavailable.delta = Some(DeltaCatalogState {
            catalog_managed: DeltaCatalogManaged::Yes,
            data_cleanup_allowed: true,
            commits: None,
            ..Default::default()
        });
        assert!(validate_snapshot(&snapshot, &vacuum_inv, Some(&unavailable)).is_err());
        granted.table_identity.table_uri = Some("memory:///other/".to_string());
        assert!(validate_snapshot(&snapshot, &vacuum_inv, Some(&granted)).is_err());

        let mut fallback_context = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("unity".to_string()),
            vec!["unity".into(), "db".into(), "t".into()],
            CatalogTableIdentity {
                table_id: Some("table-id-1".to_string()),
                table_uri: Some(url.to_string()),
            },
            LakehouseOperation::Maintenance,
            LakehouseFormat::Delta,
            LakehouseAuthority::CatalogRegistered {
                lifecycle: TableLifecycle::Managed,
                pointer: MetadataPointerAuthority::StorageDiscovery,
                commit: CommitAuthority::Filesystem,
            },
            ScanAuthority::ClientLakeSource,
        );
        let unregistered_filesystem = fallback_context.clone();
        fallback_context.delta = Some(DeltaCatalogState {
            catalog_managed: DeltaCatalogManaged::No,
            ..Default::default()
        });
        let mut fallback_missing_id = fallback_context.clone();
        fallback_missing_id.table_identity.table_id = None;

        let restore = make_invocation(crate::spec::inspection::DeltaCommandType::Restore);
        assert!(validate_snapshot(&snapshot, &restore, Some(&catalog_context)).is_err());
        assert!(validate_snapshot(&snapshot, &restore, Some(&fallback_context)).is_err());
        for latest_table_version in [-1, 0, 1] {
            let ratified = DeltaSnapshot::try_new(
                log_store.as_ref(),
                DeltaSnapshotConfig {
                    catalog_managed_commits: Some(crate::snapshot::CatalogManagedCommitSet {
                        latest_table_version,
                        commits: vec![],
                    }),
                    ..Default::default()
                },
                Some(0),
                None,
            )
            .await?;
            if latest_table_version == 1 {
                assert!(validate_snapshot(&ratified, &restore, Some(&catalog_context)).is_err());
                assert!(validate_snapshot(&ratified, &restore, Some(&fallback_context)).is_err());
                continue;
            }
            validate_snapshot(&ratified, &restore, Some(&catalog_context))?;
            validate_snapshot(&ratified, &restore, Some(&fallback_context))?;
            for context in [
                None,
                Some(&missing_id),
                Some(&granted),
                Some(&unregistered_filesystem),
                Some(&fallback_missing_id),
            ] {
                assert!(validate_snapshot(&ratified, &restore, context).is_err());
            }
        }

        Ok(())
    }

    #[tokio::test]
    async fn generate_catalog_read_rejects_managed_and_never_bootstraps() -> Result<()> {
        use object_store::ObjectStore;
        use object_store::memory::InMemory;
        use sail_common_datafusion::catalog::delta::{DeltaCatalogManaged, DeltaCatalogState};
        use sail_common_datafusion::catalog::{
            CatalogProviderId, CatalogTableIdentity, CommitAuthority, LakehouseAuthority,
            LakehouseFormat, LakehouseOperation, MetadataPointerAuthority, ScanAuthority,
            TableLifecycle,
        };
        use sail_common_datafusion::lakeprocedure::{LakeProcedureInvocation, LakeProcedureValue};

        let procedure =
            super::super::descriptor(crate::spec::inspection::DeltaCommandType::Generate);
        let generate_inv = LakeProcedureInvocation {
            arguments: vec![
                LakeProcedureValue::Utf8("t".to_string()),
                LakeProcedureValue::Utf8("symlink_format_manifest".to_string()),
            ],
            procedure,
        };

        let store = Arc::new(InMemory::new());
        let url = Url::parse("memory:///generate-catalog-guard/")
            .map_err(|e| datafusion_common::DataFusionError::External(Box::new(e)))?;
        let ctx = SessionContext::new();
        ctx.runtime_env()
            .register_object_store(&url, Arc::clone(&store) as Arc<dyn ObjectStore>);
        let session = ctx.state();

        let make_context = |catalog_managed: DeltaCatalogManaged, registered_before_log: bool| {
            let mut context = LakehouseExecutionContext::catalog_table_context(
                CatalogProviderId("catalog".to_string()),
                vec!["catalog".into(), "db".into(), "t".into()],
                CatalogTableIdentity {
                    table_id: Some("table-id-1".to_string()),
                    table_uri: Some(url.to_string()),
                },
                LakehouseOperation::Maintenance,
                LakehouseFormat::Delta,
                LakehouseAuthority::CatalogAuthoritative {
                    lifecycle: TableLifecycle::Managed,
                    pointer: MetadataPointerAuthority::DeltaRatifiedCommits,
                    commit: CommitAuthority::DeltaRatifiedCommit,
                },
                ScanAuthority::ClientLakeSource,
            );
            context.delta = Some(DeltaCatalogState {
                catalog_managed,
                registered_before_log,
                ..Default::default()
            });
            Some(context)
        };

        // 1. DeltaCatalogManaged::Yes is rejected immediately before load_delta_read_state
        //    (no CatalogManager registered, no Delta log on storage, no commits fetched).
        let mut managed_ctx = make_context(DeltaCatalogManaged::Yes, true);
        let err = match load_maintenance_snapshot(
            &session,
            url.clone(),
            resolve_maintenance_read_options(&session, vec![], None)?,
            &generate_inv,
            &mut managed_ctx,
        )
        .await
        {
            Err(err) => err,
            Ok(_) => return internal_err!("expected catalog-managed GENERATE to fail"),
        };
        assert!(
            matches!(
                &err,
                datafusion_common::DataFusionError::NotImplemented(message)
                    if message.contains("DELTA_UNSUPPORTED_CATALOG_MANAGED_TABLE_OPERATION")
            ),
            "unexpected error: {err}"
        );
        assert!(
            store.list(None).try_collect::<Vec<_>>().await?.is_empty(),
            "GENERATE must not write any files when rejecting a catalog-managed table"
        );

        // 2. DeltaCatalogManaged::Undetermined with registered_before_log == true disables
        //    pre-log bootstrapping and fails with a missing Delta log error instead of
        //    attempting to bootstrap version 0.
        let mut undetermined_ctx = make_context(DeltaCatalogManaged::Undetermined, true);
        let err = match load_maintenance_snapshot(
            &session,
            url,
            resolve_maintenance_read_options(&session, vec![], None)?,
            &generate_inv,
            &mut undetermined_ctx,
        )
        .await
        {
            Err(err) => err,
            Ok(_) => {
                return internal_err!("expected GENERATE on pre-log table without log to fail");
            }
        };
        assert!(
            err.to_string().contains("Delta log not found"),
            "expected missing Delta log error without bootstrap attempt, got: {err}"
        );
        assert!(
            !undetermined_ctx
                .as_ref()
                .and_then(|c| c.delta.as_ref())
                .is_some_and(|state| state.registered_before_log),
            "GENERATE must clear registered_before_log"
        );
        assert!(
            store.list(None).try_collect::<Vec<_>>().await?.is_empty(),
            "GENERATE must never bootstrap version 0"
        );

        Ok(())
    }
}
