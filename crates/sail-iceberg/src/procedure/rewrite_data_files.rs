// SPDX-License-Identifier: Apache-2.0

mod execute;

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap, HashSet};
use std::fmt::Formatter;
use std::sync::Arc;

use datafusion::catalog::Session;
use datafusion::common::{DFSchema, DFSchemaRef, Result, not_impl_err, plan_err};
use datafusion::logical_expr::simplify::SimplifyContextBuilder;
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion_expr::{Expr, Extension, LogicalPlan, UserDefinedLogicalNodeCore};
use educe::Educe;
use futures::{StreamExt, TryStreamExt, stream};
use sail_common::config::IcebergRewriteStatisticsMode;
use sail_common_datafusion::datasource::{SinkMode, SourceInfo};
use sail_common_datafusion::lakeprocedure::{LakeProcedureCall, LakeProcedurePredicate};
use sail_common_datafusion::session::iceberg::IcebergStatisticsSessionConfig;
use serde::{Deserialize, Serialize};

use super::arguments::{optional_string, optional_string_map};
use crate::datasource::partition_defaults::IdentityPartitionDefaults;
use crate::datasource::predicate::Predicate;
use crate::datasource::type_converter::{apply_name_mapping, iceberg_schema_to_arrow};
use crate::lake_source::{
    IcebergReadPurpose, IcebergWriteNode, IcebergWriteNodeOptions, load_iceberg_read_table,
};
use crate::physical_plan::file_tasks_exec::{IcebergFileTask, RewriteScanContext};
use crate::spec::delete_index::{EqualityDeleteFile, PositionDeleteFile};
use crate::spec::{
    DataContentType, DataFile, DataFileFormat, FormatVersion, Literal, ManifestContentType,
    ManifestList, PartitionSpec, Snapshot,
};
use crate::table::files::{EntrySelection, balance_by_size, manifest_entries};
use crate::wap::{SnapshotCommitTarget, target_snapshot};

const DEFAULT_TARGET_FILE_SIZE: u64 = 512 * 1024 * 1024;
const DEFAULT_MIN_INPUT_FILES: usize = 5;
const DEFAULT_MAX_FILE_GROUP_SIZE: u64 = 100 * 1024 * 1024 * 1024;
const DEFAULT_MAX_FILE_GROUP_INPUT_FILES: usize = usize::MAX;
const DEFAULT_MAX_CONCURRENT_FILE_GROUPS: usize = 5;
const DEFAULT_DELETE_FILE_THRESHOLD: usize = usize::MAX;
const DEFAULT_DELETE_RATIO_THRESHOLD: f64 = 0.3;
const DEFAULT_PARTIAL_PROGRESS_MAX_COMMITS: usize = 10;

pub(crate) type RewriteStatisticsMode = IcebergRewriteStatisticsMode;

#[derive(Clone, Debug, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct RewriteDataFilesPlan {
    // Keep the same storage authority as the scan when the catalog uses an alias.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    metadata_root: Option<String>,
    #[serde(default)]
    pub(crate) commit_target: SnapshotCommitTarget,
    expected_snapshot_id: Option<i64>,
    starting_sequence_number: Option<i64>,
    removed_data_file_paths: Vec<String>,
    rewritten_data_files_count: i32,
    rewritten_bytes_count: i64,
    #[serde(default)]
    partial_progress: Option<PartialProgress>,
    #[serde(default)]
    remove_dangling_deletes: bool,
    #[serde(default)]
    digested_deletes: bool,
    #[serde(default)]
    statistics_mode: RewriteStatisticsMode,
}

#[derive(Clone, Debug, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
struct PartialProgress {
    max_commits: usize,
    max_failed_commits: usize,
    // File count and bytes in each consecutive slice of removed_data_file_paths.
    groups: Vec<(usize, i64)>,
    #[serde(default)]
    group_digested_deletes: Vec<bool>,
}

impl RewriteDataFilesPlan {
    pub(crate) fn metadata_root(&self, table_url: &url::Url) -> Option<url::Url> {
        crate::table::metadata_root_on_other_authority(table_url, self.metadata_root.as_deref()?)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Educe)]
#[educe(PartialOrd)]
pub(crate) struct RewriteDataFilesScanNode {
    table_url: String,
    groups: Vec<Vec<IcebergFileTask>>,
    #[educe(PartialOrd(ignore))]
    schema: DFSchemaRef,
}

impl RewriteDataFilesScanNode {
    fn new(table_url: String, groups: Vec<Vec<IcebergFileTask>>, schema: DFSchemaRef) -> Self {
        Self {
            table_url,
            groups,
            schema,
        }
    }

    pub(crate) fn table_url(&self) -> &str {
        &self.table_url
    }
    pub(crate) fn groups(&self) -> &[Vec<IcebergFileTask>] {
        &self.groups
    }

    pub(crate) fn arrow_schema(&self) -> datafusion::arrow::datatypes::SchemaRef {
        Arc::new(self.schema.as_arrow().clone())
    }
}

impl UserDefinedLogicalNodeCore for RewriteDataFilesScanNode {
    fn name(&self) -> &str {
        "IcebergRewriteDataFilesScan"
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
            "IcebergRewriteDataFilesScan: groups={}, selected_files={}",
            self.groups.len(),
            self.groups.iter().map(Vec::len).sum::<usize>()
        )
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        if !exprs.is_empty() || !inputs.is_empty() {
            return plan_err!("IcebergRewriteDataFilesScan does not accept expressions or inputs");
        }
        Ok(self.clone())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Educe)]
#[educe(PartialOrd)]
pub(crate) struct RewriteDataFilesRunNode {
    pub input: LogicalPlan,
    pub assignments: Vec<Vec<usize>>,
    #[educe(PartialOrd(ignore))]
    pub group_schema: Option<DFSchemaRef>,
}

impl UserDefinedLogicalNodeCore for RewriteDataFilesRunNode {
    fn name(&self) -> &str {
        "IcebergRewriteDataFilesRun"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }
    fn schema(&self) -> &DFSchemaRef {
        self.group_schema
            .as_ref()
            .unwrap_or_else(|| self.input.schema())
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(
            f,
            "IcebergRewriteDataFilesRun: concurrent_groups={}, groups={}",
            self.assignments.len(),
            self.assignments.iter().map(Vec::len).sum::<usize>()
        )
    }
    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        let [input]: [LogicalPlan; 1] = inputs.try_into().map_err(|_| {
            datafusion_common::plan_datafusion_err!("Iceberg rewrite runner requires one input")
        })?;
        if !exprs.is_empty() {
            return plan_err!("Iceberg rewrite runner does not accept expressions");
        }
        Ok(Self {
            input,
            assignments: self.assignments.clone(),
            group_schema: self.group_schema.clone(),
        })
    }
}

pub(super) async fn plan_rewrite_data_files(
    session: &dyn Session,
    info: SourceInfo,
    mut predicates: Vec<LakeProcedurePredicate>,
    call: &LakeProcedureCall,
) -> Result<(LogicalPlan, RewriteDataFilesPlan)> {
    if predicates.len() > 1 {
        return plan_err!("rewrite_data_files accepts at most one where predicate");
    }
    let SourceInfo {
        paths,
        lakehouse_table,
        read_case_sensitive,
        options,
        ..
    } = info.clone();
    let [path] = paths.as_slice() else {
        return plan_err!(
            "Iceberg table requires exactly one path, got {}",
            paths.len()
        );
    };
    let (table, read_options) =
        load_iceberg_read_table(session, info, IcebergReadPurpose::DataScan).await?;
    let metadata = table.metadata();
    let current_schema = metadata.current_schema().ok_or_else(|| {
        datafusion_common::DataFusionError::Plan(
            "Iceberg table metadata is missing the current schema".to_string(),
        )
    })?;
    let predicate = if let Some(predicate) = predicates.pop() {
        let df_schema = Arc::new(DFSchema::try_from(predicate.schema)?);
        let context = SimplifyContextBuilder::default()
            .with_schema(Arc::clone(&df_schema))
            .with_config_options(Arc::new(session.config_options().clone()))
            .with_query_execution_start_time(session.execution_props().query_execution_start_time)
            .build();
        let simplifier = ExprSimplifier::new(context).with_max_cycles(10);
        let simplified = simplifier.simplify(simplifier.coerce(predicate.expr, &df_schema)?)?;
        let converted = Predicate::new(current_schema, &simplified);
        if !converted.supported() {
            return plan_err!(
                "Cannot convert Spark filter to Iceberg predicate: {}",
                simplified
            );
        }
        Some(converted)
    } else {
        None
    };
    // The table selector must resolve to a branch even when the procedure overrides it.
    if let Some(branch) = &read_options.branch {
        target_snapshot(
            metadata,
            &SnapshotCommitTarget::branch(branch.clone(), false),
        )?;
    }
    let commit_target = optional_string(&call.invocation, "branch")?
        .or(read_options.branch)
        .map(|branch| SnapshotCommitTarget::branch(branch, false))
        .unwrap_or_default();
    let current_snapshot = target_snapshot(metadata, &commit_target)?;
    let expected_snapshot_id = current_snapshot.map(Snapshot::snapshot_id);
    let rewrite_options = rewrite_options(session, call, metadata, read_case_sensitive)?;
    let manifests = if let Some(snapshot) = current_snapshot {
        crate::io::load_snapshot_manifest_list(table.store_context(), snapshot).await?
    } else {
        ManifestList::new(vec![])
    };
    let delete_index = crate::io::load_delete_file_index(
        &metadata.partition_specs,
        metadata.format_version,
        table.store_context(),
        &manifests,
        crate::io::DEFAULT_MANIFEST_FETCH_CONCURRENCY,
    )
    .await?;
    let name_mapping = metadata
        .name_mapping()
        .map_err(datafusion_common::DataFusionError::Plan)?;
    let trusted_imports = crate::spec::TrustedImports::new(metadata, name_mapping.as_ref())?;
    let preserve_lineage = metadata.format_version == FormatVersion::V3;
    let mut base_arrow_schema = iceberg_schema_to_arrow(current_schema)?;
    if let Some(mapping) = &name_mapping {
        base_arrow_schema = apply_name_mapping(&base_arrow_schema, mapping)?;
    }
    if preserve_lineage {
        base_arrow_schema = crate::row_lineage::append_lineage_fields(&base_arrow_schema)?;
    }
    let specs_by_id: HashMap<i32, &PartitionSpec> = metadata
        .partition_specs
        .iter()
        .map(|spec| (spec.spec_id(), spec))
        .collect();
    let matching_manifests: Vec<_> = manifests
        .into_entries()
        .into_iter()
        .filter(|manifest| manifest.content == ManifestContentType::Data)
        .filter(|manifest| {
            let (Some(pred), Some(summaries), Some(spec)) = (
                predicate.as_ref(),
                manifest.partitions.as_deref(),
                specs_by_id.get(&manifest.partition_spec_id).copied(),
            ) else {
                return true;
            };
            pred.manifest(spec, summaries).may_match()
        })
        .collect();
    let selection = EntrySelection::live();
    let store_ctx = table.store_context();
    let concurrency = session.config().target_partitions().max(1);
    let live_files = stream::iter(matching_manifests)
        .map(|manifest| {
            let selection = &selection;
            let predicate = &predicate;
            let specs_by_id = &specs_by_id;
            let delete_index = &delete_index;
            let name_mapping = &name_mapping;
            let trusted_imports = &trusted_imports;
            let base_arrow_schema = &base_arrow_schema;
            let rewrite_options = &rewrite_options;
            async move {
                manifest_entries(store_ctx, &manifest)
                    .await?
                    .into_iter()
                    .filter(|entry| selection.matches(entry))
                    .filter_map(|mut entry| {
                        if entry.data_file.content != DataContentType::Data {
                            return None;
                        }
                        trusted_imports.discard_unverified_metrics(
                            &mut entry.data_file,
                            entry.snapshot_id,
                            Some(current_schema),
                        );
                        if let Some(pred) = predicate {
                            let spec = specs_by_id.get(&entry.data_file.partition_spec_id).copied();
                            if !pred.file(&entry.data_file, spec).may_match() {
                                return None;
                            }
                        }
                        let sequence = match entry.sequence_number {
                            Some(sequence) => sequence,
                            None => {
                                return Some(Err(datafusion_common::plan_datafusion_err!(
                                    "Missing Iceberg data sequence number"
                                )));
                            }
                        };
                        let deletes = delete_index.for_data_file(&entry.data_file, sequence);
                        let has_equality_deletes = !deletes.equality.is_empty();
                        let read_schema = if has_equality_deletes {
                            match crate::equality_schema::equality_read_schema(
                                current_schema,
                                &metadata.schemas,
                                deletes.equality.iter().flat_map(|delete| {
                                    delete.data_file.equality_ids.iter().copied()
                                }),
                            ) {
                                Ok(schema) => schema,
                                Err(error) => return Some(Err(error)),
                            }
                        } else {
                            current_schema.clone()
                        };
                        let defaults = match IdentityPartitionDefaults::from_file(
                            &entry.data_file,
                            &metadata.partition_specs,
                            &read_schema,
                        ) {
                            Ok(defaults) => defaults,
                            Err(error) => return Some(Err(error)),
                        };
                        let scan_context = if preserve_lineage || !deletes.is_empty() {
                            let arrow_schema = if has_equality_deletes {
                                let mut arrow_schema = match iceberg_schema_to_arrow(&read_schema) {
                                    Ok(schema) => schema,
                                    Err(error) => return Some(Err(error)),
                                };
                                if let Some(mapping) = name_mapping {
                                    arrow_schema = match apply_name_mapping(&arrow_schema, mapping)
                                    {
                                        Ok(schema) => schema,
                                        Err(error) => return Some(Err(error)),
                                    };
                                }
                                if preserve_lineage {
                                    arrow_schema = match crate::row_lineage::append_lineage_fields(
                                        &arrow_schema,
                                    ) {
                                        Ok(schema) => schema,
                                        Err(error) => return Some(Err(error)),
                                    };
                                }
                                arrow_schema
                            } else {
                                base_arrow_schema.clone()
                            };
                            let positional_deletes = match deletes
                                .positional
                                .iter()
                                .map(|delete| PositionDeleteFile::try_from(&delete.data_file))
                                .collect::<Result<Vec<_>>>()
                            {
                                Ok(files) => files,
                                Err(error) => return Some(Err(error)),
                            };
                            let equality_deletes = match deletes
                                .equality
                                .iter()
                                .map(|delete| EqualityDeleteFile::try_from(&delete.data_file))
                                .collect::<Result<Vec<_>>>()
                            {
                                Ok(files) => files,
                                Err(error) => return Some(Err(error)),
                            };
                            match serde_json::to_string(&RewriteScanContext {
                                read_schema: arrow_schema,
                                iceberg_schema: read_schema,
                                positional_deletes,
                                equality_deletes,
                                first_row_id: entry.data_file.first_row_id,
                                data_sequence_number: sequence,
                                preserve_lineage,
                            }) {
                                Ok(ctx) => Some(ctx),
                                Err(error) => {
                                    return Some(Err(
                                        datafusion_common::DataFusionError::External(Box::new(
                                            error,
                                        )),
                                    ));
                                }
                            }
                        } else {
                            None
                        };
                        // A partition-wide delete file can include records for other data files.
                        let deleted_records = deletes
                            .positional
                            .iter()
                            .filter(|delete| {
                                crate::spec::delete_index::referenced_path(&delete.data_file)
                                    .is_some()
                            })
                            .map(|delete| delete.data_file.record_count)
                            .fold(0u64, u64::saturating_add);
                        let delete_file_count = deletes.positional.len() + deletes.equality.len();
                        let mut file = RewriteFile::new(entry.data_file, metadata.default_spec_id);
                        file.has_deletes = !deletes.is_empty();
                        file.high_delete_ratio = file.record_count > 0
                            && (deleted_records as f64 / file.record_count as f64)
                                >= rewrite_options.delete_ratio_threshold;
                        file.too_many_deletes =
                            delete_file_count >= rewrite_options.delete_file_threshold;
                        file.identity_partition_defaults = defaults;
                        file.rewrite_scan_context = scan_context;
                        Some(Ok(file))
                    })
                    .collect::<Result<Vec<_>>>()
            }
        })
        .buffered(concurrency)
        .try_fold(Vec::new(), |mut files, batch| async move {
            files.extend(batch);
            Ok(files)
        })
        .await?;

    let mut groups = select_file_groups(&live_files, &rewrite_options)?;
    let files_with_deletes: HashSet<&str> = live_files
        .iter()
        .filter(|file| file.has_deletes)
        .map(|file| file.file_path.as_str())
        .collect();
    let group_digested_deletes: Vec<bool> = groups
        .iter()
        .map(|group| {
            group
                .iter()
                .any(|task| files_with_deletes.contains(task.path.as_str()))
        })
        .collect();
    let digested_deletes = group_digested_deletes.iter().any(|&flag| flag);
    let selected_files = groups.iter().flatten().collect::<Vec<_>>();

    let selected_data_file_paths = selected_files
        .iter()
        .map(|file| file.path.clone())
        .collect::<Vec<_>>();
    let rewritten_bytes = selected_files.iter().try_fold(0u64, |total, file| {
        total.checked_add(file.size).ok_or_else(|| {
            datafusion_common::DataFusionError::Plan(
                "rewrite_data_files byte count overflow".to_string(),
            )
        })
    })?;
    // The first v3 snapshot assigns IDs even to untouched files. All workers read
    // the same pinned snapshot, so later batches could not preserve those new IDs.
    let assign_lineage = preserve_lineage
        && current_snapshot.is_some_and(|snapshot| snapshot.first_row_id.is_none());
    let plan = RewriteDataFilesPlan {
        metadata_root: Some(table.table_url().to_string()),
        commit_target,
        expected_snapshot_id,
        // V3 upgraded files have null lineage. Use the new commit's data/file sequence so
        // readers inheriting either sequence agree. Native V3 lineage is materialized.
        // Strict snapshot CAS (no rebase) makes advancing this sequence safe for deletes.
        starting_sequence_number: (rewrite_options.use_starting_sequence_number
            && !preserve_lineage)
            .then(|| current_snapshot.map_or(0, Snapshot::sequence_number)),
        removed_data_file_paths: selected_data_file_paths,
        remove_dangling_deletes: rewrite_options.remove_dangling_deletes,
        digested_deletes,
        statistics_mode: rewrite_options.statistics_mode,
        partial_progress: rewrite_options
            .partial_progress
            .filter(|_| !groups.is_empty())
            .map(|(max_commits, max_failed_commits)| PartialProgress {
                max_commits: if assign_lineage { 1 } else { max_commits },
                max_failed_commits,
                groups: groups
                    .iter()
                    .map(|group| {
                        (
                            group.len(),
                            group.iter().map(|file| file.size).sum::<u64>() as i64,
                        )
                    })
                    .collect(),
                group_digested_deletes,
            }),
        rewritten_data_files_count: i32::try_from(selected_files.len()).map_err(|error| {
            datafusion_common::DataFusionError::Plan(format!(
                "rewrite_data_files file count overflow: {error}"
            ))
        })?,
        rewritten_bytes_count: i64::try_from(rewritten_bytes).map_err(|error| {
            datafusion_common::DataFusionError::Plan(format!(
                "rewrite_data_files byte count overflow: {error}"
            ))
        })?,
    };

    if groups.is_empty() {
        groups.push(vec![]);
    }
    let assignments = assign_groups_to_lanes(
        &groups,
        rewrite_options.max_concurrent_file_groups,
        rewrite_options.job_order,
    );
    let scan_schema = Arc::new(DFSchema::try_from(base_arrow_schema)?);
    let scan = LogicalPlan::Extension(Extension {
        node: Arc::new(RewriteDataFilesScanNode::new(
            table.table_url().to_string(),
            groups,
            scan_schema,
        )),
    });
    let writer = LogicalPlan::Extension(Extension {
        node: Arc::new(IcebergWriteNode::new(
            Arc::new(scan),
            IcebergWriteNodeOptions {
                output: sail_common_datafusion::command::CommandOutput::Count,
                path: path.clone(),
                mode: SinkMode::Append,
                partition_by: vec![],
                rewrite_spec_id: rewrite_options.output_spec_id,
                bucket_by: None,
                sort_order: vec![],
                options,
                lakehouse_table,
                snapshot_pins: None,
                planned_metadata_location: Some(table.metadata_location().to_string()),
                defer_commit: true,
                target_file_size: Some(rewrite_options.target_file_size),
                preserve_input_partitions: true,
                rewrite_lineage: preserve_lineage,
                rewrite_sort: rewrite_options.sort,
            },
        )?),
    });
    let runner = LogicalPlan::Extension(Extension {
        node: Arc::new(RewriteDataFilesRunNode {
            input: writer,
            assignments,
            group_schema: plan
                .partial_progress
                .as_ref()
                .map(|_| {
                    DFSchema::try_from(crate::physical_plan::IcebergRewriteExec::group_schema()?)
                        .map(Arc::new)
                })
                .transpose()?,
        }),
    });
    Ok((runner, plan))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RewriteJobOrder {
    None,
    BytesAsc,
    BytesDesc,
    FilesAsc,
    FilesDesc,
}

impl RewriteJobOrder {
    fn parse(raw: &str) -> Result<Self> {
        let normalized = raw.replacen('-', "_", 1).to_ascii_uppercase();
        match normalized.as_str() {
            "NONE" => Ok(Self::None),
            "BYTES_ASC" => Ok(Self::BytesAsc),
            "BYTES_DESC" => Ok(Self::BytesDesc),
            "FILES_ASC" => Ok(Self::FilesAsc),
            "FILES_DESC" => Ok(Self::FilesDesc),
            _ => plan_err!("Invalid rewrite job order name: {raw}"),
        }
    }
}

struct RewriteOptions {
    sort: Option<super::RewriteSort>,
    rewrite_all: bool,
    target_file_size: u64,
    min_file_size: u64,
    max_file_size: u64,
    min_input_files: usize,
    max_file_group_size: u64,
    max_file_group_input_files: usize,
    max_concurrent_file_groups: usize,
    delete_file_threshold: usize,
    delete_ratio_threshold: f64,
    job_order: RewriteJobOrder,
    use_starting_sequence_number: bool,
    output_spec_id: Option<i32>,
    partial_progress: Option<(usize, usize)>,
    remove_dangling_deletes: bool,
    statistics_mode: RewriteStatisticsMode,
}

/// Only retain fields needed for grouping; manifest column metrics stay out of the driver plan.
struct RewriteFile {
    has_deletes: bool,
    high_delete_ratio: bool,
    too_many_deletes: bool,
    content: DataContentType,
    file_path: String,
    file_format: DataFileFormat,
    group_partition: Vec<Option<Literal>>,
    record_count: u64,
    file_size_in_bytes: u64,
    partition_spec_id: i32,
    identity_partition_defaults: IdentityPartitionDefaults,
    rewrite_scan_context: Option<String>,
}

impl RewriteFile {
    fn new(file: DataFile, default_spec_id: i32) -> Self {
        // SPDX-SnippetBegin
        // SPDX-License-Identifier: Apache-2.0
        // SPDX-SnippetComment: Credit: https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/main/java/org/apache/iceberg/actions/BinPackRewriteFilePlanner.java#L313-L329
        // Older specs can span current partitions. Group them with the empty (all-null)
        // partition, preserving the actual spec and identity defaults for each scan task.
        let group_partition = if file.partition_spec_id == default_spec_id
            && file.partition.iter().any(Option::is_some)
        {
            file.partition
        } else {
            vec![]
        };
        // SPDX-SnippetEnd
        Self {
            has_deletes: false,
            high_delete_ratio: false,
            too_many_deletes: false,
            content: file.content,
            file_path: file.file_path,
            file_format: file.file_format,
            group_partition,
            record_count: file.record_count,
            file_size_in_bytes: file.file_size_in_bytes,
            partition_spec_id: file.partition_spec_id,
            identity_partition_defaults: Default::default(),
            rewrite_scan_context: None,
        }
    }
}

fn rewrite_options(
    session: &dyn Session,
    call: &LakeProcedureCall,
    metadata: &crate::spec::TableMetadata,
    case_sensitive: bool,
) -> Result<RewriteOptions> {
    let table_properties = &metadata.properties;
    let provided = optional_string_map(&call.invocation, "options")?.unwrap_or_default();
    let mut options = BTreeMap::new();
    for (key, value) in provided {
        let normalized = key.to_ascii_lowercase();
        if options.insert(normalized.clone(), value).is_some() {
            return plan_err!("Duplicate rewrite_data_files option '{normalized}'");
        }
    }
    let sort = super::rewrite_sort::rewrite_sort(
        &call.invocation,
        metadata,
        case_sensitive,
        &mut options,
    )?;
    const ZORDER_ONLY: &[&str] = &["var-length-contribution", "max-output-size"];
    if let Some(option) = options
        .keys()
        .find(|key| ZORDER_ONLY.contains(&key.as_str()))
    {
        return plan_err!("Cannot use option '{option}', it is only supported for ZOrder rewrites");
    }
    const SUPPORTED: &[&str] = &[
        "rewrite-all",
        "target-file-size-bytes",
        "min-file-size-bytes",
        "max-file-size-bytes",
        "min-input-files",
        "max-file-group-size-bytes",
        "max-file-group-input-files",
        "max-concurrent-file-group-rewrites",
        "delete-file-threshold",
        "delete-ratio-threshold",
        "rewrite-job-order",
        "use-starting-sequence-number",
        "output-spec-id",
        "remove-dangling-deletes",
        "partial-progress.enabled",
        "partial-progress.max-commits",
        "partial-progress.max-failed-commits",
    ];
    if let Some(unsupported) = options
        .keys()
        .find(|key| !SUPPORTED.contains(&key.as_str()))
    {
        return not_impl_err!("rewrite_data_files option '{unsupported}' is not implemented yet");
    }

    let target_file_size = option_u64(&options, "target-file-size-bytes")?
        .or_else(|| {
            table_properties
                .get("write.target-file-size-bytes")
                .and_then(|value| value.parse().ok())
        })
        .unwrap_or(DEFAULT_TARGET_FILE_SIZE);
    let min_file_size = option_u64(&options, "min-file-size-bytes")?
        .unwrap_or_else(|| target_file_size.saturating_mul(75) / 100);
    let max_file_size = option_u64(&options, "max-file-size-bytes")?
        .unwrap_or_else(|| target_file_size.saturating_mul(180) / 100);
    let min_input_files = option_u64(&options, "min-input-files")?
        .map(usize::try_from)
        .transpose()
        .map_err(|error| {
            datafusion_common::DataFusionError::Plan(format!(
                "Invalid rewrite_data_files min-input-files: {error}"
            ))
        })?
        .unwrap_or(DEFAULT_MIN_INPUT_FILES);
    let rewrite_all = option_bool(&options, "rewrite-all")?.unwrap_or(false);
    let max_file_group_size =
        option_u64(&options, "max-file-group-size-bytes")?.unwrap_or(DEFAULT_MAX_FILE_GROUP_SIZE);
    let max_file_group_input_files = option_u64(&options, "max-file-group-input-files")?
        .map(|value| usize::try_from(value).unwrap_or(usize::MAX))
        .unwrap_or(DEFAULT_MAX_FILE_GROUP_INPUT_FILES);
    let max_concurrent_file_groups = option_u64(&options, "max-concurrent-file-group-rewrites")?
        .map(usize::try_from)
        .transpose()
        .map_err(|error| {
            datafusion_common::plan_datafusion_err!("Invalid rewrite concurrency: {error}")
        })?
        .unwrap_or(DEFAULT_MAX_CONCURRENT_FILE_GROUPS);
    let delete_file_threshold = option_u64(&options, "delete-file-threshold")?
        .map(|value| usize::try_from(value).unwrap_or(usize::MAX))
        .unwrap_or(DEFAULT_DELETE_FILE_THRESHOLD);
    let delete_ratio_threshold =
        option_f64(&options, "delete-ratio-threshold")?.unwrap_or(DEFAULT_DELETE_RATIO_THRESHOLD);
    let job_order = options
        .get("rewrite-job-order")
        .map(|value| RewriteJobOrder::parse(value))
        .transpose()?
        .unwrap_or(RewriteJobOrder::None);
    let use_starting_sequence_number =
        option_bool(&options, "use-starting-sequence-number")?.unwrap_or(true);
    let output_spec_id = option_i32(&options, "output-spec-id")?;
    let remove_dangling_deletes =
        option_bool(&options, "remove-dangling-deletes")?.unwrap_or(false);
    let statistics_mode = session
        .config()
        .get_extension::<IcebergStatisticsSessionConfig>()
        .map(|ext| ext.config().rewrite_data_files_mode)
        .unwrap_or_default();
    let partial_progress_enabled =
        option_bool(&options, "partial-progress.enabled")?.unwrap_or(false);
    let progress_limit = |name: &str| {
        option_i32(&options, name)?
            .map(|value| {
                usize::try_from(value).map_err(|_| {
                    datafusion_common::plan_datafusion_err!(
                        "Invalid rewrite_data_files option '{name}={value}': must be nonnegative"
                    )
                })
            })
            .transpose()
    };
    let partial_progress_max_commits = progress_limit("partial-progress.max-commits")?
        .unwrap_or(DEFAULT_PARTIAL_PROGRESS_MAX_COMMITS);
    let partial_progress_max_failed_commits =
        progress_limit("partial-progress.max-failed-commits")?
            .unwrap_or(partial_progress_max_commits);

    if max_file_group_size == 0
        || max_file_group_input_files == 0
        || max_concurrent_file_groups == 0
    {
        return plan_err!(
            "rewrite_data_files max-file-group-size-bytes, max-file-group-input-files, and max-concurrent-file-group-rewrites must be positive"
        );
    }
    if target_file_size == 0
        || min_input_files == 0
        || min_file_size >= target_file_size
        || target_file_size >= max_file_size
    {
        return plan_err!(
            "Invalid rewrite_data_files sizing options: min-file-size-bytes must be less than the positive target-file-size-bytes, target-file-size-bytes must be less than max-file-size-bytes, and min-input-files must be positive"
        );
    }
    if !delete_ratio_threshold.is_finite()
        || delete_ratio_threshold <= 0.0
        || delete_ratio_threshold > 1.0
    {
        return plan_err!(
            "Invalid rewrite_data_files option 'delete-ratio-threshold={delete_ratio_threshold}': must be > 0 and <= 1"
        );
    }
    if let Some(spec_id) = output_spec_id
        && !metadata
            .partition_specs
            .iter()
            .any(|spec| spec.spec_id() == spec_id)
    {
        return plan_err!("Cannot find partition spec with id {spec_id}");
    }
    if partial_progress_enabled && partial_progress_max_commits == 0 {
        return plan_err!(
            "'partial-progress.max-commits' must be > 0 when partial-progress.enabled is true"
        );
    }
    Ok(RewriteOptions {
        sort,
        rewrite_all,
        target_file_size,
        min_file_size,
        max_file_size,
        min_input_files,
        max_file_group_size,
        max_file_group_input_files,
        max_concurrent_file_groups,
        delete_file_threshold,
        delete_ratio_threshold,
        job_order,
        use_starting_sequence_number,
        output_spec_id,
        partial_progress: partial_progress_enabled.then_some((
            partial_progress_max_commits,
            partial_progress_max_failed_commits,
        )),
        remove_dangling_deletes,
        statistics_mode,
    })
}

fn select_file_groups(
    live_files: &[RewriteFile],
    options: &RewriteOptions,
) -> Result<Vec<Vec<IcebergFileTask>>> {
    let candidates = live_files
        .iter()
        .filter(|file| matches!(file.content, DataContentType::Data))
        .filter(|file| {
            options.rewrite_all
                || file.high_delete_ratio
                || file.too_many_deletes
                || file.file_size_in_bytes < options.min_file_size
                || file.file_size_in_bytes > options.max_file_size
        })
        .collect::<Vec<_>>();
    let delete_candidates: HashSet<_> = candidates
        .iter()
        .filter(|file| file.high_delete_ratio || file.too_many_deletes)
        .map(|file| file.file_path.as_str())
        .collect();
    let unsupported_files = candidates
        .iter()
        .filter(|file| file.file_format != DataFileFormat::Parquet)
        .map(|file| file.file_path.as_str())
        .collect::<HashSet<_>>();
    let groups = rewrite_groups(
        &candidates,
        options.max_file_group_size,
        options.max_file_group_input_files,
    )?;
    let mut selected = Vec::new();
    for group in groups {
        let input_size = group.iter().try_fold(0u64, |total, file| {
            total.checked_add(file.size).ok_or_else(|| {
                datafusion_common::plan_datafusion_err!(
                    "rewrite_data_files group byte count overflow"
                )
            })
        })?;
        let enough_input_files = group.len() > 1 && group.len() >= options.min_input_files;
        let enough_content = group.len() > 1 && input_size > options.target_file_size;
        let oversized_content = input_size > options.max_file_size;
        let has_delete_trigger = group
            .iter()
            .any(|file| delete_candidates.contains(file.path.as_str()));
        if !group.is_empty()
            && (options.rewrite_all
                || enough_input_files
                || enough_content
                || oversized_content
                || has_delete_trigger)
        {
            if group
                .iter()
                .any(|file| unsupported_files.contains(file.path.as_str()))
            {
                return not_impl_err!("rewrite_data_files supports only Parquet data files");
            }
            selected.push(group);
        }
    }
    match options.job_order {
        RewriteJobOrder::None => {}
        RewriteJobOrder::BytesAsc => {
            selected.sort_by_key(|group| group.iter().map(|file| file.size).sum::<u64>());
        }
        RewriteJobOrder::BytesDesc => {
            selected.sort_by_key(|group| Reverse(group.iter().map(|file| file.size).sum::<u64>()));
        }
        RewriteJobOrder::FilesAsc => {
            selected.sort_by_key(Vec::len);
        }
        RewriteJobOrder::FilesDesc => {
            selected.sort_by_key(|group| Reverse(group.len()));
        }
    }
    Ok(selected)
}

fn assign_groups_to_lanes(
    groups: &[Vec<IcebergFileTask>],
    max_concurrent_file_groups: usize,
    job_order: RewriteJobOrder,
) -> Vec<Vec<usize>> {
    if job_order == RewriteJobOrder::None {
        return balance_by_size(
            (0..groups.len()).collect(),
            max_concurrent_file_groups,
            |index| groups[*index].iter().map(|file| file.size).sum(),
        );
    }
    let count = max_concurrent_file_groups.max(1).min(groups.len().max(1));
    let mut lanes: Vec<Vec<usize>> = Vec::from_fn(count, |_| vec![]);
    let mut loads: BinaryHeap<_> = (0..count).map(|index| Reverse((0u64, index))).collect();
    for (group_index, group) in groups.iter().enumerate() {
        if let Some(Reverse((bytes, lane))) = loads.pop() {
            let group_size = group.iter().map(|file| file.size).sum::<u64>().max(1);
            loads.push(Reverse((bytes.saturating_add(group_size), lane)));
            lanes[lane].push(group_index);
        }
    }
    lanes
}

fn rewrite_groups(
    files: &[&RewriteFile],
    max_group_size: u64,
    max_group_input_files: usize,
) -> Result<Vec<Vec<IcebergFileTask>>> {
    if max_group_size == 0 || max_group_input_files == 0 {
        return plan_err!("Iceberg rewrite group size and input file limit must be positive");
    }
    let mut partitions = HashMap::new();
    for file in files {
        partitions
            .entry(&file.group_partition)
            .or_insert_with(Vec::new)
            .push(IcebergFileTask {
                path: file.file_path.clone(),
                size: file.file_size_in_bytes,
                records: file.record_count,
                spec_id: file.partition_spec_id,
                identity_partition_defaults: file.identity_partition_defaults.clone(),
                rewrite_scan_context: file.rewrite_scan_context.clone(),
            });
    }
    let mut groups: Vec<Vec<IcebergFileTask>> = Vec::new();
    for mut files in partitions.into_values() {
        files.sort_by(|left, right| right.size.cmp(&left.size).then(left.path.cmp(&right.path)));
        let mut capacity = BTreeSet::new();
        for file in files {
            if let Some((remaining, index)) = capacity.range((file.size, 0)..).next().copied() {
                capacity.remove(&(remaining, index));
                let next_remaining = remaining - file.size;
                groups[index].push(file);
                if groups[index].len() < max_group_input_files {
                    capacity.insert((next_remaining, index));
                }
            } else {
                // A file is indivisible until scans carry row-group ranges.
                if file.size < max_group_size && max_group_input_files > 1 {
                    capacity.insert((max_group_size - file.size, groups.len()));
                }
                groups.push(vec![file]);
            }
        }
    }
    for group in &mut groups {
        group.sort_by(|left, right| left.path.cmp(&right.path));
    }
    groups.sort_by(|left, right| {
        left.first()
            .map(|file| &file.path)
            .cmp(&right.first().map(|file| &file.path))
    });
    if groups.is_empty() {
        groups.push(vec![]);
    }
    Ok(groups)
}

fn option_u64(options: &BTreeMap<String, String>, name: &str) -> Result<Option<u64>> {
    options
        .get(name)
        .map(|value| {
            value.parse::<u64>().map_err(|error| {
                datafusion_common::DataFusionError::Plan(format!(
                    "Invalid rewrite_data_files option '{name}={value}': {error}"
                ))
            })
        })
        .transpose()
}

fn option_i32(options: &BTreeMap<String, String>, name: &str) -> Result<Option<i32>> {
    options
        .get(name)
        .map(|value| {
            value.parse::<i32>().map_err(|error| {
                datafusion_common::DataFusionError::Plan(format!(
                    "Invalid rewrite_data_files option '{name}={value}': {error}"
                ))
            })
        })
        .transpose()
}

fn option_f64(options: &BTreeMap<String, String>, name: &str) -> Result<Option<f64>> {
    options
        .get(name)
        .map(|value| {
            value.parse::<f64>().map_err(|error| {
                datafusion_common::DataFusionError::Plan(format!(
                    "Invalid rewrite_data_files option '{name}={value}': {error}"
                ))
            })
        })
        .transpose()
}

fn option_bool(options: &BTreeMap<String, String>, name: &str) -> Result<Option<bool>> {
    options
        .get(name)
        .map(|value| match value.to_ascii_lowercase().as_str() {
            "true" => Ok(true),
            "false" => Ok(false),
            _ => plan_err!("Invalid rewrite_data_files option '{name}={value}': expected boolean"),
        })
        .transpose()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::PrimitiveLiteral;

    #[test]
    fn rewrite_plan_preserves_resolved_authority_across_serialization()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let friendly = url::Url::parse(
            "abfss://workspace@onelake.dfs.fabric.microsoft.com/item.Lakehouse/Tables/t/",
        )?;
        let guid = url::Url::parse("abfss://8f0c@onelake.dfs.fabric.microsoft.com/3a1d/Tables/t/")?;
        let mut plan: RewriteDataFilesPlan = serde_json::from_value(serde_json::json!({
            "removed_data_file_paths": [], "rewritten_data_files_count": 0, "rewritten_bytes_count": 0
        }))?;
        assert_eq!(plan.metadata_root(&friendly), None);
        plan.metadata_root = Some(guid.to_string());
        let decoded: RewriteDataFilesPlan = serde_json::from_slice(&serde_json::to_vec(&plan)?)?;
        assert_eq!(decoded.metadata_root(&friendly), Some(guid));
        Ok(())
    }

    fn data_file(path: &str, size: u64, partition: i32) -> RewriteFile {
        RewriteFile {
            has_deletes: false,
            high_delete_ratio: false,
            too_many_deletes: false,
            content: DataContentType::Data,
            file_path: path.to_string(),
            file_format: DataFileFormat::Parquet,
            group_partition: vec![Some(Literal::Primitive(PrimitiveLiteral::Int(partition)))],
            record_count: 1,
            file_size_in_bytes: size,
            partition_spec_id: 0,
            identity_partition_defaults: Default::default(),
            rewrite_scan_context: None,
        }
    }

    fn default_test_options() -> RewriteOptions {
        RewriteOptions {
            sort: None,
            rewrite_all: false,
            target_file_size: 100,
            min_file_size: 75,
            max_file_size: 180,
            min_input_files: 2,
            max_file_group_size: DEFAULT_MAX_FILE_GROUP_SIZE,
            max_file_group_input_files: DEFAULT_MAX_FILE_GROUP_INPUT_FILES,
            max_concurrent_file_groups: DEFAULT_MAX_CONCURRENT_FILE_GROUPS,
            delete_file_threshold: DEFAULT_DELETE_FILE_THRESHOLD,
            delete_ratio_threshold: DEFAULT_DELETE_RATIO_THRESHOLD,
            job_order: RewriteJobOrder::None,
            use_starting_sequence_number: true,
            output_spec_id: None,
            partial_progress: None,
            remove_dangling_deletes: false,
            statistics_mode: RewriteStatisticsMode::Auto,
        }
    }

    #[test]
    fn binpack_selection_applies_thresholds_per_partition() -> Result<()> {
        let mut files = vec![
            data_file("p1-a", 10, 1),
            data_file("p1-b", 10, 1),
            data_file("p2-a", 10, 2),
            data_file("p3-large", 200, 3),
        ];
        let options = default_test_options();

        // Unsupported formats in ineligible groups do not turn a no-op into an error.
        files[2].file_format = DataFileFormat::Avro;
        let selected = select_file_groups(&files, &options)?
            .into_iter()
            .flatten()
            .map(|file| file.path)
            .collect::<Vec<_>>();

        assert_eq!(selected, vec!["p1-a", "p1-b", "p3-large"]);
        Ok(())
    }

    // SPDX-SnippetBegin
    // SPDX-License-Identifier: Apache-2.0
    // SPDX-SnippetComment: Credit: https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/test/java/org/apache/iceberg/actions/TestBinPackRewriteFilePlanner.java#L371-L453
    #[test]
    fn binpack_selects_groups_by_file_count_or_content_size() -> Result<()> {
        for (sizes, min, target, max, min_count, expected) in [
            (vec![100, 450, 1000], 250, 500, 750, 5, vec![100, 1000]),
            (vec![100; 4], 150, 1000, 5000, 3, vec![100; 4]),
            (vec![100; 3], 200, 250, 500, 5, vec![100; 3]),
            (vec![2000], 200, 250, 500, 5, vec![2000]),
            (vec![10, 20, 30], 30, 500, 750, 1, vec![10, 20]),
        ] {
            let files = sizes
                .iter()
                .enumerate()
                .map(|(index, &size)| data_file(&format!("file-{index}"), size, 0))
                .collect::<Vec<_>>();
            let options = RewriteOptions {
                min_file_size: min,
                target_file_size: target,
                max_file_size: max,
                min_input_files: min_count,
                ..default_test_options()
            };
            let groups = select_file_groups(&files, &options)?;
            assert_eq!(groups.len(), 1);
            assert_eq!(
                groups[0].iter().map(|file| file.size).collect::<Vec<_>>(),
                expected
            );
        }
        Ok(())
    }
    // SPDX-SnippetEnd

    #[test]
    fn rewrite_groups_scale_and_keep_partitions_separate() -> Result<()> {
        let files = (0..20)
            .map(|index| data_file(&format!("file-{index:02}"), 60, index % 2))
            .collect::<Vec<_>>();
        let selected = files.iter().collect::<Vec<_>>();
        let groups = rewrite_groups(&selected, 100, DEFAULT_MAX_FILE_GROUP_INPUT_FILES)?;
        assert_eq!(groups.len(), 20);
        assert_eq!(groups.iter().map(Vec::len).sum::<usize>(), files.len());
        for group in groups {
            assert!(group.iter().map(|task| task.size).sum::<u64>() <= 100);
            let partitions = group
                .iter()
                .map(|task| {
                    files
                        .iter()
                        .find(|file| file.file_path == task.path)
                        .map(|file| file.group_partition.clone())
                })
                .collect::<std::collections::HashSet<_>>();
            assert_eq!(partitions.len(), 1);
        }
        Ok(())
    }

    #[test]
    fn rewrite_group_limit_packs_small_files_and_isolates_oversized_files() -> Result<()> {
        let files = [60, 60, 40, 40, 300]
            .into_iter()
            .enumerate()
            .map(|(index, size)| data_file(&format!("file-{index}"), size, 0))
            .collect::<Vec<_>>();
        let selected = files.iter().collect::<Vec<_>>();
        let groups = rewrite_groups(&selected, 100, DEFAULT_MAX_FILE_GROUP_INPUT_FILES)?;
        assert_eq!(
            groups
                .iter()
                .map(|group| group.iter().map(|file| file.size).sum::<u64>())
                .collect::<Vec<_>>(),
            vec![100, 100, 300]
        );
        assert_eq!(groups[2].len(), 1);
        let assignments = balance_by_size((0..groups.len()).collect(), 2, |index| {
            groups[*index].iter().map(|file| file.size).sum()
        });
        assert_eq!(assignments, vec![vec![2], vec![0, 1]]);
        assert_eq!(
            rewrite_groups(&[], 100, DEFAULT_MAX_FILE_GROUP_INPUT_FILES)?,
            vec![vec![]]
        );
        assert!(rewrite_groups(&selected, 0, DEFAULT_MAX_FILE_GROUP_INPUT_FILES).is_err());
        assert!(rewrite_groups(&selected, 100, 0).is_err());
        Ok(())
    }

    #[test]
    fn max_file_group_input_files_caps_group_cardinality() -> Result<()> {
        let files = (0..5)
            .map(|index| data_file(&format!("file-{index}"), 10, 0))
            .collect::<Vec<_>>();
        let selected = files.iter().collect::<Vec<_>>();
        let groups = rewrite_groups(&selected, 1000, 2)?;
        assert_eq!(
            groups.iter().map(Vec::len).collect::<Vec<_>>(),
            vec![2, 2, 1]
        );
        Ok(())
    }

    #[test]
    fn delete_file_threshold_and_job_order_control_selection_and_ordering() -> Result<()> {
        let mut files = vec![
            data_file("p1-a", 100, 1),
            data_file("p2-a", 10, 2),
            data_file("p2-b", 10, 2),
            data_file("p2-c", 10, 2),
            data_file("p3-a", 25, 3),
            data_file("p3-b", 25, 3),
        ];
        files[0].too_many_deletes = true;

        let bytes_desc = select_file_groups(
            &files,
            &RewriteOptions {
                job_order: RewriteJobOrder::BytesDesc,
                ..default_test_options()
            },
        )?;
        assert_eq!(
            bytes_desc
                .iter()
                .map(|g| g.iter().map(|f| f.size).sum::<u64>())
                .collect::<Vec<_>>(),
            vec![100, 50, 30]
        );

        let files_desc = select_file_groups(
            &files,
            &RewriteOptions {
                job_order: RewriteJobOrder::FilesDesc,
                ..default_test_options()
            },
        )?;
        assert_eq!(
            files_desc.iter().map(Vec::len).collect::<Vec<_>>(),
            vec![3, 2, 1]
        );

        let lanes = assign_groups_to_lanes(&files_desc, 1, RewriteJobOrder::FilesDesc);
        assert_eq!(lanes, vec![vec![0, 1, 2]]);
        Ok(())
    }

    #[test]
    fn delete_file_threshold_accepts_zero_and_rejects_negative() -> Result<()> {
        use sail_common_datafusion::lakeprocedure::{
            LakeProcedureInvocation, LakeProcedureInvocationId, LakeProcedureValue,
        };

        use crate::procedure::IcebergProcedureType;

        let make_call = |threshold: &str| -> Result<LakeProcedureCall> {
            let procedure = IcebergProcedureType::RewriteDataFiles
                .descriptor()
                .ok_or_else(|| datafusion_common::plan_datafusion_err!("missing descriptor"))?;
            let options_arg = LakeProcedureValue::StringMap(BTreeMap::from([(
                "delete-file-threshold".to_string(),
                threshold.to_string(),
            )]));
            let invocation = LakeProcedureInvocation {
                procedure,
                arguments: vec![
                    LakeProcedureValue::Utf8("t".to_string()),
                    LakeProcedureValue::Null,
                    LakeProcedureValue::Null,
                    options_arg,
                    LakeProcedureValue::Null,
                ],
            };
            Ok(LakeProcedureCall {
                invocation_id: LakeProcedureInvocationId("test".to_string()),
                catalog: "default".to_string(),
                namespace: vec!["system".to_string()],
                lake_source: "iceberg".to_string(),
                target: None,
                invocation,
            })
        };
        let metadata = crate::spec::TableMetadata {
            format_version: crate::spec::FormatVersion::V2,
            table_uuid: None,
            location: "memory://bucket/t".to_string(),
            last_sequence_number: 0,
            last_updated_ms: 0,
            last_column_id: 0,
            schemas: vec![],
            current_schema_id: 0,
            partition_specs: vec![],
            default_spec_id: 0,
            last_partition_id: 0,
            properties: HashMap::new(),
            current_snapshot_id: None,
            snapshots: vec![],
            snapshot_log: vec![],
            metadata_log: vec![],
            sort_orders: vec![],
            default_sort_order_id: None,
            refs: HashMap::new(),
            statistics: vec![],
            partition_statistics: vec![],
            encryption_keys: vec![],
            next_row_id: None,
        };

        let ctx = datafusion::prelude::SessionContext::new();
        let zero_options = rewrite_options(&ctx.state(), &make_call("0")?, &metadata, false)?;
        assert_eq!(zero_options.delete_file_threshold, 0);

        match rewrite_options(&ctx.state(), &make_call("-1")?, &metadata, false) {
            Err(err) => {
                assert!(
                    err.to_string().contains("delete-file-threshold=-1"),
                    "unexpected error: {err}"
                );
                Ok(())
            }
            Ok(_) => plan_err!("delete-file-threshold=-1 must fail"),
        }
    }

    #[test]
    fn rewrite_statistics_mode_uses_app_config_and_rejects_unofficial_option() -> Result<()> {
        use datafusion::execution::SessionStateBuilder;
        use datafusion::prelude::SessionConfig;
        use sail_common::config::IcebergStatisticsConfig;
        use sail_common_datafusion::lakeprocedure::{
            LakeProcedureInvocation, LakeProcedureInvocationId, LakeProcedureValue,
        };

        use crate::procedure::IcebergProcedureType;

        let make_call = |opt: Option<&str>| -> Result<LakeProcedureCall> {
            let procedure = IcebergProcedureType::RewriteDataFiles
                .descriptor()
                .ok_or_else(|| datafusion_common::plan_datafusion_err!("missing descriptor"))?;
            let options_arg = match opt {
                Some(val) => LakeProcedureValue::StringMap(BTreeMap::from([(
                    "rewrite-statistics".to_string(),
                    val.to_string(),
                )])),
                None => LakeProcedureValue::Null,
            };
            Ok(LakeProcedureCall {
                invocation_id: LakeProcedureInvocationId("test".to_string()),
                catalog: "default".to_string(),
                namespace: vec!["system".to_string()],
                lake_source: "iceberg".to_string(),
                target: None,
                invocation: LakeProcedureInvocation {
                    procedure,
                    arguments: vec![
                        LakeProcedureValue::Utf8("t".to_string()),
                        LakeProcedureValue::Null,
                        LakeProcedureValue::Null,
                        options_arg,
                        LakeProcedureValue::Null,
                    ],
                },
            })
        };

        let make_session = |mode: Option<RewriteStatisticsMode>| {
            let mut config = SessionConfig::new();
            if let Some(mode) = mode {
                config = config.with_extension(Arc::new(IcebergStatisticsSessionConfig::new(
                    IcebergStatisticsConfig {
                        rewrite_data_files_mode: mode,
                        ..IcebergStatisticsConfig::default()
                    },
                )));
            }
            SessionStateBuilder::new().with_config(config).build()
        };

        let metadata = crate::spec::TableMetadata {
            format_version: crate::spec::FormatVersion::V2,
            table_uuid: None,
            location: "memory://bucket/t".to_string(),
            last_sequence_number: 0,
            last_updated_ms: 0,
            last_column_id: 0,
            schemas: vec![],
            current_schema_id: 0,
            partition_specs: vec![],
            default_spec_id: 0,
            last_partition_id: 0,
            properties: HashMap::new(),
            current_snapshot_id: None,
            snapshots: vec![],
            snapshot_log: vec![],
            metadata_log: vec![],
            sort_orders: vec![],
            default_sort_order_id: None,
            refs: HashMap::new(),
            statistics: vec![],
            partition_statistics: vec![],
            encryption_keys: vec![],
            next_row_id: None,
        };

        // Default is Auto when AppConfig extension is absent
        assert_eq!(
            rewrite_options(&make_session(None), &make_call(None)?, &metadata, false)?
                .statistics_mode,
            RewriteStatisticsMode::Auto
        );
        // AppConfig extension controls the rewrite statistics mode
        for mode in [
            RewriteStatisticsMode::Auto,
            RewriteStatisticsMode::Inherit,
            RewriteStatisticsMode::Refresh,
            RewriteStatisticsMode::None,
        ] {
            assert_eq!(
                rewrite_options(
                    &make_session(Some(mode)),
                    &make_call(None)?,
                    &metadata,
                    false
                )?
                .statistics_mode,
                mode
            );
        }
        // Unofficial procedure option is rejected to keep Iceberg procedure signature standard
        assert!(
            rewrite_options(
                &make_session(None),
                &make_call(Some("none"))?,
                &metadata,
                false
            )
            .is_err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn inherit_puffin_raw_copies_compressed_bytes_verbatim_and_drops_removed_fields()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        use datafusion::prelude::SessionContext;
        use object_store::ObjectStoreExt;
        use object_store::memory::InMemory;
        use object_store::path::Path as ObjectPath;

        use crate::io::StoreContext;
        use crate::io::puffin::{PUFFIN_MAGIC, append_puffin_footer, read_puffin_blobs};
        use crate::procedure::stats::table::{PuffinInheritanceTarget, inherit_puffin_raw};
        use crate::spec::{BlobMetadata, NestedField, PrimitiveType, Schema, StatisticsFile, Type};

        let ctx = SessionContext::new();
        let url = url::Url::parse("memory:///inherit_raw/")?;
        let store = Arc::new(InMemory::new());
        ctx.runtime_env().register_object_store(&url, store.clone());
        let store_ctx = StoreContext::new(store.clone(), &url)?;

        // Build a Puffin file with:
        // 1) field 1 Theta blob with non-default zstd compression level (level 9)
        // 2) field 2 Theta blob (dropped from target schema)
        // 3) custom foreign blob with opaque lz4 bytes (never decompressed)
        let theta_raw_level9 = zstd::bulk::compress(b"synthetic-theta-sketch-bytes-1", 9)?;
        let dropped_raw = zstd::bulk::compress(b"synthetic-theta-sketch-bytes-2", 3)?;
        let custom_lz4_raw = b"\x04\x22\x4d\x18opaque-lz4-payload".to_vec();

        let mut old_bytes = PUFFIN_MAGIC.to_vec();
        let off1 = old_bytes.len();
        old_bytes.extend_from_slice(&theta_raw_level9);
        let off2 = old_bytes.len();
        old_bytes.extend_from_slice(&dropped_raw);
        let off3 = old_bytes.len();
        old_bytes.extend_from_slice(&custom_lz4_raw);

        let blob1 = BlobMetadata {
            r#type: "apache-datasketches-theta-v1".into(),
            snapshot_id: 10,
            sequence_number: 1,
            fields: vec![1],
            properties: HashMap::from([("ndv".into(), "42".into())]),
        };
        let blob2 = BlobMetadata {
            r#type: "apache-datasketches-theta-v1".into(),
            snapshot_id: 10,
            sequence_number: 1,
            fields: vec![2],
            properties: HashMap::from([("ndv".into(), "9".into())]),
        };
        let blob3 = BlobMetadata {
            r#type: "custom-index-v1".into(),
            snapshot_id: 10,
            sequence_number: 1,
            fields: vec![],
            properties: HashMap::from([("k".into(), "v".into())]),
        };
        let footer_size = append_puffin_footer(
            &mut old_bytes,
            vec![
                serde_json::json!({
                    "type": blob1.r#type,
                    "snapshot-id": 10,
                    "sequence-number": 1,
                    "fields": [1],
                    "offset": off1,
                    "length": theta_raw_level9.len(),
                    "compression-codec": "zstd",
                    "properties": {"ndv": "42"}
                }),
                serde_json::json!({
                    "type": blob2.r#type,
                    "snapshot-id": 10,
                    "sequence-number": 1,
                    "fields": [2],
                    "offset": off2,
                    "length": dropped_raw.len(),
                    "compression-codec": "zstd",
                    "properties": {"ndv": "9"}
                }),
                serde_json::json!({
                    "type": blob3.r#type,
                    "snapshot-id": 10,
                    "sequence-number": 1,
                    "fields": [],
                    "offset": off3,
                    "length": custom_lz4_raw.len(),
                    "compression-codec": "lz4",
                    "properties": {"k": "v"}
                }),
            ],
        )?;

        let old_path = "memory:///inherit_raw/metadata/10-old.stats";
        store
            .put(
                &ObjectPath::from("inherit_raw/metadata/10-old.stats"),
                old_bytes.clone().into(),
            )
            .await?;
        let source = StatisticsFile {
            snapshot_id: 10,
            statistics_path: old_path.into(),
            file_size_in_bytes: old_bytes.len() as i64,
            file_footer_size_in_bytes: footer_size,
            key_metadata: None,
            blob_metadata: vec![blob1.clone(), blob2, blob3.clone()],
        };

        // Target schema has only field 1 (field 2 was dropped)
        let target_schema = Schema::builder()
            .with_schema_id(2)
            .with_fields([Arc::new(NestedField::optional(
                1,
                "id",
                Type::Primitive(PrimitiveType::Int),
            ))])
            .build()?;

        let replace_chain_ids = HashSet::from([10]);
        let (new_file, new_bytes) = inherit_puffin_raw(
            &ctx.task_ctx(),
            &store_ctx,
            &source,
            PuffinInheritanceTarget {
                snapshots: &[],
                replace_chain_ids: &replace_chain_ids,
                new_snapshot_id: 20,
                schema: &target_schema,
                target_path: "memory:///inherit_raw/metadata/20-new.stats".into(),
            },
        )
        .await?
        .ok_or("expected inherited puffin")?;

        assert_eq!(new_file.snapshot_id, 20);
        assert_eq!(new_file.file_size_in_bytes, new_bytes.len() as i64);
        assert_eq!(new_file.blob_metadata, vec![blob1, blob3]);

        let new_blobs = read_puffin_blobs(&new_bytes)?;
        assert_eq!(new_blobs.len(), 2);
        // Raw compressed payloads are byte-for-byte identical (no decompression/recompression).
        assert_eq!(new_blobs[0].1, theta_raw_level9);
        assert_eq!(new_blobs[0].0["compression-codec"], "zstd");
        assert_eq!(new_blobs[0].0["snapshot-id"], 10);
        assert_eq!(new_blobs[1].1, custom_lz4_raw);
        assert_eq!(new_blobs[1].0["compression-codec"], "lz4");
        Ok(())
    }
}
