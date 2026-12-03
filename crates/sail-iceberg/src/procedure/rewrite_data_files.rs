// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt::Formatter;
use std::sync::Arc;

use datafusion::catalog::Session;
use datafusion::common::{DFSchema, DFSchemaRef, Result, not_impl_err, plan_err};
use datafusion_expr::{Expr, Extension, LogicalPlan, UserDefinedLogicalNodeCore};
use educe::Educe;
use sail_common_datafusion::datasource::{SinkMode, SourceInfo};
use sail_common_datafusion::lakeprocedure::LakeProcedureCall;
use serde::{Deserialize, Serialize};

use super::arguments::{optional_string, optional_string_map};
use crate::datasource::partition_defaults::IdentityPartitionDefaults;
use crate::datasource::type_converter::{apply_name_mapping, iceberg_schema_to_arrow};
use crate::lake_source::{
    IcebergLakeSource, IcebergReadPurpose, IcebergWriteNode, IcebergWriteNodeOptions,
    load_iceberg_read_table,
};
use crate::physical_plan::file_tasks_exec::{IcebergFileTask, RewriteScanContext};
use crate::spec::delete_index::{EqualityDeleteFile, PositionDeleteFile};
use crate::spec::{DataContentType, DataFile, DataFileFormat, FormatVersion, Literal, Snapshot};
use crate::table::files::{balance_by_size, collect_live_entries};

const DEFAULT_TARGET_FILE_SIZE: u64 = 512 * 1024 * 1024;
const DEFAULT_MIN_INPUT_FILES: usize = 5;
const DEFAULT_MAX_FILE_GROUP_SIZE: u64 = 100 * 1024 * 1024 * 1024;
const DEFAULT_MAX_CONCURRENT_FILE_GROUPS: usize = 5;

#[derive(Clone, Debug, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct RewriteDataFilesPlan {
    expected_snapshot_id: Option<i64>,
    starting_sequence_number: Option<i64>,
    removed_data_file_paths: Vec<String>,
    rewritten_data_files_count: i32,
    rewritten_bytes_count: i64,
}

impl RewriteDataFilesPlan {
    pub fn expected_snapshot_id(&self) -> Option<i64> {
        self.expected_snapshot_id
    }

    pub fn starting_sequence_number(&self) -> Option<i64> {
        self.starting_sequence_number
    }

    pub fn removed_data_file_paths(&self) -> &[String] {
        &self.removed_data_file_paths
    }

    pub fn rewritten_data_files_count(&self) -> i32 {
        self.rewritten_data_files_count
    }

    pub fn rewritten_bytes_count(&self) -> i64 {
        self.rewritten_bytes_count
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

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd)]
pub(crate) struct RewriteDataFilesRunNode {
    pub input: LogicalPlan,
    pub assignments: Vec<Vec<usize>>,
}

impl UserDefinedLogicalNodeCore for RewriteDataFilesRunNode {
    fn name(&self) -> &str {
        "IcebergRewriteDataFilesRun"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }
    fn schema(&self) -> &DFSchemaRef {
        self.input.schema()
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
        })
    }
}

pub(super) async fn plan_rewrite_data_files(
    session: &dyn Session,
    info: SourceInfo,
    call: &LakeProcedureCall,
) -> Result<(LogicalPlan, RewriteDataFilesPlan)> {
    validate_arguments(call)?;
    let SourceInfo {
        paths,
        lakehouse_table,
        options,
        ..
    } = info.clone();
    let [path] = paths.as_slice() else {
        return plan_err!(
            "Iceberg table requires exactly one path, got {}",
            paths.len()
        );
    };
    let (table, _) = load_iceberg_read_table(session, info, IcebergReadPurpose::DataScan).await?;
    let metadata = table.metadata();
    let current_schema = metadata.current_schema().ok_or_else(|| {
        datafusion_common::DataFusionError::Plan(
            "Iceberg table metadata is missing the current schema".to_string(),
        )
    })?;
    let current_snapshot = metadata.current_snapshot();
    let expected_snapshot_id = current_snapshot.map(Snapshot::snapshot_id);
    let rewrite_options = rewrite_options(call, &metadata.properties)?;
    let delete_index = if let Some(snapshot) = current_snapshot {
        let manifests = crate::io::load_manifest_list_with_version(
            table.store_context(),
            snapshot.manifest_list(),
            metadata.format_version,
        )
        .await?;
        crate::io::load_delete_file_index(
            &metadata.partition_specs,
            metadata.format_version,
            table.store_context(),
            &manifests,
        )
        .await?
    } else {
        Default::default()
    };
    let name_mapping = metadata
        .properties
        .get(crate::spec::name_mapping::DEFAULT_SCHEMA_NAME_MAPPING)
        .map(|mapping| serde_json::from_str(mapping))
        .transpose()
        .map_err(|error| {
            datafusion_common::plan_datafusion_err!("Invalid Iceberg name mapping: {error}")
        })?;
    let preserve_lineage = metadata.format_version == FormatVersion::V3;
    let live_files = collect_live_entries(
        table.store_context(),
        metadata,
        session.config().target_partitions(),
        |entry| {
            if entry.data_file.content != DataContentType::Data {
                return Ok(None);
            }
            let sequence = entry.sequence_number.ok_or_else(|| {
                datafusion_common::plan_datafusion_err!("Missing Iceberg data sequence number")
            })?;
            let deletes = delete_index.for_data_file(&entry.data_file, sequence);
            let read_schema = crate::equality_schema::equality_read_schema(
                current_schema,
                &metadata.schemas,
                deletes
                    .equality
                    .iter()
                    .flat_map(|delete| delete.data_file.equality_ids.iter().copied()),
            )?;
            let defaults = IdentityPartitionDefaults::from_file(
                &entry.data_file,
                &metadata.partition_specs,
                &read_schema,
            )?;
            let scan_context = if preserve_lineage || !deletes.is_empty() {
                let mut arrow_schema = iceberg_schema_to_arrow(&read_schema)?;
                if let Some(mapping) = &name_mapping {
                    arrow_schema = apply_name_mapping(&arrow_schema, mapping)?;
                }
                if preserve_lineage {
                    arrow_schema = crate::row_lineage::append_lineage_fields(&arrow_schema)?;
                }
                Some(
                    serde_json::to_string(&RewriteScanContext {
                        read_schema: arrow_schema,
                        iceberg_schema: read_schema,
                        positional_deletes: deletes
                            .positional
                            .iter()
                            .map(|delete| PositionDeleteFile::try_from(&delete.data_file))
                            .collect::<Result<_>>()?,
                        equality_deletes: deletes
                            .equality
                            .iter()
                            .map(|delete| EqualityDeleteFile::try_from(&delete.data_file))
                            .collect::<Result<_>>()?,
                        first_row_id: entry.data_file.first_row_id,
                        data_sequence_number: sequence,
                        preserve_lineage,
                        emit_merge_metadata: true,
                    })
                    .map_err(|error| {
                        datafusion_common::DataFusionError::External(Box::new(error))
                    })?,
                )
            } else {
                None
            };
            // A partition-wide delete file can include records for other data files.
            let deleted_records = deletes
                .positional
                .iter()
                .filter(|delete| {
                    crate::spec::delete_index::referenced_path(&delete.data_file).is_some()
                })
                .map(|delete| delete.data_file.record_count)
                .fold(0u64, u64::saturating_add);
            let mut file = RewriteFile::from(entry.data_file);
            // Iceberg's default delete-ratio-threshold is 0.3, inclusive.
            file.high_delete_ratio =
                file.record_count > 0 && (deleted_records as f64 / file.record_count as f64) >= 0.3;
            file.identity_partition_defaults = defaults;
            file.rewrite_scan_context = scan_context;
            Ok(Some(file))
        },
    )
    .await?;

    let mut groups = select_file_groups(&live_files, &rewrite_options)?;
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
    let plan = RewriteDataFilesPlan {
        expected_snapshot_id,
        // V3 upgraded files have null lineage. Use the new commit's data/file sequence so
        // readers inheriting either sequence agree. Native V3 lineage is materialized.
        // Strict snapshot CAS (no rebase) makes advancing this sequence safe for deletes.
        starting_sequence_number: (!preserve_lineage)
            .then(|| current_snapshot.map_or(0, Snapshot::sequence_number)),
        removed_data_file_paths: selected_data_file_paths.clone(),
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
    let assignments = balance_by_size(
        (0..groups.len()).collect(),
        rewrite_options.max_concurrent_file_groups,
        |index| groups[*index].iter().map(|file| file.size).sum(),
    );
    let mut arrow_schema = iceberg_schema_to_arrow(current_schema)?;
    if let Some(mapping) = &name_mapping {
        arrow_schema = apply_name_mapping(&arrow_schema, mapping)?;
    }
    if preserve_lineage {
        arrow_schema = crate::row_lineage::append_lineage_fields(&arrow_schema)?;
    }
    let scan_schema = Arc::new(DFSchema::try_from(arrow_schema)?);
    let scan = LogicalPlan::Extension(Extension {
        node: Arc::new(RewriteDataFilesScanNode::new(
            table.table_url().to_string(),
            groups,
            scan_schema,
        )),
    });
    let partition_by = IcebergLakeSource::partition_columns_from_metadata(&table)?;
    let writer = LogicalPlan::Extension(Extension {
        node: Arc::new(IcebergWriteNode::new(
            Arc::new(scan),
            IcebergWriteNodeOptions {
                output: sail_common_datafusion::command::CommandOutput::Count,
                path: path.clone(),
                mode: SinkMode::Append,
                partition_by,
                bucket_by: None,
                sort_order: vec![],
                options,
                lakehouse_table,
                planned_metadata_location: Some(table.metadata_location().to_string()),
                defer_commit: true,
                target_file_size: Some(rewrite_options.target_file_size),
                preserve_input_partitions: true,
                rewrite_lineage: preserve_lineage,
            },
        )?),
    });
    let runner = LogicalPlan::Extension(Extension {
        node: Arc::new(RewriteDataFilesRunNode {
            input: writer,
            assignments,
        }),
    });
    Ok((runner, plan))
}

fn validate_arguments(call: &LakeProcedureCall) -> Result<()> {
    let invocation = &call.invocation;
    if optional_string(invocation, "strategy")?
        .is_some_and(|strategy| !strategy.eq_ignore_ascii_case("binpack"))
    {
        return not_impl_err!("rewrite_data_files currently supports only the binpack strategy");
    }
    if optional_string(invocation, "sort_order")?.is_some() {
        return not_impl_err!(
            "rewrite_data_files sort_order is supported only by the sort strategy"
        );
    }
    if optional_string(invocation, "where")?.is_some() {
        return not_impl_err!("rewrite_data_files where predicates are not implemented yet");
    }
    if optional_string(invocation, "branch")?
        .is_some_and(|branch| branch != crate::spec::snapshots::MAIN_BRANCH)
    {
        return not_impl_err!("rewrite_data_files currently supports only the main branch");
    }
    Ok(())
}

struct RewriteOptions {
    rewrite_all: bool,
    target_file_size: u64,
    min_file_size: u64,
    max_file_size: u64,
    min_input_files: usize,
    max_file_group_size: u64,
    max_concurrent_file_groups: usize,
}

/// Only retain fields needed for grouping; manifest column metrics stay out of the driver plan.
struct RewriteFile {
    high_delete_ratio: bool,
    content: DataContentType,
    file_path: String,
    file_format: DataFileFormat,
    partition: Vec<Option<Literal>>,
    record_count: u64,
    file_size_in_bytes: u64,
    partition_spec_id: i32,
    identity_partition_defaults: IdentityPartitionDefaults,
    rewrite_scan_context: Option<String>,
}

impl From<DataFile> for RewriteFile {
    fn from(file: DataFile) -> Self {
        Self {
            high_delete_ratio: false,
            content: file.content,
            file_path: file.file_path,
            file_format: file.file_format,
            partition: file.partition,
            record_count: file.record_count,
            file_size_in_bytes: file.file_size_in_bytes,
            partition_spec_id: file.partition_spec_id,
            identity_partition_defaults: Default::default(),
            rewrite_scan_context: None,
        }
    }
}

fn rewrite_options(
    call: &LakeProcedureCall,
    table_properties: &std::collections::HashMap<String, String>,
) -> Result<RewriteOptions> {
    let provided = optional_string_map(&call.invocation, "options")?.unwrap_or_default();
    let mut options = BTreeMap::new();
    for (key, value) in provided {
        let normalized = key.to_ascii_lowercase();
        if options.insert(normalized.clone(), value).is_some() {
            return plan_err!("Duplicate rewrite_data_files option '{normalized}'");
        }
    }
    const SUPPORTED: &[&str] = &[
        "rewrite-all",
        "target-file-size-bytes",
        "min-file-size-bytes",
        "max-file-size-bytes",
        "min-input-files",
        "max-file-group-size-bytes",
        "max-concurrent-file-group-rewrites",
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
    let max_concurrent_file_groups = option_u64(&options, "max-concurrent-file-group-rewrites")?
        .map(usize::try_from)
        .transpose()
        .map_err(|error| {
            datafusion_common::plan_datafusion_err!("Invalid rewrite concurrency: {error}")
        })?
        .unwrap_or(DEFAULT_MAX_CONCURRENT_FILE_GROUPS);
    if max_file_group_size == 0 || max_concurrent_file_groups == 0 {
        return plan_err!(
            "rewrite_data_files max-file-group-size-bytes and max-concurrent-file-group-rewrites must be positive"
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
    Ok(RewriteOptions {
        rewrite_all,
        target_file_size,
        min_file_size,
        max_file_size,
        min_input_files,
        max_file_group_size,
        max_concurrent_file_groups,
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
                || file.file_size_in_bytes < options.min_file_size
                || file.file_size_in_bytes > options.max_file_size
        })
        .collect::<Vec<_>>();
    let delete_candidates: HashSet<_> = candidates
        .iter()
        .filter(|file| file.high_delete_ratio)
        .map(|file| file.file_path.as_str())
        .collect();
    let unsupported_files = candidates
        .iter()
        .filter(|file| file.file_format != DataFileFormat::Parquet)
        .map(|file| file.file_path.as_str())
        .collect::<HashSet<_>>();
    let groups = rewrite_groups(&candidates, options.max_file_group_size)?;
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
        let high_delete_ratio = group
            .iter()
            .any(|file| delete_candidates.contains(file.path.as_str()));
        if !group.is_empty()
            && (options.rewrite_all
                || enough_input_files
                || enough_content
                || oversized_content
                || high_delete_ratio)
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
    Ok(selected)
}

fn rewrite_groups(
    files: &[&RewriteFile],
    max_group_size: u64,
) -> Result<Vec<Vec<IcebergFileTask>>> {
    if max_group_size == 0 {
        return plan_err!("Iceberg rewrite group size must be positive");
    }
    let mut partitions = HashMap::new();
    for file in files {
        partitions
            .entry((file.partition_spec_id, file.partition.clone()))
            .or_insert_with(Vec::new)
            .push(IcebergFileTask {
                path: file.file_path.clone(),
                size: file.file_size_in_bytes,
                records: file.record_count,
                spec_id: file.partition_spec_id,
                identity_partition_defaults: file.identity_partition_defaults.clone(),
                rewrite_scan_context: file.rewrite_scan_context.clone(),
                prune_meta: None,
            });
    }
    let mut groups: Vec<Vec<IcebergFileTask>> = Vec::new();
    for mut files in partitions.into_values() {
        files.sort_by(|left, right| right.size.cmp(&left.size).then(left.path.cmp(&right.path)));
        let mut capacity = BTreeSet::new();
        for file in files {
            if let Some((remaining, index)) = capacity.range((file.size, 0)..).next().copied() {
                capacity.remove(&(remaining, index));
                capacity.insert((remaining - file.size, index));
                groups[index].push(file);
            } else {
                // A file is indivisible until scans carry row-group ranges.
                if file.size < max_group_size {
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

    fn data_file(path: &str, size: u64, partition: i32) -> RewriteFile {
        RewriteFile {
            high_delete_ratio: false,
            content: DataContentType::Data,
            file_path: path.to_string(),
            file_format: DataFileFormat::Parquet,
            partition: vec![Some(Literal::Primitive(PrimitiveLiteral::Int(partition)))],
            record_count: 1,
            file_size_in_bytes: size,
            partition_spec_id: 0,
            identity_partition_defaults: Default::default(),
            rewrite_scan_context: None,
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
        let options = RewriteOptions {
            rewrite_all: false,
            target_file_size: 100,
            min_file_size: 75,
            max_file_size: 180,
            min_input_files: 2,
            max_file_group_size: DEFAULT_MAX_FILE_GROUP_SIZE,
            max_concurrent_file_groups: DEFAULT_MAX_CONCURRENT_FILE_GROUPS,
        };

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

    // [CREDIT]: https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/test/java/org/apache/iceberg/actions/TestBinPackRewriteFilePlanner.java#L371-L453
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
                rewrite_all: false,
                max_file_group_size: DEFAULT_MAX_FILE_GROUP_SIZE,
                max_concurrent_file_groups: DEFAULT_MAX_CONCURRENT_FILE_GROUPS,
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

    #[test]
    fn rewrite_groups_scale_and_keep_partitions_separate() -> Result<()> {
        let files = (0..20)
            .map(|index| data_file(&format!("file-{index:02}"), 60, index % 2))
            .collect::<Vec<_>>();
        let selected = files.iter().collect::<Vec<_>>();
        let groups = rewrite_groups(&selected, 100)?;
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
                        .map(|file| file.partition.clone())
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
        let groups = rewrite_groups(&selected, 100)?;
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
        assert_eq!(rewrite_groups(&[], 100)?, vec![vec![]]);
        assert!(rewrite_groups(&selected, 0).is_err());
        Ok(())
    }
}
