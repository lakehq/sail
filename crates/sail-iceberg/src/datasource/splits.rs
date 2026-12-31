// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::ops::Range;

use datafusion::catalog::Session;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig};
use datafusion::physical_plan::Partitioning;
use datafusion_common::{Result, plan_err};
use datafusion_datasource::PartitionedFile;
use sail_common_datafusion::datasource::OptionLayer;
use sail_common_datafusion::scan::ParquetScanMetadata;
use sail_common_datafusion::session::config::SessionConfigService;

use crate::options::r#gen::IcebergReadOptions;

/// Manifest offsets are planning-only. Check them against the Parquet footer
/// before treating each row group as a separately weighted scan task.
#[derive(Debug)]
pub(super) struct SplitOffsets(pub Vec<i64>);

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct SplitOptions {
    size: Option<u64>,
    target: Option<u64>,
    metadata_target: Option<u64>,
    lookback: Option<usize>,
    open_cost: Option<u64>,
    adaptive: Option<bool>,
}

impl SplitOptions {
    pub(crate) fn new(
        options: &IcebergReadOptions,
        properties: &HashMap<String, String>,
    ) -> Result<Self> {
        let items = properties
            .iter()
            .filter(|(k, _)| k.starts_with("read.split."))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let table =
            IcebergReadOptions::resolve_option_layers(vec![OptionLayer::TablePropertyList {
                items,
            }])?;
        Ok(Self {
            size: options.split_size,
            target: table.split_target_size.or(options.split_target_size),
            metadata_target: table
                .metadata_split_target_size
                .or(options.metadata_split_target_size),
            lookback: options
                .lookback
                .or(table.split_lookback)
                .or(options.split_lookback),
            open_cost: options
                .file_open_cost
                .or(table.split_open_file_cost)
                .or(options.split_open_file_cost),
            adaptive: table.adaptive_split_size.or(options.adaptive_split_size),
        })
    }

    pub(crate) fn plan(self, session: &dyn Session, metadata: bool) -> Result<Option<SplitPlan>> {
        let mut size = self.size;
        let mut adaptive = self.adaptive;
        let mut parallelism = None;
        if let Some(service) = session.config().get_extension::<SessionConfigService>() {
            const SIZE: &str = "spark.sql.iceberg.read.split-size";
            const ADAPTIVE: &str = "spark.sql.iceberg.read.adaptive-split-size.enabled";
            const PARALLELISM: &str = "spark.sql.iceberg.read.adaptive-split-size.parallelism";
            let values = service.get_options(&[
                SIZE,
                "spark.sql.iceberg.read.splitSize",
                ADAPTIVE,
                "spark.sql.iceberg.read.adaptiveSplitSize.enabled",
                PARALLELISM,
                "spark.sql.iceberg.read.adaptiveSplitSize.parallelism",
            ])?;
            if size.is_none()
                && let Some(value) = values[0].as_ref().or(values[1].as_ref())
            {
                size = Some(crate::options::parsers::parse_u64(SIZE, value)?);
            }
            if let Some(value) = values[2].as_ref().or(values[3].as_ref()) {
                adaptive = Some(crate::options::parsers::parse_bool(ADAPTIVE, value)?);
            }
            if let Some(value) = values[4].as_ref().or(values[5].as_ref())
                && size.is_none()
                && adaptive.unwrap_or(true)
            {
                parallelism = Some(crate::options::parsers::parse_usize(PARALLELISM, value)?);
            }
        }
        let target = if metadata {
            self.metadata_target
        } else {
            self.target
        };
        // Leave unconfigured scans to Sail's normal file and row-group optimizer.
        if size.is_none()
            && target.is_none()
            && self.lookback.is_none()
            && self.open_cost.is_none()
            && adaptive.is_none()
            && parallelism.is_none()
        {
            return Ok(None);
        }
        let target = size
            .or(target)
            .unwrap_or(if metadata { 32 } else { 128 } * 1024 * 1024);
        let lookback = self.lookback.unwrap_or(10);
        let open_cost = self.open_cost.unwrap_or(4 * 1024 * 1024);
        if target == 0 || target > i64::MAX as u64 {
            return plan_err!("Iceberg split size must be a positive signed 64-bit integer");
        }
        if lookback == 0 || lookback > i32::MAX as usize {
            return plan_err!(
                "Iceberg split planning lookback must be a positive signed 32-bit integer"
            );
        }
        if open_cost > i64::MAX as u64 {
            return plan_err!("Iceberg split open file cost must fit in a signed 64-bit integer");
        }
        let parallelism = parallelism.unwrap_or_else(|| session.config().target_partitions());
        if parallelism == 0 || parallelism > i32::MAX as usize {
            return plan_err!("Iceberg split parallelism must be positive");
        }
        Ok(Some(SplitPlan {
            target,
            lookback,
            open_cost,
            parallelism: if size.is_none() && adaptive.unwrap_or(true) {
                parallelism as u64
            } else {
                1
            },
        }))
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct SplitPlan {
    target: u64,
    lookback: usize,
    open_cost: u64,
    parallelism: u64,
}

impl SplitPlan {
    fn adjusted(mut self, bytes: u64) -> Self {
        if bytes.div_ceil(self.target) < self.parallelism {
            self.target = (bytes / self.parallelism).max(self.target.min(16 * 1024 * 1024));
        }
        self
    }

    /// First fit with bounded lookback. Retire the heaviest group when the window fills.
    fn pack<T>(self, items: impl IntoIterator<Item = T>, size: impl Fn(&T) -> u64) -> Vec<Vec<T>> {
        let mut open: Vec<(u64, Vec<T>)> = Vec::new();
        let mut groups = Vec::new();
        for item in items {
            let weight = size(&item).max(self.open_cost);
            if let Some((total, group)) = open
                .iter_mut()
                .find(|(n, _)| n.saturating_add(weight) <= self.target)
            {
                *total += weight;
                group.push(item);
            } else {
                open.push((weight, vec![item]));
                if open.len() > self.lookback
                    && let Some((i, _)) = open
                        .iter()
                        .enumerate()
                        .max_by_key(|(i, (w, _))| (*w, std::cmp::Reverse(*i)))
                {
                    groups.push(open.remove(i).1);
                }
            }
        }
        groups.extend(open.into_iter().map(|(_, group)| group));
        if groups.is_empty() {
            groups.push(Vec::new());
        }
        groups
    }

    pub(crate) fn manifests(
        self,
        manifests: Vec<crate::spec::ManifestFile>,
    ) -> Vec<Vec<crate::spec::ManifestFile>> {
        let size = |m: &crate::spec::ManifestFile| m.manifest_length.max(0) as u64;
        let bytes = manifests.iter().map(size).fold(0, u64::saturating_add);
        self.adjusted(bytes).pack(manifests, size)
    }

    pub(super) fn apply(self, config: &mut FileScanConfig) {
        let groups = std::mem::take(&mut config.file_groups);
        let bytes = groups
            .iter()
            .flat_map(FileGroup::iter)
            .map(PartitionedFile::effective_size)
            .fold(0, u64::saturating_add);
        let plan = self.adjusted(bytes);
        let files = groups
            .into_iter()
            .flat_map(FileGroup::into_inner)
            .collect::<Vec<_>>();
        config.file_groups = plan.file_groups(&files);
        // Preserve these ranges through DataFusion repartitioning and Sail's row-group optimizer.
        config.output_partitioning =
            Some(Partitioning::UnknownPartitioning(config.file_groups.len()));
    }

    fn file_groups(self, files: &[PartitionedFile]) -> Vec<FileGroup> {
        let pieces = files.iter().enumerate().flat_map(|(index, file)| {
            self.ranges(file)
                .into_iter()
                .map(move |range| (index, range))
        });
        self.pack(pieces, |(_, range)| range.end - range.start)
            .into_iter()
            .map(|pieces| {
                // Charge open cost per split first. Adjacent splits in the same
                // task can share a reader without changing task assignment.
                let mut merged: Vec<(usize, Range<u64>)> = Vec::new();
                for (index, range) in pieces {
                    if let Some((last, previous)) = merged.last_mut()
                        && *last == index
                        && previous.end == range.start
                    {
                        previous.end = range.end;
                    } else {
                        merged.push((index, range));
                    }
                }
                let group = merged
                    .into_iter()
                    .map(|(index, range)| {
                        let mut file = files[index].clone();
                        if (range.start, range.end) != file.range() {
                            // Whole-file row counts must not be summed once per range.
                            file.statistics = None;
                            file = file.with_range(range.start as i64, range.end as i64);
                        }
                        file
                    })
                    .collect::<Vec<_>>();
                FileGroup::from(group)
            })
            .collect()
    }

    fn ranges(self, file: &PartitionedFile) -> Vec<Range<u64>> {
        let whole = || {
            let (start, end) = file.range();
            std::iter::once(start..end).collect()
        };
        let Some(metadata) = file.extensions.get::<ParquetScanMetadata>() else {
            return whole();
        };
        let groups = &metadata.row_groups;
        let Ok(end) = i64::try_from(file.object_meta.size) else {
            return whole();
        };
        if file.range.is_some()
            || groups.len() < 2
            || groups[0].offset < 0
            || groups.last().is_some_and(|g| g.offset >= end)
            || groups.windows(2).any(|p| p[0].offset >= p[1].offset)
        {
            return whole();
        }
        if let Some(offsets) = file.extensions.get::<SplitOffsets>()
            && offsets
                .0
                .iter()
                .copied()
                .eq(groups.iter().map(|g| g.offset))
        {
            return groups
                .iter()
                .enumerate()
                .map(|(i, group)| {
                    let next = groups.get(i + 1).map_or(end, |g| g.offset);
                    group.offset as u64..next as u64
                })
                .collect();
        }
        // Without reliable manifest offsets, respect the target while keeping
        // range boundaries aligned with the actual first page of a row group.
        let mut ranges = Vec::new();
        let mut start = 0;
        for (i, group) in groups.iter().enumerate().skip(1) {
            let next = groups.get(i + 1).map_or(end, |g| g.offset);
            if (next - start) as u64 > self.target {
                ranges.push(start as u64..group.offset as u64);
                start = group.offset;
            }
        }
        ranges.push(start as u64..end as u64);
        ranges
    }
}

#[cfg(test)]
mod tests {
    use sail_common_datafusion::scan::ParquetRowGroup;

    use super::*;

    const MIB: u64 = 1024 * 1024;
    const PLAN: SplitPlan = SplitPlan {
        target: 128 * MIB,
        lookback: 10,
        open_cost: 4 * MIB,
        parallelism: 4,
    };

    #[test]
    fn adaptive_target_only_shrinks_for_idle_slots() {
        assert_eq!(PLAN.adjusted(1).target, 16 * MIB);
        assert_eq!(PLAN.adjusted(128 * MIB).target, 32 * MIB);
        assert_eq!(PLAN.adjusted(385 * MIB).target, 128 * MIB);
        assert_eq!(SplitPlan { target: 10, ..PLAN }.adjusted(1).target, 10);
    }

    #[test]
    fn bounded_lookback_and_file_open_cost_control_packing() {
        let plan = SplitPlan {
            target: 10,
            open_cost: 0,
            lookback: 1,
            ..PLAN
        };
        let files = [7, 6, 3, 4];
        assert_eq!(plan.pack(files, |n| *n), vec![vec![7], vec![6, 3], vec![4]]);
        let plan = SplitPlan {
            lookback: 2,
            ..plan
        };
        assert_eq!(plan.pack(files, |n| *n), vec![vec![7, 3], vec![6, 4]]);
        let plan = SplitPlan {
            open_cost: 6,
            ..plan
        };
        assert_eq!(plan.pack([1, 1, 1], |n| *n).len(), 3);
    }

    #[test]
    fn ranges_use_whole_row_groups_and_reject_corrupt_offsets() {
        let plan = SplitPlan { target: 64, ..PLAN };
        let make_file = |offsets: &[i64]| {
            let mut file = PartitionedFile::new("a.parquet", 140);
            file.extensions.insert(ParquetScanMetadata {
                row_groups: offsets
                    .iter()
                    .map(|&offset| ParquetRowGroup {
                        offset,
                        compressed_size: 30,
                        num_rows: 10,
                    })
                    .collect(),
            });
            file
        };
        let mut file = make_file(&[4, 30, 60, 90]);
        assert_eq!(plan.ranges(&file), vec![0..60, 60..90, 90..140]);
        for offsets in [&[4, 4], &[7, 2], &[4, 140]] {
            let parts = plan.ranges(&make_file(offsets));
            assert_eq!(parts.len(), 1);
            assert_eq!(parts[0], 0..140);
        }
        file.extensions.insert(SplitOffsets(vec![4, 30, 60, 90]));
        let plan = SplitPlan {
            target: 256,
            open_cost: 256,
            ..plan
        };
        let files = [file];
        assert_eq!(plan.file_groups(&files).len(), 4);
        let plan = SplitPlan {
            open_cost: 128,
            ..plan
        };
        let groups = plan.file_groups(&files);
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].files().len(), 1);
        assert_eq!(groups[0].files()[0].range(), (4, 60));
        assert_eq!(groups[1].files()[0].range(), (60, 140));
    }
}
