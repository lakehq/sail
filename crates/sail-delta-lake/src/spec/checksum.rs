// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/delta-io/delta/blob/7d2762ec74bf7571e43123316722b343a70cb2fd/PROTOCOL.md

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};

use crate::spec::actions::DomainMetadata;
use crate::spec::{Add, Metadata, Protocol, TableFeature, Transaction};

const KB: i64 = 1024;
const MB: i64 = 1024 * 1024;
const GB: i64 = 1024 * 1024 * 1024;

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/b4199811353b4205e5ab1c6b095d086601bd74e8/spark/src/main/scala/org/apache/spark/sql/delta/stats/FileSizeHistogramUtils.scala#L33-L56
/// Default file size histogram bin boundaries matching Delta-Spark's `FileSizeHistogramUtils.DEFAULT_BINS`.
pub const DEFAULT_FILE_SIZE_HISTOGRAM_BOUNDARIES: [i64; 95] = [
    0,
    // Power of 2 till 4 MB
    8 * KB,
    16 * KB,
    32 * KB,
    64 * KB,
    128 * KB,
    256 * KB,
    512 * KB,
    MB,
    2 * MB,
    4 * MB,
    // 4 MB jumps till 40 MB
    8 * MB,
    12 * MB,
    16 * MB,
    20 * MB,
    24 * MB,
    28 * MB,
    32 * MB,
    36 * MB,
    40 * MB,
    // 8 MB jumps till 120 MB
    48 * MB,
    56 * MB,
    64 * MB,
    72 * MB,
    80 * MB,
    88 * MB,
    96 * MB,
    104 * MB,
    112 * MB,
    120 * MB,
    // 4 MB jumps till 144 MB (more detail around the 128 MB mark)
    124 * MB,
    128 * MB,
    132 * MB,
    136 * MB,
    140 * MB,
    144 * MB,
    // 16 MB jumps till 576 MB (reasonable detail until past the 512 MB mark)
    160 * MB,
    176 * MB,
    192 * MB,
    208 * MB,
    224 * MB,
    240 * MB,
    256 * MB,
    272 * MB,
    288 * MB,
    304 * MB,
    320 * MB,
    336 * MB,
    352 * MB,
    368 * MB,
    384 * MB,
    400 * MB,
    416 * MB,
    432 * MB,
    448 * MB,
    464 * MB,
    480 * MB,
    496 * MB,
    512 * MB,
    528 * MB,
    544 * MB,
    560 * MB,
    576 * MB,
    // 64 MB jumps till 1408 MB (detail around the 1024 MB mark, allowing for overshoot)
    640 * MB,
    704 * MB,
    768 * MB,
    832 * MB,
    896 * MB,
    960 * MB,
    1024 * MB,
    1088 * MB,
    1152 * MB,
    1216 * MB,
    1280 * MB,
    1344 * MB,
    1408 * MB,
    // 128 MB jumps till 2 GB
    1536 * MB,
    1664 * MB,
    1792 * MB,
    1920 * MB,
    2048 * MB,
    // 256 MB jumps till 4 GB
    2304 * MB,
    2560 * MB,
    2816 * MB,
    3072 * MB,
    3328 * MB,
    3584 * MB,
    3840 * MB,
    4 * GB,
    // Power of 2 till 256 GB
    8 * GB,
    16 * GB,
    32 * GB,
    64 * GB,
    128 * GB,
    256 * GB,
];
// SPDX-SnippetEnd

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/b4199811353b4205e5ab1c6b095d086601bd74e8/spark/src/main/scala/org/apache/spark/sql/delta/stats/DeletedRecordCountsHistogramUtils.scala#L36-L58
/// Bucket boundaries for `DeletedRecordCountsHistogram` matching Delta-Spark.
pub const DELETED_RECORD_COUNTS_HISTOGRAM_BOUNDARIES: [i64; 11] = [
    0,
    1,
    10,
    100,
    1_000,
    10_000,
    100_000,
    1_000_000,
    10_000_000,
    i32::MAX as i64,
    i64::MAX,
];

pub const DELETED_RECORD_COUNTS_HISTOGRAM_BINS: usize =
    DELETED_RECORD_COUNTS_HISTOGRAM_BOUNDARIES.len() - 1;
// SPDX-SnippetEnd

/// Histogram tracking file counts and total bytes across sorted file size ranges.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileSizeHistogram {
    pub sorted_bin_boundaries: Vec<i64>,
    pub file_counts: Vec<i64>,
    pub total_bytes: Vec<i64>,
}

// Bin lower bounds are inclusive. The last bin extends through i64::MAX.
// Widen before multiplication so even a malformed count cannot wrap the bounds.
fn bin_total_bounds(lower_bounds: &[i64], index: usize, count: i64) -> (i128, i128) {
    let min = lower_bounds[index];
    let max = lower_bounds
        .get(index + 1)
        .map_or(i64::MAX, |next| next - 1);
    let count = i128::from(count);
    (count * i128::from(min), count * i128::from(max))
}

impl FileSizeHistogram {
    /// Creates an empty histogram initialized with the default Delta-Spark bin boundaries.
    pub fn empty_default() -> Self {
        let len = DEFAULT_FILE_SIZE_HISTOGRAM_BOUNDARIES.len();
        Self {
            sorted_bin_boundaries: DEFAULT_FILE_SIZE_HISTOGRAM_BOUNDARIES.to_vec(),
            file_counts: vec![0; len],
            total_bytes: vec![0; len],
        }
    }

    /// Computes a histogram from an iterator of file sizes.
    pub fn from_file_sizes(sizes: impl IntoIterator<Item = i64>) -> Option<Self> {
        let mut histogram = Self::empty_default();
        for size in sizes {
            histogram.insert(size)?;
        }
        Some(histogram)
    }

    /// Returns the bin index for `file_size`, or `None` if `file_size` does not belong to any bin.
    pub fn bin_index_for(file_size: i64, sorted_bin_boundaries: &[i64]) -> Option<usize> {
        if file_size < 0 || sorted_bin_boundaries.is_empty() {
            return None;
        }
        match sorted_bin_boundaries.binary_search(&file_size) {
            Ok(index) => Some(index),
            Err(insertion_point) => insertion_point.checked_sub(1),
        }
    }

    pub fn bin_index(&self, file_size: i64) -> Option<usize> {
        Self::bin_index_for(file_size, &self.sorted_bin_boundaries)
    }

    /// Inserts a file size into the matching bin. Returns `None` on invalid size or overflow.
    pub fn insert(&mut self, file_size: i64) -> Option<()> {
        let index = self.bin_index(file_size)?;
        self.file_counts[index] = self.file_counts[index].checked_add(1)?;
        self.total_bytes[index] = self.total_bytes[index].checked_add(file_size)?;
        Some(())
    }

    /// Removes a file size from the matching bin. Returns `None` on invalid size or overflow.
    /// Callers applying a batch of adds and removes should call [`Self::is_valid`] afterwards
    /// to reject negative bins.
    pub fn remove(&mut self, file_size: i64) -> Option<()> {
        let index = self.bin_index(file_size)?;
        self.file_counts[index] = self.file_counts[index].checked_sub(1)?;
        self.total_bytes[index] = self.total_bytes[index].checked_sub(file_size)?;
        Some(())
    }

    /// Checks bin shape, ordering, and whether the file sizes can yield each byte total.
    pub fn is_valid(&self) -> bool {
        if self.sorted_bin_boundaries.is_empty()
            || self.sorted_bin_boundaries[0] != 0
            || self.file_counts.len() != self.sorted_bin_boundaries.len()
            || self.total_bytes.len() != self.sorted_bin_boundaries.len()
        {
            return false;
        }
        if !self
            .sorted_bin_boundaries
            .windows(2)
            .all(|pair| pair[0] < pair[1])
        {
            return false;
        }
        self.file_counts
            .iter()
            .zip(&self.total_bytes)
            .enumerate()
            .all(|(index, (&count, &bytes))| {
                let (min, max) = bin_total_bounds(&self.sorted_bin_boundaries, index, count);
                count >= 0 && (min..=max).contains(&i128::from(bytes))
            })
    }

    /// Checks whether the histogram sums match the given file count and table byte size.
    pub fn matches_totals(&self, num_files: i64, table_size_bytes: i64) -> bool {
        let total_files = self
            .file_counts
            .iter()
            .try_fold(0i64, |acc, &count| acc.checked_add(count));
        let total_bytes = self
            .total_bytes
            .iter()
            .try_fold(0i64, |acc, &bytes| acc.checked_add(bytes));
        total_files == Some(num_files) && total_bytes == Some(table_size_bytes)
    }
}

/// Histogram tracking the distribution of deleted record counts across all live files.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeletedRecordCountsHistogram {
    pub deleted_record_counts: Vec<i64>,
}

impl DeletedRecordCountsHistogram {
    /// Creates an empty 10-bin histogram.
    pub fn empty() -> Self {
        Self {
            deleted_record_counts: vec![0; DELETED_RECORD_COUNTS_HISTOGRAM_BINS],
        }
    }

    /// Creates a histogram where all `num_files` files have zero deleted records.
    pub fn all_zero_deletions(num_files: i64) -> Option<Self> {
        if num_files < 0 {
            return None;
        }
        let mut histogram = Self::empty();
        histogram.deleted_record_counts[0] = num_files;
        Some(histogram)
    }

    /// Returns the histogram bin index for a deleted record count.
    pub fn bin_index(deleted_records: i64) -> Option<usize> {
        if deleted_records < 0 {
            return None;
        }
        if deleted_records == i64::MAX {
            return Some(DELETED_RECORD_COUNTS_HISTOGRAM_BINS - 1);
        }
        match DELETED_RECORD_COUNTS_HISTOGRAM_BOUNDARIES.binary_search(&deleted_records) {
            Ok(index) => Some(index),
            Err(insertion_point) => insertion_point.checked_sub(1),
        }
    }

    /// Inserts a file's deleted record count into the matching bin.
    pub fn insert(&mut self, deleted_records: i64) -> Option<()> {
        let index = Self::bin_index(deleted_records)?;
        if index >= self.deleted_record_counts.len() {
            return None;
        }
        self.deleted_record_counts[index] = self.deleted_record_counts[index].checked_add(1)?;
        Some(())
    }

    /// Removes a file's deleted record count from the matching bin.
    /// Callers applying a batch of adds and removes should call [`Self::is_valid`] afterwards
    /// to reject negative bins.
    pub fn remove(&mut self, deleted_records: i64) -> Option<()> {
        let index = Self::bin_index(deleted_records)?;
        if index >= self.deleted_record_counts.len() {
            return None;
        }
        self.deleted_record_counts[index] = self.deleted_record_counts[index].checked_sub(1)?;
        Some(())
    }

    /// Validates that the histogram has 10 non-negative bins.
    pub fn is_valid(&self) -> bool {
        self.deleted_record_counts.len() == DELETED_RECORD_COUNTS_HISTOGRAM_BINS
            && self.deleted_record_counts.iter().all(|&count| count >= 0)
    }

    /// Checks whether the sum of all bins equals `num_files`.
    pub fn matches_file_count(&self, num_files: i64) -> bool {
        self.deleted_record_counts
            .iter()
            .try_fold(0i64, |acc, &count| acc.checked_add(count))
            == Some(num_files)
    }
}

/// Returns true if the table protocol and format allow reading deletion vectors.
pub fn deletion_vectors_readable(protocol: &Protocol, metadata: &Metadata) -> bool {
    protocol.supports_reader_writer_feature(&TableFeature::DeletionVectors)
        && metadata.format().provider() == "parquet"
}

/// Returns true if deletion vectors are both readable and enabled for creation on the table.
pub fn deletion_vectors_writable(protocol: &Protocol, metadata: &Metadata) -> bool {
    deletion_vectors_readable(protocol, metadata)
        && metadata
            .configuration()
            .get("delta.enableDeletionVectors")
            .is_some_and(|v| v.eq_ignore_ascii_case("true"))
}

/// Aggregated deletion vector checksum metrics computed over a set of live [`Add`] actions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DeletionVectorChecksumStats {
    pub num_deleted_records: i64,
    pub num_deletion_vectors: i64,
    pub deleted_record_counts_histogram: DeletedRecordCountsHistogram,
}

impl DeletionVectorChecksumStats {
    pub(crate) fn from_adds<'a>(adds: impl IntoIterator<Item = &'a Add>) -> Option<Self> {
        let mut num_deleted_records: i64 = 0;
        let mut num_deletion_vectors: i64 = 0;
        let mut histogram = DeletedRecordCountsHistogram::empty();
        for add in adds {
            let (dv_count, dv_cardinality) = match &add.deletion_vector {
                Some(dv) => {
                    if dv.cardinality < 0 {
                        return None;
                    }
                    (1i64, dv.cardinality)
                }
                None => (0i64, 0i64),
            };
            num_deleted_records = num_deleted_records.checked_add(dv_cardinality)?;
            num_deletion_vectors = num_deletion_vectors.checked_add(dv_count)?;
            histogram.insert(dv_cardinality)?;
        }
        Some(Self {
            num_deleted_records,
            num_deletion_vectors,
            deleted_record_counts_histogram: histogram,
        })
    }
}

pub(crate) fn parse_checksum_domain_metadata(
    domains: Vec<DomainMetadata>,
) -> Option<HashMap<String, DomainMetadata>> {
    let mut map = HashMap::with_capacity(domains.len());
    for domain in domains {
        if domain.removed || map.insert(domain.domain.clone(), domain).is_some() {
            return None;
        }
    }
    Some(map)
}

pub(crate) fn format_checksum_domain_metadata<'a>(
    protocol: &Protocol,
    domains: impl IntoIterator<Item = &'a DomainMetadata>,
) -> Option<Vec<DomainMetadata>> {
    let mut domain_metadata: Vec<_> = domains
        .into_iter()
        .filter(|d| !d.removed)
        .cloned()
        .collect();
    domain_metadata.sort_by(|left, right| left.domain.cmp(&right.domain));
    (protocol.may_have_domain_metadata() || !domain_metadata.is_empty()).then_some(domain_metadata)
}

// Version checksum for a committed Delta log version.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VersionChecksum {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub txn_id: Option<String>,
    pub table_size_bytes: i64,
    pub num_files: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub num_deleted_records_opt: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub num_deletion_vectors_opt: Option<i64>,
    pub num_metadata: i64,
    pub num_protocol: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub in_commit_timestamp_opt: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub set_transactions: Option<Vec<Transaction>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub domain_metadata: Option<Vec<DomainMetadata>>,
    pub metadata: Metadata,
    pub protocol: Protocol,
    // Accept both protocol-compliant "fileSizeHistogram" and legacy Delta-Spark "histogramOpt".
    #[serde(alias = "histogramOpt", skip_serializing_if = "Option::is_none")]
    pub file_size_histogram: Option<FileSizeHistogram>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deleted_record_counts_histogram_opt: Option<DeletedRecordCountsHistogram>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub all_files: Option<Vec<Add>>,
}

impl VersionChecksum {
    /// Validates internal structural and arithmetic invariants of a version checksum.
    pub fn validate_invariants(&self) -> bool {
        if self.num_metadata != 1 || self.num_protocol != 1 {
            return false;
        }
        if self.num_files < 0
            || self.table_size_bytes < 0
            || (self.num_files == 0 && self.table_size_bytes != 0)
        {
            return false;
        }
        if let Some(histogram) = &self.file_size_histogram
            && (!histogram.is_valid()
                || !histogram.matches_totals(self.num_files, self.table_size_bytes))
        {
            return false;
        }
        if let Some(deleted_records) = self.num_deleted_records_opt
            && deleted_records < 0
        {
            return false;
        }
        if let Some(num_dvs) = self.num_deletion_vectors_opt {
            if num_dvs < 0 || num_dvs > self.num_files {
                return false;
            }
            if num_dvs == 0 && self.num_deleted_records_opt.is_some_and(|n| n != 0) {
                return false;
            }
        }
        if let Some(dv_histogram) = &self.deleted_record_counts_histogram_opt {
            if !dv_histogram.is_valid() || !dv_histogram.matches_file_count(self.num_files) {
                return false;
            }
            let counts = &dv_histogram.deleted_record_counts;
            let nonempty = self.num_files - counts[0];
            if self.num_deletion_vectors_opt.is_some_and(|n| n < nonempty) {
                return false;
            }
            if let Some(deleted_records) = self.num_deleted_records_opt {
                let bounds = &DELETED_RECORD_COUNTS_HISTOGRAM_BOUNDARIES
                    [..DELETED_RECORD_COUNTS_HISTOGRAM_BINS];
                let (mut min, mut max) = (0, 0);
                // The checked file count bounds the sum of the products by i64::MAX squared.
                for (index, &count) in counts.iter().enumerate() {
                    let (low, high) = bin_total_bounds(bounds, index, count);
                    min += low;
                    max += high;
                }
                if !(min..=max).contains(&i128::from(deleted_records)) {
                    return false;
                }
            }
        }
        if let Some(all_files) = &self.all_files {
            if i64::try_from(all_files.len()).ok() != Some(self.num_files) {
                return false;
            }
            // Reconciled active files have unique paths, even across DV changes.
            let mut paths = HashSet::with_capacity(all_files.len());
            let mut remaining = self.file_size_histogram.clone();
            let total_size = all_files.iter().try_fold(0i64, |acc, add| {
                if add.size < 0
                    || add.path.is_empty()
                    || !paths.insert(crate::spec::utils::path_comparison_key(&add.path))
                {
                    return None;
                }
                if let Some(histogram) = &mut remaining {
                    histogram.remove(add.size)?;
                }
                acc.checked_add(add.size)
            });
            // Totals match, so every bin must be empty after removing allFiles.
            if total_size != Some(self.table_size_bytes) || remaining.is_some_and(|h| !h.is_valid())
            {
                return false;
            }
            let Some(stats) = DeletionVectorChecksumStats::from_adds(all_files) else {
                return false;
            };
            if self
                .num_deletion_vectors_opt
                .is_some_and(|n| n != stats.num_deletion_vectors)
                || self
                    .num_deleted_records_opt
                    .is_some_and(|n| n != stats.num_deleted_records)
                || self
                    .deleted_record_counts_histogram_opt
                    .as_ref()
                    .is_some_and(|h| h != &stats.deleted_record_counts_histogram)
            {
                return false;
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::{
        DEFAULT_FILE_SIZE_HISTOGRAM_BOUNDARIES, DeletedRecordCountsHistogram, FileSizeHistogram,
        VersionChecksum,
    };
    use crate::spec::{
        DataType, DeltaResult, Metadata, Protocol, StructField, StructType, TableFeature,
    };

    fn test_metadata() -> DeltaResult<Metadata> {
        Metadata::try_new(
            Some("test".to_string()),
            Some("checksum".to_string()),
            StructType::try_new([StructField::not_null("id", DataType::LONG)])?,
            Vec::new(),
            123,
            HashMap::from([("delta.appendOnly".to_string(), "true".to_string())]),
        )
    }

    #[test]
    fn version_checksum_json_roundtrip() -> DeltaResult<()> {
        let mut file_size_histogram = FileSizeHistogram::empty_default();
        assert!(file_size_histogram.insert(10).is_some());
        assert!(file_size_histogram.insert(12).is_some());
        assert!(file_size_histogram.insert(20).is_some());
        let mut deleted_histogram = DeletedRecordCountsHistogram::empty();
        assert!(deleted_histogram.insert(0).is_some());
        assert!(deleted_histogram.insert(0).is_some());
        assert!(deleted_histogram.insert(5).is_some());

        let checksum = VersionChecksum {
            txn_id: Some("txn-123".to_string()),
            table_size_bytes: 42,
            num_files: 3,
            num_deleted_records_opt: Some(5),
            num_deletion_vectors_opt: Some(1),
            num_metadata: 1,
            num_protocol: 1,
            in_commit_timestamp_opt: Some(456),
            set_transactions: None,
            domain_metadata: None,
            metadata: test_metadata()?,
            protocol: Protocol::new(
                3,
                7,
                Some(vec![
                    TableFeature::ColumnMapping,
                    TableFeature::DeletionVectors,
                ]),
                Some(vec![
                    TableFeature::AppendOnly,
                    TableFeature::ColumnMapping,
                    TableFeature::DeletionVectors,
                ]),
            ),
            file_size_histogram: Some(file_size_histogram),
            deleted_record_counts_histogram_opt: Some(deleted_histogram),
            all_files: None,
        };

        assert!(checksum.validate_invariants());
        let json = serde_json::to_string(&checksum)?;
        assert!(json.contains("\"fileSizeHistogram\":"));
        assert!(json.contains("\"numDeletedRecordsOpt\":5"));
        assert!(json.contains("\"numDeletionVectorsOpt\":1"));
        assert!(json.contains("\"deletedRecordCountsHistogramOpt\":"));
        let decoded: VersionChecksum = serde_json::from_str(&json)?;
        assert_eq!(decoded, checksum);
        Ok(())
    }

    #[test]
    fn version_checksum_reads_legacy_histogram_opt_and_null_fields() -> DeltaResult<()> {
        let legacy_json = serde_json::json!({
            "txnId": "legacy-txn",
            "tableSizeBytes": 1000,
            "numFiles": 2,
            "numDeletedRecordsOpt": null,
            "numDeletionVectorsOpt": null,
            "numMetadata": 1,
            "numProtocol": 1,
            "inCommitTimestampOpt": null,
            "setTransactions": null,
            "domainMetadata": null,
            "metadata": test_metadata()?,
            "protocol": Protocol::new(1, 2, None, None),
            "histogramOpt": {
                "sortedBinBoundaries": [0, 1024, 10240],
                "fileCounts": [2, 0, 0],
                "totalBytes": [1000, 0, 0]
            },
            "deletedRecordCountsHistogramOpt": null,
            "allFiles": null
        })
        .to_string();

        let decoded: VersionChecksum = serde_json::from_str(&legacy_json)?;
        assert!(decoded.validate_invariants());
        assert_eq!(
            decoded.file_size_histogram,
            Some(FileSizeHistogram {
                sorted_bin_boundaries: vec![0, 1024, 10240],
                file_counts: vec![2, 0, 0],
                total_bytes: vec![1000, 0, 0],
            })
        );
        assert_eq!(decoded.num_deleted_records_opt, None);
        assert_eq!(decoded.num_deletion_vectors_opt, None);
        assert_eq!(decoded.deleted_record_counts_histogram_opt, None);
        Ok(())
    }

    #[test]
    fn file_size_histogram_bins_and_updates() {
        assert_eq!(DEFAULT_FILE_SIZE_HISTOGRAM_BOUNDARIES.len(), 95);
        assert_eq!(DEFAULT_FILE_SIZE_HISTOGRAM_BOUNDARIES[0], 0);
        assert_eq!(DEFAULT_FILE_SIZE_HISTOGRAM_BOUNDARIES[1], 8 * 1024);
        assert_eq!(
            DEFAULT_FILE_SIZE_HISTOGRAM_BOUNDARIES[94],
            256 * 1024 * 1024 * 1024
        );

        let mut hist = FileSizeHistogram::empty_default();
        assert!(hist.is_valid());
        assert_eq!(hist.bin_index(-1), None);
        assert_eq!(hist.bin_index(0), Some(0));
        assert_eq!(hist.bin_index(8 * 1024 - 1), Some(0));
        assert_eq!(hist.bin_index(8 * 1024), Some(1));
        assert_eq!(hist.bin_index(128 * 1024 * 1024), Some(31));
        assert_eq!(hist.bin_index(256 * 1024 * 1024 * 1024), Some(94));
        assert_eq!(hist.bin_index(i64::MAX), Some(94));

        assert!(hist.insert(0).is_some());
        assert!(hist.insert(8 * 1024).is_some());
        assert!(hist.insert(10_000).is_some());
        assert!(hist.is_valid());
        assert!(hist.matches_totals(3, 8 * 1024 + 10_000));
        assert_eq!(hist.file_counts[0], 1);
        assert_eq!(hist.total_bytes[0], 0);
        assert_eq!(hist.file_counts[1], 2);
        assert_eq!(hist.total_bytes[1], 8 * 1024 + 10_000);

        assert!(hist.remove(8 * 1024).is_some());
        assert!(hist.is_valid());
        assert!(hist.matches_totals(2, 10_000));

        assert!(hist.remove(10_000).is_some());
        assert!(hist.remove(10_000).is_some());
        assert!(!hist.is_valid());
    }

    #[test]
    fn deleted_record_counts_histogram_edges() {
        let mut hist = DeletedRecordCountsHistogram::empty();
        for value in [
            0i64,
            1,
            9,
            10,
            99,
            100,
            999,
            1_000,
            9_999,
            10_000,
            99_999,
            100_000,
            999_999,
            1_000_000,
            9_999_999,
            10_000_000,
            i32::MAX as i64 - 1,
            i32::MAX as i64,
            i64::MAX,
        ] {
            assert!(hist.insert(value).is_some(), "insert {value}");
        }
        assert_eq!(
            hist.deleted_record_counts,
            vec![1, 2, 2, 2, 2, 2, 2, 2, 2, 2]
        );
        assert!(hist.is_valid());
        assert!(hist.matches_file_count(19));
        assert_eq!(DeletedRecordCountsHistogram::bin_index(-1), None);
        assert!(hist.remove(1).is_some());
        assert_eq!(hist.deleted_record_counts[1], 1);
    }

    #[test]
    fn validate_invariants_rejects_inconsistent_checksums() -> DeltaResult<()> {
        let base = VersionChecksum {
            txn_id: None,
            table_size_bytes: 100,
            num_files: 1,
            num_deleted_records_opt: None,
            num_deletion_vectors_opt: None,
            num_metadata: 1,
            num_protocol: 1,
            in_commit_timestamp_opt: None,
            set_transactions: None,
            domain_metadata: None,
            metadata: test_metadata()?,
            protocol: Protocol::new(1, 2, None, None),
            file_size_histogram: FileSizeHistogram::from_file_sizes([100]),
            deleted_record_counts_histogram_opt: None,
            all_files: None,
        };
        assert!(base.validate_invariants());

        let mut bad_hist = base.clone();
        bad_hist.file_size_histogram = FileSizeHistogram::from_file_sizes([50]);
        assert!(!bad_hist.validate_invariants());

        let mut bad_dv_count = base.clone();
        bad_dv_count.num_deletion_vectors_opt = Some(2);
        assert!(!bad_dv_count.validate_invariants());

        let mut bad_dv_hist = base.clone();
        bad_dv_hist.deleted_record_counts_histogram_opt = Some(DeletedRecordCountsHistogram {
            deleted_record_counts: vec![0; 9],
        });
        assert!(!bad_dv_hist.validate_invariants());

        let mut bad_zero_dvs = base.clone();
        bad_zero_dvs.num_deletion_vectors_opt = Some(0);
        bad_zero_dvs.num_deleted_records_opt = Some(3);
        assert!(!bad_zero_dvs.validate_invariants());

        Ok(())
    }
}
