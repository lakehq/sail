// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/iceberg-rust/blob/dc349284a4204c1a56af47fb3177ace6f9e899a0/crates/iceberg/src/spec/manifest/entry.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/iceberg-rust/blob/dc349284a4204c1a56af47fb3177ace6f9e899a0/NOTICE

use serde::{Deserialize, Serialize};

use super::DataFile;

/// Status of a manifest entry.
#[derive(Debug, PartialEq, Eq, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum ManifestStatus {
    Added,
    Existing,
    Deleted,
}

/// A manifest entry represents a data file in a manifest.
#[derive(Debug, PartialEq, Eq, Clone, Serialize, Deserialize)]
pub struct ManifestEntry {
    pub status: ManifestStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sequence_number: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file_sequence_number: Option<i64>,
    pub data_file: DataFile,
    #[serde(skip)]
    pub(crate) metric_encoding: ManifestMetricEncoding,
}

impl ManifestEntry {
    pub fn new(
        status: ManifestStatus,
        snapshot_id: Option<i64>,
        sequence_number: Option<i64>,
        file_sequence_number: Option<i64>,
        data_file: DataFile,
    ) -> Self {
        Self {
            status,
            snapshot_id,
            sequence_number,
            file_sequence_number,
            data_file,
            metric_encoding: ManifestMetricEncoding::default(),
        }
    }
}

/// Metric encodings that cannot be reconstructed from the typed scan statistics.
#[derive(Debug, Default, PartialEq, Eq, Clone)]
pub(crate) struct ManifestMetricEncoding {
    pub empty_column_sizes: bool,
    pub empty_value_counts: bool,
    pub empty_null_value_counts: bool,
    pub empty_nan_value_counts: bool,
    pub lower_bounds: Option<EncodedBounds>,
    pub upper_bounds: Option<EncodedBounds>,
}

pub(crate) type EncodedBounds = Box<[(i32, Vec<u8>)]>;
