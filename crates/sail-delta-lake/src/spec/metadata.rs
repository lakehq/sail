// SPDX-License-Identifier: Apache-2.0
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-kernel-rs/blob/f105333a003232d7284f1a8f06cca3b6d6b232a9/LICENSE
// SPDX-FileCopyrightText: Copyright 2023-2024 The Delta Kernel Rust Authors
// SPDX-FileCopyrightText: Portions Copyright 2025-2026 LakeSail, Inc.
// SPDX-FileContributor: Ported and modified by LakeSail, Inc. in 2026

use std::collections::HashMap;

use datafusion::arrow::datatypes::Schema as ArrowSchema;
use serde::{Deserialize, Serialize};

use crate::spec::schema::StructType;
use crate::spec::{DeltaError as DeltaTableError, DeltaResult, IsolationLevel};

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta-kernel-rs/blob/f105333a003232d7284f1a8f06cca3b6d6b232a9/kernel/src/actions/mod.rs#L185-L223
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct Format {
    provider: String,
    options: HashMap<String, String>,
}

impl Format {
    pub(crate) fn default_parquet() -> Self {
        Self {
            provider: "parquet".to_string(),
            options: HashMap::new(),
        }
    }

    pub fn provider(&self) -> &str {
        &self.provider
    }
}
// SPDX-SnippetEnd

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta-kernel-rs/blob/f105333a003232d7284f1a8f06cca3b6d6b232a9/kernel/src/actions/mod.rs#L225-L372
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Metadata {
    id: String,
    name: Option<String>,
    description: Option<String>,
    format: Format,
    schema_string: String,
    partition_columns: Vec<String>,
    created_time: Option<i64>,
    configuration: HashMap<String, String>,
}
// SPDX-SnippetEnd

impl Metadata {
    // SPDX-SnippetBegin
    // SPDX-License-Identifier: Apache-2.0
    // SPDX-SnippetComment: Credit: https://github.com/delta-io/delta-kernel-rs/blob/f105333a003232d7284f1a8f06cca3b6d6b232a9/kernel/src/actions/mod.rs#L244-L285
    pub fn try_new(
        name: Option<String>,
        description: Option<String>,
        schema: StructType,
        partition_columns: Vec<String>,
        created_time: i64,
        configuration: HashMap<String, String>,
    ) -> DeltaResult<Self> {
        Ok(Self {
            id: uuid::Uuid::new_v4().to_string(),
            name,
            description,
            format: Format::default_parquet(),
            schema_string: serde_json::to_string(&schema)?,
            partition_columns,
            created_time: Some(created_time),
            configuration,
        })
    }
    // SPDX-SnippetEnd

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    pub fn description(&self) -> Option<&str> {
        self.description.as_deref()
    }

    pub fn created_time(&self) -> Option<i64> {
        self.created_time
    }

    pub fn format(&self) -> &Format {
        &self.format
    }

    pub fn configuration(&self) -> &HashMap<String, String> {
        &self.configuration
    }

    pub fn schema_string(&self) -> &str {
        &self.schema_string
    }

    /// Parse the schema string into a `StructType` (Delta JSON format).
    pub fn parse_schema(&self) -> DeltaResult<StructType> {
        Ok(serde_json::from_str(&self.schema_string)?)
    }

    /// Parse the schema string and convert to an Arrow `Schema`.
    pub fn parse_schema_arrow(&self) -> DeltaResult<ArrowSchema> {
        let struct_type: StructType = serde_json::from_str(&self.schema_string)?;
        ArrowSchema::try_from(&struct_type)
            .map_err(|e| DeltaTableError::generic(format!("Failed to convert schema: {e}")))
    }

    pub fn partition_columns(&self) -> &Vec<String> {
        &self.partition_columns
    }

    // Checkpoint versions belong to a log. Neither replacement definitions nor
    // snapshots from a different log or time can supply the current boundary.
    pub(crate) fn with_checkpoint_protection_from(mut self, current: Option<&Self>) -> Self {
        let key = crate::spec::properties::CHECKPOINT_PROTECTION_VERSION;
        if let Some(version) = current.and_then(|metadata| metadata.configuration.get(key)) {
            self.configuration.insert(key.to_owned(), version.clone());
        } else {
            self.configuration.remove(key);
        }
        self
    }

    pub(crate) fn for_clone(&self, target: Option<&Self>) -> Self {
        let mut configuration = self.configuration.clone();
        configuration.remove("delta.inCommitTimestampEnablementVersion");
        configuration.remove("delta.inCommitTimestampEnablementTimestamp");
        // Older Sail snapshots may contain aliases that Spark cannot use for writes.
        if let Some(value) = configuration.get_mut("delta.isolationLevel")
            && let Ok(level) = value.parse::<IsolationLevel>()
        {
            *value = level.as_ref().to_string();
        }
        Self {
            id: target.map_or_else(|| uuid::Uuid::new_v4().to_string(), |m| m.id.clone()),
            name: target.and_then(|m| m.name.clone()),
            description: target.and_then(|m| m.description.clone()),
            created_time: Some(chrono::Utc::now().timestamp_millis()),
            configuration,
            ..self.clone()
        }
        .with_checkpoint_protection_from(target)
    }

    pub fn with_table_id(self, table_id: String) -> Metadata {
        Metadata {
            id: table_id,
            ..self
        }
    }

    pub fn with_name(self, name: String) -> Metadata {
        Metadata {
            name: Some(name),
            ..self
        }
    }

    pub fn with_description(self, description: Option<String>) -> Metadata {
        Metadata {
            description,
            ..self
        }
    }

    pub fn with_schema(self, schema: &StructType) -> DeltaResult<Metadata> {
        Ok(Metadata {
            schema_string: serde_json::to_string(schema)?,
            ..self
        })
    }

    pub fn with_partition_columns(self, partition_columns: Vec<String>) -> Metadata {
        Metadata {
            partition_columns,
            ..self
        }
    }

    pub fn add_config_key(self, key: String, value: String) -> Metadata {
        let mut configuration = self.configuration;
        configuration.insert(key, value);
        Metadata {
            configuration,
            ..self
        }
    }

    pub fn with_configuration(self, configuration: HashMap<String, String>) -> Metadata {
        Metadata {
            configuration,
            ..self
        }
    }

    pub fn remove_config_key(self, key: &str) -> Metadata {
        let mut configuration = self.configuration;
        configuration.remove(key);
        Metadata {
            configuration,
            ..self
        }
    }
}
