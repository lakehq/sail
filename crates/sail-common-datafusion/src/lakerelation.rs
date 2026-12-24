// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::Result;
use datafusion::logical_expr::TableSource;

use crate::datasource::SourceInfo;

/// Storage access needed to materialize a lake relation.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash)]
pub enum LakeRelationAccess {
    MetadataRead,
    DataRead,
}

/// Time-travel behavior exposed by a lake relation.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash)]
pub enum LakeRelationTimeTravel {
    Unsupported,
    Supported,
}

/// Write behavior exposed by a lake relation.
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub enum LakeRelationWrite {
    /// The relation cannot be written to (e.g. metadata tables or time-travel selectors).
    Disallowed { reason: String },
    /// Writes target the base catalog table with additional write options
    /// (e.g. `[("branch", "<name>")]`).
    Options(Vec<(String, String)>),
}

/// A format-owned relation resolved relative to a catalog table.
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub struct LakeRelation {
    name: String,
    access: LakeRelationAccess,
    time_travel: LakeRelationTimeTravel,
    time_travel_error: Option<String>,
    selects_table_version: bool,
    write: LakeRelationWrite,
}

impl LakeRelation {
    pub fn new(
        name: impl Into<String>,
        access: LakeRelationAccess,
        time_travel: LakeRelationTimeTravel,
    ) -> Self {
        let name = name.into();
        let write = LakeRelationWrite::Disallowed {
            reason: format!("Cannot write to lake relation '{name}'"),
        };
        Self {
            name,
            access,
            time_travel,
            time_travel_error: None,
            selects_table_version: false,
            write,
        }
    }

    pub fn with_time_travel_error(mut self, reason: impl Into<String>) -> Self {
        self.time_travel_error = Some(reason.into());
        self
    }

    pub fn with_selects_table_version(mut self, selects_table_version: bool) -> Self {
        self.selects_table_version = selects_table_version;
        self
    }

    pub fn with_write(mut self, write: LakeRelationWrite) -> Self {
        self.write = write;
        self
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn access(&self) -> LakeRelationAccess {
        self.access
    }

    pub fn time_travel(&self) -> LakeRelationTimeTravel {
        self.time_travel
    }

    pub fn time_travel_error(&self) -> Option<&str> {
        self.time_travel_error.as_deref()
    }

    pub fn selects_table_version(&self) -> bool {
        self.selects_table_version
    }

    pub fn write(&self) -> &LakeRelationWrite {
        &self.write
    }
}

/// Result of asking a lake source to interpret a relation suffix.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum LakeRelationResolution {
    /// The suffix is not owned by this lake source.
    Unrecognized,
    /// The suffix is part of the format contract but is not implemented by Sail.
    Unsupported { reason: String },
    /// The suffix is implemented and can be materialized by the provider.
    Supported(LakeRelation),
}

/// Format-owned named relations, such as Iceberg metadata tables.
#[async_trait]
pub trait LakeRelationProvider: Send + Sync {
    fn resolve_relation(&self, name: &str) -> LakeRelationResolution;

    async fn create_relation(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
        relation: LakeRelation,
    ) -> Result<Arc<dyn TableSource>>;
}
