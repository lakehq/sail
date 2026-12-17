// SPDX-License-Identifier: Apache-2.0

pub mod delta;
pub mod display;
pub mod iceberg;
pub mod lakehouse;
pub mod managed;
mod replacement;
mod status;
mod storage_credential;

use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use datafusion_common::Column;
use datafusion_expr::expr;
pub use lakehouse::*;
pub use replacement::*;
use serde::{Deserialize, Serialize};
pub use status::*;
pub use storage_credential::*;

use crate::datasource::BucketBy;

/// Operation-scoped ownership handle for a reserved managed table location.
/// Dropping the last clone releases the reservation automatically if the
/// operation fails, is cancelled, or is abandoned.
#[derive(Clone)]
pub struct ManagedLocationReservation {
    _guard: Arc<ManagedLocationReservationGuard>,
}

struct ManagedLocationReservationGuard {
    release: Option<Box<dyn FnOnce() + Send + Sync>>,
}

impl Drop for ManagedLocationReservationGuard {
    fn drop(&mut self) {
        if let Some(release) = self.release.take() {
            release();
        }
    }
}

impl ManagedLocationReservation {
    pub fn new(release: impl FnOnce() + Send + Sync + 'static) -> Self {
        Self {
            _guard: Arc::new(ManagedLocationReservationGuard {
                release: Some(Box::new(release)),
            }),
        }
    }

    pub fn noop() -> Self {
        Self {
            _guard: Arc::new(ManagedLocationReservationGuard { release: None }),
        }
    }
}

impl fmt::Debug for ManagedLocationReservation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ManagedLocationReservation")
    }
}

impl PartialEq for ManagedLocationReservation {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for ManagedLocationReservation {}

impl Hash for ManagedLocationReservation {
    fn hash<H: Hasher>(&self, _state: &mut H) {}
}

impl PartialOrd for ManagedLocationReservation {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ManagedLocationReservation {
    fn cmp(&self, _other: &Self) -> Ordering {
        Ordering::Equal
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub enum CatalogTableConstraint {
    Unique {
        name: Option<String>,
        columns: Vec<String>,
    },
    PrimaryKey {
        name: Option<String>,
        columns: Vec<String>,
    },
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, PartialOrd, Default, Serialize, Deserialize)]
pub enum PartitionTransform {
    #[default]
    Identity,
    Year,
    Month,
    Day,
    Hour,
    Bucket(u32),
    Truncate(u32),
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CatalogPartitionField {
    pub column: String,
    pub transform: Option<PartitionTransform>,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CatalogTableBucketBy {
    pub columns: Vec<String>,
    pub num_buckets: usize,
}

impl From<CatalogTableBucketBy> for BucketBy {
    fn from(value: CatalogTableBucketBy) -> Self {
        let CatalogTableBucketBy {
            columns,
            num_buckets,
        } = value;
        BucketBy {
            columns,
            num_buckets,
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CatalogSortField {
    pub field: CatalogPartitionField,
    pub ascending: bool,
    pub nulls_first: bool,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CatalogTableSort {
    pub column: String,
    pub ascending: bool,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CatalogTableColumnIdentity {
    pub start: i64,
    pub step: i64,
    pub allow_explicit_insert: bool,
    pub high_water_mark: Option<i64>,
}

impl From<CatalogTableSort> for expr::Sort {
    fn from(value: CatalogTableSort) -> Self {
        let CatalogTableSort { column, ascending } = value;
        expr::Sort {
            expr: expr::Expr::Column(Column {
                relation: None,
                name: column,
                spans: Default::default(),
            }),
            asc: ascending,
            // A declared sort order has no explicit null ordering, so it follows the Spark
            // default: nulls first for ascending order and nulls last for descending order.
            nulls_first: ascending,
        }
    }
}
