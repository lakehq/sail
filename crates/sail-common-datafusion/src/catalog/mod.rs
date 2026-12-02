// SPDX-License-Identifier: Apache-2.0

pub mod delta;
pub mod display;
pub mod iceberg;
pub mod lakehouse;
pub mod managed;
mod replacement;
mod status;

use std::borrow::Cow;
use std::cmp::Ordering;
use std::hash::{Hash, Hasher};

use datafusion::functions::core::expr_fn::get_field;
use datafusion_common::Column;
use datafusion_expr::expr;
pub use lakehouse::*;
pub use replacement::*;
use serde::{Deserialize, Serialize};
pub use status::*;

use crate::datasource::BucketBy;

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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CatalogPartitionField {
    pub column: String,
    #[serde(default)]
    pub column_path: Vec<String>,
    pub transform: Option<PartitionTransform>,
}

impl CatalogPartitionField {
    pub fn effective_column_path(&self) -> Cow<'_, [String]> {
        if self.column_path.is_empty() {
            Cow::Owned(vec![self.column.clone()])
        } else {
            Cow::Borrowed(&self.column_path)
        }
    }

    pub fn iceberg_field_name(&self) -> String {
        match self.transform.unwrap_or(PartitionTransform::Identity) {
            PartitionTransform::Identity => self.column.clone(),
            PartitionTransform::Year => format!("{}_year", self.column),
            PartitionTransform::Month => format!("{}_month", self.column),
            PartitionTransform::Day => format!("{}_day", self.column),
            PartitionTransform::Hour => format!("{}_hour", self.column),
            PartitionTransform::Bucket(_) => format!("{}_bucket", self.column),
            PartitionTransform::Truncate(_) => format!("{}_trunc", self.column),
        }
    }
}

pub fn validate_iceberg_partition_field_names(
    partition_by: &[CatalogPartitionField],
    bucket_by: Option<&CatalogTableBucketBy>,
) -> Result<(), String> {
    let mut seen = std::collections::HashSet::with_capacity(
        partition_by.len() + bucket_by.map_or(0, |b| b.columns.len()),
    );
    for field in partition_by {
        let name = field.iceberg_field_name();
        if !seen.insert(name.clone()) {
            return Err(format!("Duplicate partition field: {name}"));
        }
    }
    if let Some(bucket_by) = bucket_by {
        for column in &bucket_by.columns {
            let name = format!("{column}_bucket");
            if !seen.insert(name.clone()) {
                return Err(format!("Duplicate partition field: {name}"));
            }
        }
    }
    Ok(())
}

impl PartialEq for CatalogPartitionField {
    fn eq(&self, other: &Self) -> bool {
        self.column == other.column
            && self.transform == other.transform
            && self.effective_column_path().as_ref() == other.effective_column_path().as_ref()
    }
}

impl Eq for CatalogPartitionField {}

impl Hash for CatalogPartitionField {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.column.hash(state);
        self.effective_column_path().as_ref().hash(state);
        self.transform.hash(state);
    }
}

impl PartialOrd for CatalogPartitionField {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (
            &self.column,
            self.effective_column_path().as_ref(),
            &self.transform,
        )
            .partial_cmp(&(
                &other.column,
                other.effective_column_path().as_ref(),
                &other.transform,
            ))
    }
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CatalogTableSort {
    pub column: String,
    #[serde(default)]
    pub column_path: Vec<String>,
    pub ascending: bool,
}

impl CatalogTableSort {
    pub fn effective_column_path(&self) -> Cow<'_, [String]> {
        if self.column_path.is_empty() {
            Cow::Owned(vec![self.column.clone()])
        } else {
            Cow::Borrowed(&self.column_path)
        }
    }

    pub fn into_sort_expr(self, nulls_first: bool) -> expr::Sort {
        let path = if self.column_path.is_empty() {
            vec![self.column]
        } else {
            self.column_path
        };
        let mut iter = path.into_iter();
        let root = iter.next().unwrap_or_default();
        let mut sort_expr = expr::Expr::Column(Column::from_name(root));
        for field in iter {
            sort_expr = get_field(sort_expr, field.as_str());
        }
        expr::Sort {
            expr: sort_expr,
            asc: self.ascending,
            nulls_first,
        }
    }
}

impl PartialEq for CatalogTableSort {
    fn eq(&self, other: &Self) -> bool {
        self.column == other.column
            && self.ascending == other.ascending
            && self.effective_column_path().as_ref() == other.effective_column_path().as_ref()
    }
}

impl Eq for CatalogTableSort {}

impl Hash for CatalogTableSort {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.column.hash(state);
        self.effective_column_path().as_ref().hash(state);
        self.ascending.hash(state);
    }
}

impl PartialOrd for CatalogTableSort {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (
            &self.column,
            self.effective_column_path().as_ref(),
            &self.ascending,
        )
            .partial_cmp(&(
                &other.column,
                other.effective_column_path().as_ref(),
                &other.ascending,
            ))
    }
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
        value.into_sort_expr(false)
    }
}
