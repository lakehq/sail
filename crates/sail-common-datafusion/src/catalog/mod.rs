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
