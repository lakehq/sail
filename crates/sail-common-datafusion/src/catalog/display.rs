// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::Result;
use serde::{Deserialize, Serialize};

use crate::array::serde::ArrowSerializer;
use crate::catalog::{DatabaseStatus, FunctionStatus, TableColumnStatus, TableStatus};

pub fn is_user_table_property(key: &str) -> bool {
    !matches!(
        key,
        "comment"
            | "collation"
            | "location"
            | "provider"
            | "owner"
            | "external"
            | "is_managed_location"
            | "table_type"
    )
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct PropertyRedaction {
    pub options_regex: String,
    pub regex: String,
}

impl Default for PropertyRedaction {
    fn default() -> Self {
        Self {
            options_regex: "(?i)url".to_owned(),
            regex: "(?i)secret|password|token|access[.]?key".to_owned(),
        }
    }
}

pub struct PropertyRedactor([fancy_regex::Regex; 2]);

impl PropertyRedaction {
    pub fn compile(&self) -> Result<PropertyRedactor> {
        let compile = |pattern| {
            fancy_regex::Regex::new(pattern).map_err(|e| {
                datafusion_common::plan_datafusion_err!("invalid property redaction pattern: {e}")
            })
        };
        Ok(PropertyRedactor([
            compile(&self.options_regex)?,
            compile(&self.regex)?,
        ]))
    }
}

impl PropertyRedactor {
    pub fn value<'a>(&self, key: &str, value: &'a str) -> Result<&'a str> {
        for pattern in &self.0 {
            let matches = |text| {
                pattern.is_match(text).map_err(|e| {
                    datafusion_common::plan_datafusion_err!("property redaction failed: {e}")
                })
            };
            if matches(key)? || matches(value)? {
                return Ok("*********(redacted)");
            }
        }
        Ok(value)
    }
}

/// The table identity is available even if its catalog metadata cannot be loaded.
pub struct TableListing {
    pub name: String,
    pub catalog: Option<String>,
    pub namespace: Vec<String>,
    pub description: Option<String>,
    pub table_type: Option<String>,
    pub is_temporary: bool,
}

impl TableListing {
    pub fn from_status(status: TableStatus, resolved: bool) -> Self {
        Self {
            name: status.name,
            catalog: status.catalog,
            namespace: status.database,
            description: if resolved {
                status.kind.comment()
            } else {
                None
            },
            table_type: resolved.then(|| status.kind.type_name().to_owned()),
            is_temporary: status.kind.is_temporary(),
        }
    }
}

/// A trait for displaying catalog objects in a structured format.
/// This is useful for defining output schemas and producing outputs
/// for various SQL catalog commands.
pub trait CatalogObjectDisplay {
    type Catalog: Serialize + for<'de> Deserialize<'de>;
    type Database: Serialize + for<'de> Deserialize<'de>;
    type Table: Serialize + for<'de> Deserialize<'de>;
    type TableColumn: Serialize + for<'de> Deserialize<'de>;
    type Function: Serialize + for<'de> Deserialize<'de>;

    fn catalog(name: String) -> Self::Catalog;

    fn database(status: DatabaseStatus) -> Self::Database;

    fn table(status: TableListing) -> Self::Table;

    fn table_column(status: TableColumnStatus) -> Self::TableColumn;

    fn function(status: FunctionStatus) -> Self::Function;
}

/// A trait for providing output display for catalog command.
/// Different from [`CatalogObjectDisplay`], this trait provides
/// a higher-level abstraction and is dyn-compatible, so that
/// an implementation can be stored in the session context
/// as a trait object.
pub trait CatalogDisplay: Send + Sync {
    fn empty(&self) -> Box<dyn OutputDisplay<()>>;
    fn bools(&self) -> Box<dyn OutputDisplay<bool>>;
    fn strings(&self) -> Box<dyn OutputDisplay<String>>;
    fn catalogs(&self) -> Box<dyn OutputDisplay<String>>;
    fn tables(&self) -> Box<dyn OutputDisplay<TableListing>>;
    fn databases(&self) -> Box<dyn OutputDisplay<DatabaseStatus>>;
    fn table_columns(&self) -> Box<dyn OutputDisplay<TableColumnStatus>>;
    fn functions(&self) -> Box<dyn OutputDisplay<FunctionStatus>>;
}

pub trait OutputDisplay<T> {
    fn schema(&self) -> Result<SchemaRef>;
    fn to_record_batch(&self, values: Vec<T>) -> Result<RecordBatch>;
}

struct MappedOutputDisplay<T, U, F> {
    phantom: std::marker::PhantomData<(T, U)>,
    mapper: F,
    serializer: ArrowSerializer,
}

impl<T, U, F> MappedOutputDisplay<T, U, F> {
    fn new(mapper: F) -> Self {
        Self {
            phantom: std::marker::PhantomData,
            mapper,
            serializer: ArrowSerializer::default(),
        }
    }
}

impl<T, U, F> OutputDisplay<T> for MappedOutputDisplay<T, U, F>
where
    U: Serialize + for<'de> Deserialize<'de>,
    F: Fn(T) -> U,
{
    fn schema(&self) -> Result<SchemaRef> {
        self.serializer.schema::<U>()
    }

    fn to_record_batch(&self, items: Vec<T>) -> Result<RecordBatch> {
        let items = items.into_iter().map(&self.mapper).collect::<Vec<_>>();
        self.serializer.build_record_batch(&items)
    }
}

#[derive(Default)]
pub struct DefaultCatalogDisplay<D> {
    phantom: std::marker::PhantomData<D>,
}

impl<D> CatalogDisplay for DefaultCatalogDisplay<D>
where
    D: CatalogObjectDisplay + Send + Sync + 'static,
{
    fn empty(&self) -> Box<dyn OutputDisplay<()>> {
        Box::new(<MappedOutputDisplay<(), _, _>>::new(|()| EmptyOutput {}))
    }

    fn bools(&self) -> Box<dyn OutputDisplay<bool>> {
        Box::new(MappedOutputDisplay::<bool, _, _>::new(|value| {
            SingleValueOutput { value }
        }))
    }

    fn strings(&self) -> Box<dyn OutputDisplay<String>> {
        Box::new(MappedOutputDisplay::<String, _, _>::new(|value| {
            SingleValueOutput { value }
        }))
    }

    fn catalogs(&self) -> Box<dyn OutputDisplay<String>> {
        Box::new(<MappedOutputDisplay<String, D::Catalog, _>>::new(
            D::catalog,
        ))
    }

    fn tables(&self) -> Box<dyn OutputDisplay<TableListing>> {
        Box::new(<MappedOutputDisplay<TableListing, D::Table, _>>::new(
            D::table,
        ))
    }

    fn databases(&self) -> Box<dyn OutputDisplay<DatabaseStatus>> {
        Box::new(<MappedOutputDisplay<DatabaseStatus, D::Database, _>>::new(
            D::database,
        ))
    }

    fn table_columns(&self) -> Box<dyn OutputDisplay<TableColumnStatus>> {
        Box::new(<MappedOutputDisplay<TableColumnStatus, D::TableColumn, _>>::new(D::table_column))
    }

    fn functions(&self) -> Box<dyn OutputDisplay<FunctionStatus>> {
        Box::new(<MappedOutputDisplay<FunctionStatus, D::Function, _>>::new(
            D::function,
        ))
    }
}

#[derive(Serialize, Deserialize)]
pub struct EmptyOutput {}

#[derive(Serialize, Deserialize)]
pub struct SingleValueOutput<T> {
    pub value: T,
}
