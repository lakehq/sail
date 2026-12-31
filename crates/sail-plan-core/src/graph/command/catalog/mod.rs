// SPDX-License-Identifier: Apache-2.0

mod function;
mod namespace;
mod ops;
mod table;
mod view;

pub use crate::graph::command::catalog::function::{
    DescribeFunction, DropFunction, FunctionExists, GetFunction, ListFunctions, RefreshFunction,
    RegisterFunction, RegisterTableFunction, ShowFunctions,
};
pub use crate::graph::command::catalog::namespace::{
    AlterDatabase, AlterDatabaseOperation, CommentOnCatalog, CommentOnDatabase, CreateCatalog,
    CreateDatabase, DatabaseExists, DescribeCatalog, DescribeDatabase, DropDatabase, GetDatabase,
    ListCatalogs, ListDatabases,
};
pub use crate::graph::command::catalog::table::{
    AlterTable, AlterTableOperation, BucketBy, CloneTable, ColumnChange, ColumnPosition,
    CommentOnColumn, CommentOnTable, ConvertTable, CreateTable, CreateTableMode, DescribeQuery,
    DescribeTable, DropTable, GetTable, ListColumns, ListTables, PartitionColumn,
    PartitionTransform, ShowCreateTable, ShowPartitions, ShowTableExtended, ShowTableProperties,
    ShowTables, SnapshotReferenceCreateMode, SnapshotReferenceOperation, SnapshotReferenceType,
    TableColumnDefinition, TableColumnIdentity, TableConstraint, TableContents, TableDefinition,
    TableExists, TableFileFormat, TableLike, TableRowFormat, TableTemporal,
};
pub(crate) use crate::graph::command::catalog::table::{
    are_partition_transforms_valid, is_bucket_by_valid, is_file_format_valid,
    is_partition_transform_valid, is_row_format_valid,
};
pub use crate::graph::command::catalog::view::{
    AlterView, AlterViewOperation, CreateTemporaryView, CreateView, DropTemporaryView, DropView,
    ListViews, ViewColumnDefinition,
};

/// Commands defining, modifying, and inspecting catalog objects.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum CatalogCommand {
    ListCatalogs(ListCatalogs),
    CreateCatalog(CreateCatalog),
    DescribeCatalog(DescribeCatalog),
    CommentOnCatalog(CommentOnCatalog),
    ListDatabases(ListDatabases),
    GetDatabase(GetDatabase),
    DatabaseExists(DatabaseExists),
    CreateDatabase(CreateDatabase),
    AlterDatabase(AlterDatabase),
    DropDatabase(DropDatabase),
    DescribeDatabase(DescribeDatabase),
    CommentOnDatabase(CommentOnDatabase),
    ShowTables(ShowTables),
    ShowTableExtended(ShowTableExtended),
    ListTables(ListTables),
    GetTable(GetTable),
    TableExists(TableExists),
    ListColumns(ListColumns),
    ShowPartitions(ShowPartitions),
    ShowTableProperties(ShowTableProperties),
    ShowCreateTable(ShowCreateTable),
    DescribeTable(DescribeTable),
    DescribeQuery(DescribeQuery),
    CreateTable(CreateTable),
    CloneTable(CloneTable),
    ConvertTable(ConvertTable),
    DropTable(DropTable),
    AlterTable(AlterTable),
    CommentOnTable(CommentOnTable),
    CommentOnColumn(CommentOnColumn),
    ListViews(ListViews),
    CreateView(CreateView),
    DropView(DropView),
    AlterView(AlterView),
    CreateTemporaryView(CreateTemporaryView),
    DropTemporaryView(DropTemporaryView),
    ShowFunctions(ShowFunctions),
    ListFunctions(ListFunctions),
    GetFunction(GetFunction),
    FunctionExists(FunctionExists),
    DescribeFunction(DescribeFunction),
    RegisterFunction(RegisterFunction),
    RegisterTableFunction(RegisterTableFunction),
    RefreshFunction(RefreshFunction),
    DropFunction(DropFunction),
}
