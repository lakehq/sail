// SPDX-License-Identifier: Apache-2.0

use chumsky::Parser;
use chumsky::extra::ParserExtra;
use chumsky::input::{Input, ValueInput};
use chumsky::label::LabelError;
use chumsky::prelude::end;
use either::Either;
use sail_sql_macro::{TreeParser, TreeSyntax, TreeText};

use crate::ast;
use crate::ast::config::{ConfigValue, config_assignment};
use crate::ast::data_type::DataType;
use crate::ast::expression::{
    BooleanLiteral, Expr, FunctionArgumentList, IntervalExpr, OrderDirection,
};
use crate::ast::identifier::{Ident, ObjectName, table_ident};
use crate::ast::keywords::{
    Add, After, All, Alter, Always, Analyze, And, Apply, As, Buckets, By, Cache, Call, Cascade,
    Catalog, Catalogs, Change, Check, Clear, Cluster, Clustered, Codegen, Collection, Column,
    Columns, Comment, Compute, Constraint, Convert, Cost, Create, Data, Database, Databases,
    Dbproperties, Default, Defined, Delete, Delimited, Delta, Desc, Describe, Detail, Directory,
    Distributed, Drop, Dry, Escaped, Evolution, Exists, Explain, Extended, External, Feature,
    Fields, Fileformat, First, For, Format, Formatted, From, Full, Function, Functions, Generate,
    Generated, Global, History, Hours, Identity, If, In, Increment, Inpath, Inputformat, Insert,
    Interval, Into, Is, Items, Keys, Lazy, Like, Limit, Lines, Lite, Load, Local, Location, Map,
    Matched, Merge, Name, Namespace, Namespaces, No, Noscan, Not, Null, On, Optimize, Options, Or,
    Outputformat, Overwrite, Partition, Partitioned, Partitions, Properties, Purge, Recover,
    Refresh, Rename, Reorg, Replace, Reset, Restore, Restrict, Retain, Row, Run, Schema, Schemas,
    Serde, Serdeproperties, Set, Shallow, Show, Sorted, Source, Start, Statistics, Stored, Sync,
    System, Table, Tables, Target, Tblproperties, Temp, Temporary, Terminated, Then, Time, To,
    Truncate, Type, Uncache, Unset, Update, Use, User, Using, Vacuum, Values, Verbose, View, Views,
    When, With, Zone, Zorder,
};
use crate::ast::literal::{IntegerLiteral, NumberLiteral, StringLiteral};
use crate::ast::operator::{
    Ampersand, Asterisk, Caret, Colon, Comma, DoubleEquals, DoubleGreaterThan, DoubleLessThan,
    DoubleVerticalBar, Equals, ExclamationMark, GreaterThan, GreaterThanEquals, LeftParenthesis,
    LessThan, LessThanEquals, LessThanGreaterThan, Minus, NotEquals, Percent, Plus,
    RightParenthesis, Semicolon, Slash, Spaceship, Tilde, TripleGreaterThan, VerticalBar,
};
use crate::ast::query::{AliasClause, IdentList, Query, TemporalClause, WhereClause, WithClause};
use crate::combinator::{boxed, compose, sequence, unit};
use crate::common::Sequence;
use crate::options::ParserOptions;
use crate::span::TokenSpan;
use crate::token::{Token, TokenLabel};
use crate::tree::TreeParser;

/// Parse a statement terminator: a semicolon or the end of input.
pub(crate) fn statement_end<'a, I, E>(
    options: &'a ParserOptions,
) -> impl Parser<'a, I, (), E> + Clone
where
    I: Input<'a, Token = Token<'a>> + ValueInput<'a>,
    I::Span: std::convert::Into<TokenSpan> + Clone,
    E: ParserExtra<'a, I> + 'a,
    E::Error: LabelError<'a, I, TokenLabel>,
{
    Semicolon::parser((), options).ignored().or(end())
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Statement, Query, Expr, DataType)", label = TokenLabel::Statement)]
pub enum Statement {
    Query(#[parser(function = |(_, q, _, _), _| q)] Query),
    CallProcedure {
        call: Call,
        name: ObjectName,
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        arguments: FunctionArgumentList,
    },
    Optimize {
        optimize: Optimize,
        target: Either<StringLiteral, ObjectName>,
        full: Option<Full>,
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        predicate: Option<WhereClause>,
        zorder: Option<ZOrderClause>,
    },
    ReorgPurge {
        reorg: Reorg,
        table: Table,
        target: ObjectName,
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        predicate: Option<WhereClause>,
        apply: Apply,
        purge: (LeftParenthesis, Purge, RightParenthesis),
    },
    Generate {
        generate: Generate,
        mode: Ident,
        r#for: For,
        table: Table,
        target: ObjectName,
    },
    Vacuum {
        vacuum: Vacuum,
        target: Either<StringLiteral, ObjectName>,
        clauses: Vec<VacuumClause>,
    },
    Restore {
        restore: Restore,
        table: Option<Table>,
        target: Either<StringLiteral, ObjectName>,
        to: Option<To>,
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        temporal: TemporalClause,
    },
    ConvertToDelta {
        convert: Convert,
        to: To,
        delta: Delta,
        target: ObjectName,
        no_statistics: Option<(No, Statistics)>,
        #[parser(function = |(_, _, _, d), o| compose(d, o))]
        partition_by: Option<ConvertToDeltaPartitionByClause>,
    },
    SetCatalog {
        set: Set,
        catalog: Catalog,
        name: Either<Ident, StringLiteral>,
    },
    // `USE CATALOG` and `USE DATABASE` come before `USE`, which reads a name that is one of
    // these keywords as the name of a database.
    UseCatalog {
        r#use: Use,
        catalog: Catalog,
        name: Ident,
    },
    UseDatabase {
        r#use: Use,
        database: DatabaseKeyword,
        name: ObjectName,
    },
    Use {
        r#use: Use,
        name: ObjectName,
    },
    CreateDatabase {
        create: Create,
        database: DatabaseKeyword,
        if_not_exists: Option<(If, Not, Exists)>,
        name: ObjectName,
        clauses: Vec<CreateDatabaseClause>,
    },
    AlterDatabase {
        alter: Alter,
        database: DatabaseKeyword,
        name: ObjectName,
        operation: AlterDatabaseOperation,
    },
    DropDatabase {
        drop: Drop,
        database: DatabaseKeyword,
        if_exists: Option<(If, Exists)>,
        name: ObjectName,
        specifier: Option<Either<Restrict, Cascade>>,
    },
    ShowDatabases {
        show: Show,
        databases: DatabasesKeyword,
        from: Option<(Either<From, In>, ObjectName)>,
        like: Option<(Option<Like>, StringLiteral)>,
    },
    ShowCatalogs {
        show: Show,
        catalogs: Catalogs,
        like: Option<(Option<Like>, StringLiteral)>,
    },
    CreateTable {
        create: Create,
        or_replace: Option<(Or, Replace)>,
        temporary: Option<Either<Temp, Temporary>>,
        external: Option<External>,
        table: Table,
        if_not_exists: Option<(If, Not, Exists)>,
        name: ObjectName,
        #[parser(function = |(_, _, e, d), o| compose((e, d), o))]
        columns: Option<ColumnDefinitionList>,
        like: Option<(Like, ObjectName)>,
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        clone: Option<CloneTableClause>,
        using: Option<(Using, Ident)>,
        #[parser(function = |(_, q, e, d), o| compose((e, q, d), o))]
        clauses: Vec<CreateTableClause>,
        #[parser(function = |(_, q, _, _), o| compose(q, o))]
        r#as: Option<AsQueryClause>,
    },
    ReplaceTable {
        replace: Replace,
        external: Option<External>,
        table: Table,
        name: ObjectName,
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        clone: Option<CloneTableClause>,
        #[parser(function = |(_, _, e, d), o| compose((e, d), o))]
        columns: Option<ColumnDefinitionList>,
        using: Option<(Using, Ident)>,
        #[parser(function = |(_, q, e, d), o| compose((e, q, d), o))]
        clauses: Vec<CreateTableClause>,
        #[parser(function = |(_, q, _, _), o| compose(q, o))]
        r#as: Option<AsQueryClause>,
    },
    RefreshTable {
        refresh: Refresh,
        table: Table,
        name: ObjectName,
    },
    AlterTableDropFeature {
        alter: Alter,
        table: Table,
        target: ObjectName,
        drop: Drop,
        feature: Feature,
        name: Either<Ident, StringLiteral>,
        truncate_history: Option<(Truncate, History)>,
    },
    AlterTable {
        alter: Alter,
        table: Table,
        name: ObjectName,
        #[parser(function = |(_, _, e, d), o| compose((e, d), o))]
        operation: AlterTableOperation,
    },
    DropTable {
        drop: Drop,
        table: Table,
        if_exists: Option<(If, Exists)>,
        name: ObjectName,
        purge: Option<Purge>,
    },
    TruncateTable {
        truncate: Truncate,
        table: Table,
        name: ObjectName,
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        partition: Option<PartitionClause>,
    },
    ShowPartitions {
        show: Show,
        partitions: Partitions,
        name: ObjectName,
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        partition: Option<PartitionClause>,
    },
    ShowTableProperties {
        show: Show,
        tblproperties: Tblproperties,
        name: ObjectName,
        property: Option<(LeftParenthesis, PropertyKey, RightParenthesis)>,
    },
    ShowTables {
        show: Show,
        tables: Tables,
        from: Option<(Either<From, In>, ObjectName)>,
        like: Option<(Option<Like>, StringLiteral)>,
    },
    ShowTableExtended {
        show: Show,
        table: Table,
        extended: Extended,
        from: Option<(Either<From, In>, ObjectName)>,
        like: (Like, StringLiteral),
    },
    ShowCreateTable {
        show: Show,
        create: Create,
        table: Table,
        name: ObjectName,
        as_serde: Option<(As, Serde)>,
    },
    ShowColumns {
        show: Show,
        columns: Columns,
        table: (Either<From, In>, ObjectName),
        database: Option<(Either<From, In>, ObjectName)>,
    },
    CreateView {
        create: Create,
        or_replace: Option<(Or, Replace)>,
        #[parser(function = |(_, q, _, d), o| compose((q, d), o))]
        definition: CreateViewDefinition,
    },
    AlterView {
        alter: Alter,
        view: View,
        name: ObjectName,
        #[parser(function = |(_, q, e, _), o| compose((q, e), o))]
        operation: AlterViewOperation,
    },
    DropView {
        drop: Drop,
        view: View,
        if_exists: Option<(If, Exists)>,
        name: ObjectName,
    },
    ShowViews {
        show: Show,
        views: Views,
        from: Option<(Either<From, In>, ObjectName)>,
        like: Option<(Option<Like>, StringLiteral)>,
    },
    RefreshFunction {
        refresh: Refresh,
        function: Function,
        name: ObjectName,
    },
    DropFunction {
        drop: Drop,
        temporary: Option<Either<Temp, Temporary>>,
        function: Either<Function, Functions>,
        if_exists: Option<(If, Exists)>,
        name: ObjectName,
    },
    ShowFunctions {
        show: Show,
        scope: Option<ShowFunctionScope>,
        functions: Functions,
        clause: Option<ShowFunctionsClause>,
    },
    Explain {
        explain: Explain,
        format: Option<ExplainFormat>,
        #[parser(function = |(s, _, _, _), _| boxed(s))]
        statement: Box<Statement>,
    },
    InsertOverwriteDirectory {
        #[parser(function = |(_, q, _, _), o| compose(q, o))]
        with: Option<WithClause>,
        insert: Insert,
        overwrite: Overwrite,
        local: Option<Local>,
        directory: Directory,
        destination: InsertDirectoryDestination,
        #[parser(function = |(_, q, _, _), _| q)]
        query: Query,
    },
    InsertIntoReplaceOn {
        #[parser(function = |(_, q, _, _), o| compose(q, o))]
        with: Option<WithClause>,
        insert: Insert,
        into: Into,
        table: Option<Table>,
        name: ObjectName,
        // A bare alias must leave BY NAME or REPLACE for the next clause.
        #[parser(function = |_, o| As::parser((), o).or_not().then(table_ident(o))
            .then_ignore(By::parser((), o).ignored().or(Replace::parser((), o).ignored()).rewind()).or_not())]
        target_alias: Option<(Option<As>, Ident)>,
        by_name: Option<(By, Name)>,
        replace: Replace,
        #[parser(function = |_, o| boxed(unit(o).then(crate::parser::replace_on_expression(o))))]
        on: Box<(On, Expr)>,
        #[parser(function = |(_, q, _, _), _| q)]
        query: Query,
        #[parser(function = |_, o| As::parser((), o).or_not().then(table_ident(o)).or_not())]
        source_alias: Option<(Option<As>, Ident)>,
    },
    InsertIntoReplaceUsing {
        #[parser(function = |(_, q, _, _), o| compose(q, o))]
        with: Option<WithClause>,
        insert: Insert,
        into: Into,
        table: Option<Table>,
        name: ObjectName,
        by_name: Option<(By, Name)>,
        replace: Replace,
        using: Using,
        columns: IdentList,
        #[parser(function = |(_, q, _, _), _| q)]
        query: Query,
    },
    InsertIntoAndReplace {
        #[parser(function = |(_, q, _, _), o| compose(q, o))]
        with: Option<WithClause>,
        insert: Insert,
        into: Into,
        table: Option<Table>,
        name: ObjectName,
        replace: Replace,
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        r#where: WhereClause,
        #[parser(function = |(_, q, _, _), _| q)]
        query: Query,
    },
    InsertInto {
        #[parser(function = |(_, q, _, _), o| compose(q, o))]
        with: Option<WithClause>,
        insert: Insert,
        into_or_overwrite: Either<Into, Overwrite>,
        table: Option<Table>,
        name: ObjectName,
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        partition: Option<PartitionClause>,
        if_not_exists: Option<(If, Not, Exists)>,
        columns: Option<Either<(By, Name), IdentList>>,
        #[parser(function = |(_, q, _, _), _| q)]
        query: Query,
    },
    MergeInto {
        merge: Merge,
        with_schema_evolution: Option<(With, Schema, Evolution)>,
        into: Into,
        target: ObjectName,
        alias: Option<AliasClause>,
        #[parser(function = |(_, q, _, _), o| boxed(unit(o).then(compose(q, o))))]
        using: Box<(Using, MergeSource)>,
        #[parser(function = |(_, _, e, _), o| boxed(unit(o).then(e)))]
        on: Box<(On, Expr)>,
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        r#match: Vec<MergeMatchClause>,
    },
    Update {
        update: Update,
        name: ObjectName,
        alias: Option<UpdateTableAlias>,
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        set: SetClause,
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        r#where: Option<WhereClause>,
    },
    Delete {
        delete: Delete,
        from: From,
        name: ObjectName,
        alias: Option<DeleteTableAlias>,
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        r#where: Option<WhereClause>,
    },
    LoadData {
        load_data: (Load, Data),
        local: Option<Local>,
        path: (Inpath, StringLiteral),
        overwrite: Option<Overwrite>,
        into_table: (Into, Table),
        name: ObjectName,
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        partition: Option<PartitionClause>,
    },
    CacheTable {
        cache: Cache,
        lazy: Option<Lazy>,
        table: Table,
        name: ObjectName,
        options: Option<(Options, PropertyList)>,
        #[parser(function = |(_, q, _, _), o| compose(q, o))]
        r#as: Option<AsQueryClause>,
    },
    UncacheTable {
        uncache: Uncache,
        table: Table,
        if_exists: Option<(If, Exists)>,
        name: ObjectName,
    },
    ClearCache {
        clear: Clear,
        cache: Cache,
    },
    // `SET TIME ZONE` must be defined before `SET <property>`, since the latter
    // would otherwise match `SET TIME` and leave `ZONE` unparsed.
    SetTimeZone {
        set: (Set, Time, Zone),
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        timezone: Option<TimeZoneValue>,
        rest: Option<ConfigValue>,
    },
    SetProperty {
        set: Set,
        property: Option<SetPropertyKeyValue>,
    },
    ResetProperty {
        reset: Reset,
        key: Option<PropertyKey>,
        // Anything after the key is kept only to report the statement as malformed like Spark.
        rest: Option<ConfigValue>,
    },
    AnalyzeTable {
        analyze: (Analyze, Table),
        name: ObjectName,
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        partition: Option<PartitionClause>,
        compute: (Compute, Statistics),
        modifier: Option<AnalyzeTableModifier>,
    },
    AnalyzeTables {
        analyze: (Analyze, Tables),
        from: Option<(Either<From, In>, ObjectName)>,
        compute: (Compute, Statistics),
        no_scan: Option<Noscan>,
    },
    Describe {
        describe: Either<Desc, Describe>,
        #[parser(function = |(_, q, e, _), o| compose((q, e), o))]
        item: DescribeItem,
    },
    CommentOnCatalog {
        comment: (Comment, On, Catalog),
        name: ObjectName,
        is: Is,
        value: CommentValue,
    },
    CommentOnDatabase {
        comment: (Comment, On, DatabaseKeyword),
        name: ObjectName,
        is: Is,
        value: CommentValue,
    },
    CommentOnTable {
        comment: (Comment, On, Table),
        name: ObjectName,
        is: Is,
        value: CommentValue,
    },
    CommentOnColumn {
        comment: (Comment, On, Column),
        name: ObjectName,
        is: Is,
        value: CommentValue,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum ExplainFormat {
    Extended(Extended),
    Codegen(Codegen),
    Cost(Cost),
    Formatted(Formatted),
    Analyze(Analyze),
    Verbose(Verbose),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub struct PropertyList {
    pub left: LeftParenthesis,
    pub properties: Sequence<PropertyKeyValue, Comma>,
    pub right: RightParenthesis,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub struct PropertyKeyList {
    pub left: LeftParenthesis,
    pub properties: Sequence<PropertyKey, Comma>,
    pub right: RightParenthesis,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub enum TimeZoneValue {
    Local(Local),
    Literal(StringLiteral, Vec<StringLiteral>),
    Interval(
        Interval,
        #[parser(function = |e, o| boxed(compose(e, o)))] Box<IntervalExpr>,
    ),
}

/// The key and the optional value of `SET <key> [= <value>]`.
/// Unlike a table property, the value is raw text or a backtick-quoted string.
#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub struct SetPropertyKeyValue {
    pub key: PropertyKey,
    #[parser(function = |_, o| config_assignment(o).or_not())]
    pub value: Option<(Equals, ConfigValue)>,
    // Preserve malformed tails so the analyzer can return Spark's SET syntax error.
    pub rest: Option<ConfigValue>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub struct PropertyKeyValue {
    pub key: PropertyKey,
    pub value: Option<(Option<Equals>, PropertyValue)>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum PropertyKey {
    Name(ObjectName),
    Literal(StringLiteral),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum PropertyValue {
    String(StringLiteral),
    Number(Option<Either<Plus, Minus>>, NumberLiteral),
    Boolean(BooleanLiteral),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum AlterDatabaseOperation {
    SetProperties(Set, Either<Dbproperties, Properties>, PropertyList),
    UnsetProperties(
        Unset,
        Either<Dbproperties, Properties>,
        Option<(If, Exists)>,
        PropertyKeyList,
    ),
    SetLocation(Set, Location, StringLiteral),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Query")]
pub struct AsQueryClause {
    pub r#as: Option<As>,
    #[parser(function = |q, _| q)]
    pub query: Query,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub struct ViewUsingClause {
    pub using: Using,
    pub format: Ident,
    pub options: Option<(Options, PropertyList)>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub struct TemporaryViewClause {
    pub global: Option<Global>,
    pub temporary: Either<Temp, Temporary>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Query, DataType)")]
pub enum CreateViewDefinition {
    Query {
        temporary: Option<TemporaryViewClause>,
        view: View,
        if_not_exists: Option<(If, Not, Exists)>,
        name: ObjectName,
        #[parser(function = |(_, d), o| compose(d, o))]
        columns: Option<ViewColumnList>,
        clauses: Vec<CreateViewClause>,
        r#as: As,
        #[parser(function = |(q, _), _| q)]
        query: Query,
    },
    Using {
        temporary: TemporaryViewClause,
        view: View,
        name: ObjectName,
        #[parser(function = |(_, d), o| compose(d, o))]
        columns: Option<ViewColumnList>,
        using: ViewUsingClause,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Expr, DataType)")]
pub struct ColumnDefinitionList {
    pub left: LeftParenthesis,
    #[parser(function = |(e, d), o| sequence(compose((e, d), o), unit(o)))]
    pub columns: Sequence<ColumnDefinition, Comma>,
    pub right: RightParenthesis,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Expr, DataType)")]
pub struct ColumnDefinition {
    pub name: Ident,
    #[parser(function = |(_, d), _| d)]
    pub data_type: DataType,
    #[parser(function = |(e, _), o| compose(e, o))]
    pub options: Vec<ColumnDefinitionOption>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub enum ColumnDefinitionOption {
    NotNull(Not, Null),
    Default(Default, #[parser(function = |e, _| e)] Expr),
    GeneratedAlwaysIdentity(
        Generated,
        Always,
        As,
        Identity,
        Option<TableColumnIdentityOptions>,
    ),
    GeneratedByDefaultIdentity(
        Generated,
        By,
        Default,
        As,
        Identity,
        Option<TableColumnIdentityOptions>,
    ),
    Generated(
        Generated,
        Always,
        As,
        LeftParenthesis,
        #[parser(function = |e, _| e)] Expr,
        RightParenthesis,
    ),
    Comment(Comment, StringLiteral),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub struct TableColumnIdentityOptions {
    pub left: LeftParenthesis,
    pub options: Vec<TableColumnIdentityOption>,
    pub right: RightParenthesis,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum TableColumnIdentityOption {
    StartWith(Start, With, Option<Either<Plus, Minus>>, NumberLiteral),
    IncrementBy(Increment, By, Option<Either<Plus, Minus>>, NumberLiteral),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "DataType")]
pub struct ColumnTypeDefinition {
    pub name: Ident,
    pub colon: Option<Colon>,
    #[parser(function = |d, _| d)]
    pub data_type: DataType,
    pub not_null: Option<(Not, Null)>,
    pub comment: Option<(Comment, StringLiteral)>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "DataType")]
pub struct ConvertToDeltaPartitionByClause {
    pub partitioned: Partitioned,
    pub by: By,
    pub left: LeftParenthesis,
    #[parser(function = |d, o| sequence(compose(d, o), unit(o)))]
    pub columns: Sequence<ColumnTypeDefinition, Comma>,
    pub right: RightParenthesis,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Expr, Query, DataType)")]
pub enum PartitionByItem {
    /// Hive-style typed partition column definition: `col_name <data_type>`
    ColumnDefinition(#[parser(function = |(_, _, d), o| compose(d, o))] ColumnTypeDefinition),
    /// DataSource partition expression: `years(ts)`, `bucket(16, b)`, `ts`, ...
    Expression(#[parser(function = |(e, _, _), _| e)] Expr),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Expr, Query, DataType)")]
pub struct PartitionByList {
    pub left: LeftParenthesis,
    #[parser(function = |(e, q, d), o| sequence(compose((e, q, d), o), unit(o)))]
    pub columns: Sequence<PartitionByItem, Comma>,
    pub right: RightParenthesis,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct PartitionClause {
    pub partition: Partition,
    #[parser(function = |e, o| compose(e, o))]
    pub values: PartitionValueList,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct PartitionValue {
    pub column: Ident,
    #[parser(function = |e, o| unit(o).then(e).or_not())]
    pub value: Option<(Equals, Expr)>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct PartitionValueList {
    pub left: LeftParenthesis,
    #[parser(function = |e, o| sequence(compose(e, o), unit(o)))]
    pub values: Sequence<PartitionValue, Comma>,
    pub right: RightParenthesis,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum CreateDatabaseClause {
    Comment(Comment, StringLiteral),
    Location(Location, StringLiteral),
    Properties(With, Either<Dbproperties, Properties>, PropertyList),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum DatabaseKeyword {
    Database(Database),
    Schema(Schema),
    Namespace(Namespace),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum ShowFunctionScope {
    All(All),
    User(User),
    System(System),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum ShowFunctionsClause {
    NamespacePattern(Either<From, In>, ObjectName, Like, StringLiteral),
    Namespace(Either<From, In>, ObjectName),
    Pattern(Option<Like>, ShowFunctionsPattern),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum ShowFunctionsPattern {
    String(StringLiteral),
    Name(ObjectName),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum DatabasesKeyword {
    Databases(Databases),
    Schemas(Schemas),
    Namespaces(Namespaces),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Expr, Query, DataType)")]
pub enum CreateTableClause {
    /// The `PARTITIONED BY` clause for table.
    PartitionedBy(
        Partitioned,
        By,
        #[parser(function = |(e, q, d), o| compose((e, q, d), o))] PartitionByList,
    ),
    /// The `CLUSTERED BY ... SORTED BY ... INTO ... BUCKETS` clause for table.
    /// In Flink, `DISTRIBUTED BY ... INTO ... BUCKETS` seems to have a similar semantic.
    ClusteredBy(
        Either<Clustered, Distributed>,
        By,
        IdentList,
        #[parser(function = |(e, q, d), o| compose((e, q, d), o).or_not())]
        Option<SortColumnClause>,
        Into,
        IntegerLiteral,
        Buckets,
    ),
    /// The `CLUSTER BY ...` clause introduced in Spark 4.0.
    ClusterBy(Cluster, By, ClusterBySpec),
    RowFormat(Row, Format, RowFormat),
    StoredAs(Stored, As, FileFormat),
    Location(Location, StringLiteral),
    Comment(Comment, StringLiteral),
    Options(Options, PropertyList),
    Properties(Tblproperties, PropertyList),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum ClusterBySpec {
    None(crate::ast::keywords::None),
    Columns {
        left: LeftParenthesis,
        columns: Sequence<ObjectName, Comma>,
        right: RightParenthesis,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Expr, Query, DataType)")]
pub struct SortColumnClause {
    pub sorted: Sorted,
    pub by: By,
    #[parser(function = |(e, q, d), o| compose((e, q, d), o))]
    pub columns: SortColumnList,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Expr, Query, DataType)")]
pub struct SortColumnList {
    pub left: LeftParenthesis,
    #[parser(function = |(e, q, d), o| sequence(compose((e, q, d), o), unit(o)))]
    pub columns: Sequence<SortColumn, Comma>,
    pub right: RightParenthesis,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Expr, Query, DataType)")]
pub struct SortColumn {
    #[parser(function = |(e, _, _), _| e)]
    pub column: Expr,
    pub direction: Option<OrderDirection>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum RowFormat {
    Serde {
        serde: Serde,
        name: StringLiteral,
        properties: Option<(With, Serdeproperties, PropertyList)>,
    },
    Delimited {
        delimited: Delimited,
        clauses: Vec<RowFormatDelimitedClause>,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum RowFormatDelimitedClause {
    Fields(
        Fields,
        Terminated,
        By,
        StringLiteral,
        Option<(Escaped, By, StringLiteral)>,
    ),
    CollectionItems(Collection, Items, Terminated, By, StringLiteral),
    MapKeys(Map, Keys, Terminated, By, StringLiteral),
    Lines(Lines, Terminated, By, StringLiteral),
    Null(Null, Defined, As, StringLiteral),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum FileFormat {
    Table(Inputformat, StringLiteral, Outputformat, StringLiteral),
    General(Ident),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum CreateViewClause {
    Comment(Comment, StringLiteral),
    Properties(Tblproperties, PropertyList),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "DataType")]
pub struct ViewColumnList {
    pub left: LeftParenthesis,
    #[parser(function = |d, o| sequence(compose(d, o), unit(o)))]
    pub columns: Sequence<ViewColumn, Comma>,
    pub right: RightParenthesis,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "DataType")]
pub struct ViewColumn {
    pub name: Ident,
    #[parser(function = |d, o| compose(d, o))]
    pub data_type: Option<DataType>,
    pub not_null: Option<(Not, Null)>,
    pub comment: Option<(Comment, StringLiteral)>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub enum TableWriteSpec {
    Distributed {
        distributed: Distributed,
        by: By,
        partition: Partition,
    },
    Ordered {
        locally: Option<crate::ast::keywords::Locally>,
        ordered: crate::ast::keywords::Ordered,
        by: By,
        #[parser(function = |e, o| compose(e, o))]
        columns: TableWriteOrderList,
    },
    Unordered(crate::ast::keywords::Unordered),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub enum TableWriteOrderList {
    Delimited {
        left: LeftParenthesis,
        #[parser(function = |e, o| sequence(compose(e, o), unit(o)))]
        columns: Sequence<crate::ast::expression::OrderByExpr, Comma>,
        right: RightParenthesis,
    },
    NotDelimited {
        #[parser(function = |e, o| sequence(compose(e, o), unit(o)))]
        columns: Sequence<crate::ast::expression::OrderByExpr, Comma>,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum SnapshotReferenceCreateAction {
    Create(Create, Option<(Or, Replace)>),
    Replace(Replace),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum SnapshotReferenceKind {
    Branch(crate::ast::keywords::Branch),
    Tag(crate::ast::keywords::Tag),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum ReferenceTimeUnit {
    Days(crate::ast::keywords::Days),
    Hours(crate::ast::keywords::Hours),
    Minutes(crate::ast::keywords::Minutes),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub struct ReferenceDuration {
    pub value: IntegerLiteral,
    pub unit: ReferenceTimeUnit,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum ReferenceSnapshotRetention {
    Count(
        IntegerLiteral,
        crate::ast::keywords::Snapshots,
        Option<ReferenceDuration>,
    ),
    Age(ReferenceDuration),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Expr, DataType)")]
pub enum AlterTableOperation {
    CreateSnapshotReference {
        action: SnapshotReferenceCreateAction,
        kind: SnapshotReferenceKind,
        if_not_exists: Option<(If, Not, Exists)>,
        #[parser(function = |_, o| NumberLiteral::parser((), o).not().ignore_then(Ident::parser((), o)))]
        name: Ident,
        version: Option<(
            As,
            crate::ast::keywords::Of,
            crate::ast::keywords::Version,
            IntegerLiteral,
        )>,
        retain: Option<(crate::ast::keywords::Retain, ReferenceDuration)>,
        retention: Option<(
            With,
            crate::ast::keywords::Snapshot,
            crate::ast::keywords::Retention,
            ReferenceSnapshotRetention,
        )>,
    },
    DropSnapshotReference {
        drop: Drop,
        kind: SnapshotReferenceKind,
        if_exists: Option<(If, Exists)>,
        #[parser(function = |_, o| NumberLiteral::parser((), o).not().ignore_then(Ident::parser((), o)))]
        name: Ident,
    },
    SetIdentifierFields {
        set: Set,
        identifier: crate::ast::keywords::Identifier,
        fields: Fields,
        names: Sequence<ObjectName, Comma>,
    },
    DropIdentifierFields {
        drop: Drop,
        identifier: crate::ast::keywords::Identifier,
        fields: Fields,
        names: Sequence<ObjectName, Comma>,
    },
    AddPartitionField {
        add: Add,
        partition: Partition,
        field: crate::ast::keywords::Field,
        #[parser(function = |(e, _), _| e)]
        transform: Expr,
        name: Option<(As, Ident)>,
    },
    DropPartitionField {
        drop: Drop,
        partition: Partition,
        field: crate::ast::keywords::Field,
        #[parser(function = |(e, _), _| e)]
        transform: Expr,
    },
    ReplacePartitionField {
        replace: Replace,
        partition: Partition,
        field: crate::ast::keywords::Field,
        #[parser(function = |(e, _), _| e)]
        old: Expr,
        with: With,
        #[parser(function = |(e, _), _| boxed(e))]
        new: Box<Expr>,
        name: Option<(As, Ident)>,
    },
    Write {
        write: crate::ast::keywords::Write,
        #[parser(function = |(e, _), o| compose(e, o))]
        specifications: Vec<TableWriteSpec>,
    },
    RenameTable {
        rename: Rename,
        to: To,
        name: ObjectName,
    },
    RenamePartition {
        #[parser(function = |(e, _), o| compose(e, o))]
        old: PartitionClause,
        rename: Rename,
        to: To,
        #[parser(function = |(e, _), o| compose(e, o))]
        new: PartitionClause,
    },
    AddColumns {
        add: Add,
        columns: Either<Column, Columns>,
        #[parser(function = |(e, d), o| compose((e, d), o))]
        items: ColumnAlterationList,
    },
    AddConstraint {
        add: Add,
        constraint: Constraint,
        name: Ident,
        check: Check,
        left: LeftParenthesis,
        #[parser(function = |(e, _), _| e)]
        expression: Expr,
        right: RightParenthesis,
    },
    DropConstraint {
        drop: Drop,
        constraint: Constraint,
        if_exists: Option<(If, Exists)>,
        name: Ident,
    },
    DropColumns {
        drop: Drop,
        columns: Either<Column, Columns>,
        if_exists: Option<(If, Exists)>,
        names: ColumnDropList,
    },
    RenameColumn {
        rename: (Rename, Column),
        old: ObjectName,
        to: To,
        new: ObjectName,
    },
    AlterColumn {
        alter: Either<Alter, Change>,
        #[parser(function = |(e, d), o| compose((e, d), o))]
        clause: AlterColumnClause,
    },
    ReplaceColumns {
        replace: Replace,
        columns: Either<Column, Columns>,
        #[parser(function = |(e, d), o| compose((e, d), o))]
        items: ColumnAlterationList,
    },
    AddPartitions {
        add: Add,
        if_not_exists: Option<(If, Not, Exists)>,
        #[parser(function = |(e, _), o| compose(e, o))]
        partitions: Vec<PartitionClause>,
    },
    DropPartition {
        drop: Drop,
        if_exists: Option<(If, Exists)>,
        #[parser(function = |(e, _), o| compose(e, o))]
        partition: PartitionClause,
        purge: Option<Purge>,
    },
    SetTableProperties {
        set: Set,
        table_properties: Tblproperties,
        properties: PropertyList,
    },
    UnsetTableProperties {
        unset: Unset,
        table_properties: Tblproperties,
        if_exists: Option<(If, Exists)>,
        properties: PropertyKeyList,
    },
    SetFileFormat {
        #[parser(function = |(e, _), o| compose(e, o))]
        partition: Option<PartitionClause>,
        set: Set,
        file_format: Fileformat,
        format: FileFormat,
    },
    SetLocation {
        #[parser(function = |(e, _), o| compose(e, o))]
        partition: Option<PartitionClause>,
        set: Set,
        location: Location,
        value: StringLiteral,
    },
    RecoverPartitions {
        recover: Recover,
        partitions: Partitions,
    },
    ClusterBy {
        cluster: Cluster,
        by: By,
        spec: ClusterBySpec,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Query, Expr)")]
pub enum AlterViewOperation {
    RenameView {
        rename: Rename,
        to: To,
        name: ObjectName,
    },
    SetViewProperties {
        set: Set,
        table_properties: Tblproperties,
        properties: PropertyList,
    },
    UnsetViewProperties {
        unset: Unset,
        table_properties: Tblproperties,
        if_exists: Option<(If, Exists)>,
        properties: PropertyKeyList,
    },
    Query(#[parser(function = |(q, _), o| compose(q, o))] AsQueryClause),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Expr, DataType)")]
pub enum AlterColumnClause {
    WithKeyword {
        column: Column,
        name: ObjectName,
        #[parser(function = |(e, d), o| compose((e, d), o))]
        operation: AlterColumnOperation,
    },
    WithoutKeyword {
        name: ObjectName,
        #[parser(function = |(e, d), o| compose((e, d), o))]
        operation: AlterColumnOperation,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Expr, DataType)")]
pub enum AlterColumnOperation {
    Type(Type, #[parser(function = |(_, d), _| d)] DataType),
    Comment(Comment, StringLiteral),
    SetNotNull(Set, Not, Null),
    DropNotNull(Drop, Not, Null),
    Position(ColumnPosition),
    SetDefault(Set, Default, #[parser(function = |(e, _), _| e)] Expr),
    DropDefault(Drop, Default),
    SyncIdentity(Sync, Identity),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Expr, DataType)")]
pub enum ColumnAlterationList {
    Delimited {
        left: LeftParenthesis,
        #[parser(function = |(e, d), o| sequence(compose((e, d), o), unit(o)))]
        columns: Sequence<ColumnAlteration, Comma>,
        right: RightParenthesis,
    },
    NotDelimited {
        #[parser(function = |(e, d), o| sequence(compose((e, d), o), unit(o)))]
        columns: Sequence<ColumnAlteration, Comma>,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Expr, DataType)")]
pub struct ColumnAlteration {
    pub name: ObjectName,
    #[parser(function = |(_, d), _| d)]
    pub data_type: DataType,
    #[parser(function = |(e, _), o| compose(e, o))]
    pub options: Vec<ColumnAlterationOption>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub enum ColumnAlterationOption {
    NotNull(Not, Null),
    Default(Default, #[parser(function = |e, _| e)] Expr),
    Comment(Comment, StringLiteral),
    Position(ColumnPosition),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum ColumnPosition {
    First(First),
    After(After, ObjectName),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum ColumnDropList {
    Delimited {
        left: LeftParenthesis,
        columns: Sequence<ObjectName, Comma>,
        right: RightParenthesis,
    },
    NotDelimited {
        columns: Sequence<ObjectName, Comma>,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum InsertDirectoryDestination {
    Spark {
        path: Option<StringLiteral>,
        using: (Using, Ident),
        #[parser(function = |(), o| boxed(unit(o)).or_not())]
        options: Option<Box<(Options, PropertyList)>>,
    },
    Hive {
        path: StringLiteral,
        #[parser(function = |(), o| boxed(unit(o)).or_not())]
        row_format: Option<Box<(Row, Format, RowFormat)>>,
        #[parser(function = |(), o| boxed(unit(o)).or_not())]
        stored_as: Option<Box<(Stored, As, FileFormat)>>,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Query")]
pub enum MergeSource {
    Table {
        name: ObjectName,
        alias: Option<AliasClause>,
    },
    Query {
        left: LeftParenthesis,
        #[parser(function = |q, _| q)]
        query: Query,
        right: RightParenthesis,
        alias: Option<AliasClause>,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub enum MergeMatchClause {
    Matched {
        when: When,
        matched: Matched,
        #[parser(function = |e, o| unit(o).then(e).or_not())]
        condition: Option<(And, Expr)>,
        then: Then,
        #[parser(function = |e, o| compose(e, o))]
        action: MergeMatchedAction,
    },
    NotMatchedBySource {
        when: When,
        not: Either<Not, ExclamationMark>,
        matched: Matched,
        by_source: (By, Source),
        #[parser(function = |e, o| unit(o).then(e).or_not())]
        condition: Option<(And, Expr)>,
        then: Then,
        #[parser(function = |e, o| compose(e, o))]
        action: MergeNotMatchedBySourceAction,
    },
    NotMatchedByTarget {
        when: When,
        not: Either<Not, ExclamationMark>,
        matched: Matched,
        by_target: Option<(By, Target)>,
        #[parser(function = |e, o| unit(o).then(e).or_not())]
        condition: Option<(And, Expr)>,
        then: Then,
        #[parser(function = |e, o| compose(e, o))]
        action: MergeNotMatchedByTargetAction,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub enum MergeMatchedAction {
    Delete(Delete),
    UpdateAll(Update, Set, Asterisk),
    Update(
        Update,
        Set,
        #[parser(function = |e, o| compose(e, o))] AssignmentList,
    ),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub enum MergeNotMatchedBySourceAction {
    Delete(Delete),
    Update(
        Update,
        Set,
        #[parser(function = |e, o| compose(e, o))] AssignmentList,
    ),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub enum MergeNotMatchedByTargetAction {
    InsertAll(Insert, Asterisk),
    Insert {
        insert: Insert,
        left: LeftParenthesis,
        columns: Sequence<ObjectName, Comma>,
        right: RightParenthesis,
        values: Values,
        #[parser(function = |e, o| sequence(e, unit(o)))]
        expressions: Sequence<Expr, Comma>,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub struct UpdateTableAlias {
    pub r#as: Option<As>,
    #[parser(function = |(), o| table_ident(o))]
    pub table: Ident,
    pub columns: Option<IdentList>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct SetClause {
    pub set: Set,
    #[parser(function = |e, o| compose(e, o))]
    pub assignments: AssignmentList,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub enum AssignmentList {
    Delimited {
        left: LeftParenthesis,
        #[parser(function = |a, o| sequence(compose(a, o), unit(o)))]
        assignments: Sequence<Assignment, Comma>,
        right: RightParenthesis,
    },
    NotDelimited {
        #[parser(function = |a, o| sequence(compose(a, o), unit(o)))]
        assignments: Sequence<Assignment, Comma>,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct Assignment {
    pub target: ObjectName,
    pub equals: Equals,
    #[parser(function = |e, _| e)]
    pub value: Expr,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub struct DeleteTableAlias {
    pub r#as: Option<As>,
    #[parser(function = |(), o| table_ident(o))]
    pub table: Ident,
    pub columns: Option<IdentList>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum AnalyzeTableModifier {
    NoScan(Noscan),
    ForAllColumns(For, All, Columns),
    ForColumns(For, Columns, Sequence<ObjectName, Comma>),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Query, Expr)")]
pub enum DescribeItem {
    DeltaDetail {
        detail: Detail,
        target: Either<StringLiteral, ObjectName>,
    },
    DeltaHistory {
        history: History,
        target: Either<StringLiteral, ObjectName>,
        limit: Option<(Limit, IntegerLiteral)>,
    },
    Function {
        function: Function,
        extended: Option<Extended>,
        item: DescribeFunctionName,
    },
    Catalog {
        catalog: Catalog,
        extended: Option<Extended>,
        item: ObjectName,
    },
    Database {
        database: DatabaseKeyword,
        extended: Option<Extended>,
        item: ObjectName,
    },
    // Prefer a complete table description, matching Spark when both forms are valid.
    // Check the statement boundary before committing so query prefixes can fall through.
    Table {
        #[parser(backtrack)]
        table: Option<Table>,
        #[parser(backtrack)]
        extended: Option<Either<Extended, Formatted>>,
        name: ObjectName,
        #[parser(function = |(_, e), o| compose(e, o))]
        partition: Option<PartitionClause>,
        // Numeric literals are word tokens in Sail, but DESCRIBE SELECT 1 is a query.
        #[parser(function = |_, o| unit(o)
            .and_is(NumberLiteral::parser((), o).not()))]
        column: Option<ObjectName>,
        #[parser(function = |_, o| statement_end(o).rewind())]
        end: (),
    },
    Query {
        query: Option<ast::keywords::Query>,
        #[parser(function = |(q, _), _| q)]
        item: Query,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum DescribeFunctionName {
    Name(ObjectName),
    String(StringLiteral),
    TripleGreaterThan(TripleGreaterThan),
    DoubleVerticalBar(DoubleVerticalBar),
    DoubleGreaterThan(DoubleGreaterThan),
    DoubleLessThan(DoubleLessThan),
    GreaterThanEquals(GreaterThanEquals),
    LessThanEquals(LessThanEquals),
    LessThanGreaterThan(LessThanGreaterThan),
    Spaceship(Spaceship),
    NotEquals(NotEquals),
    DoubleEquals(DoubleEquals),
    ExclamationMark(ExclamationMark),
    GreaterThan(GreaterThan),
    LessThan(LessThan),
    Plus(Plus),
    Minus(Minus),
    Asterisk(Asterisk),
    Slash(Slash),
    Percent(Percent),
    Ampersand(Ampersand),
    VerticalBar(VerticalBar),
    Caret(Caret),
    Tilde(Tilde),
    Equals(Equals),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum CommentValue {
    NotNull(StringLiteral),
    Null(Null),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum VacuumClause {
    // TODO: Parse USING INVENTORY table/subquery inputs and pass them to VACUUM planning.
    Retain(Retain, NumberLiteral, Hours),
    DryRun(Dry, Run),
    Mode(Either<Full, Lite>),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub struct ZOrderClause {
    pub zorder: Zorder,
    pub by: By,
    #[expect(clippy::type_complexity)]
    pub columns: Either<
        (
            LeftParenthesis,
            Sequence<ObjectName, Comma>,
            RightParenthesis,
        ),
        Sequence<ObjectName, Comma>,
    >,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct CloneTableClause {
    pub shallow: Shallow,
    pub clone: crate::ast::keywords::Clone,
    pub source: ObjectName,
    #[parser(function = |e, o| boxed(compose(e, o)).or_not())]
    pub temporal: Option<Box<TemporalClause>>,
}
