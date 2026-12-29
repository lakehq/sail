// SPDX-License-Identifier: Apache-2.0

use num_enum::{IntoPrimitive, TryFromPrimitive};
use serde::{Deserialize, Serialize};

use crate::error::CommonError;
use crate::spec::data_type::DataType;
use crate::spec::literal::Literal;
use crate::spec::{QueryPlan, TimestampType};

pub const DEFAULT_COLUMN_VALUE_PLACEHOLDER_ID: &str = "__sail_default_column_value__";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum Expr {
    Literal(Literal),
    UnresolvedAttribute {
        name: ObjectName,
        plan_id: Option<i64>,
        is_metadata_column: bool,
    },
    UnresolvedFunction(UnresolvedFunction),
    UnresolvedStar {
        target: Option<ObjectName>,
        plan_id: Option<i64>,
        wildcard_options: WildcardOptions,
    },
    Alias {
        expr: Box<Expr>,
        /// A single identifier, or multiple identifiers for multi-alias.
        name: Vec<Identifier>,
        metadata: Option<Vec<(String, String)>>,
    },
    Cast {
        expr: Box<Expr>,
        cast_to_type: DataType,
        naming: CastNaming,
        is_try: bool,
    },
    UnresolvedRegex {
        /// The regular expression to match column names.
        col_name: String,
        plan_id: Option<i64>,
    },
    SortOrder(SortOrder),
    LambdaFunction {
        function: Box<Expr>,
        arguments: Vec<UnresolvedNamedLambdaVariable>,
    },
    Window {
        window_function: Box<Expr>,
        window: Window,
    },
    UnresolvedExtractValue {
        child: Box<Expr>,
        extraction: Box<Expr>,
    },
    UpdateFields {
        struct_expression: Box<Expr>,
        field_name: ObjectName,
        value_expression: Option<Box<Expr>>,
    },
    UnresolvedNamedLambdaVariable(UnresolvedNamedLambdaVariable),
    CommonInlineUserDefinedFunction(CommonInlineUserDefinedFunction),
    CallFunction {
        function_name: ObjectName,
        arguments: Vec<Expr>,
    },
    /// A named argument expression (e.g., `func(key=value)` in Python UDF kwargs)
    NamedArgument {
        key: String,
        value: Box<Expr>,
    },
    // extensions
    DefaultColumnValue,
    Placeholder(String),
    Rollup(Vec<Expr>),
    Cube(Vec<Expr>),
    GroupingSets(Vec<Vec<Expr>>),
    InSubquery {
        expr: Box<Expr>,
        subquery: Box<QueryPlan>,
        negated: bool,
    },
    ScalarSubquery {
        subquery: Box<QueryPlan>,
    },
    Exists {
        subquery: Box<QueryPlan>,
        negated: bool,
    },
    /// Subquery reference from WithRelations.
    Subquery {
        /// The plan_id referencing a plan in WithRelations.references.
        plan_id: i64,
        /// The subquery type.
        subquery_type: SubqueryType,
        /// Values for IN subquery (the left-side expressions).
        in_subquery_values: Vec<Expr>,
        negated: bool,
    },
    InList {
        expr: Box<Expr>,
        list: Vec<Expr>,
        negated: bool,
    },
    IsFalse(Box<Expr>),
    IsNotFalse(Box<Expr>),
    IsTrue(Box<Expr>),
    IsNotTrue(Box<Expr>),
    IsNull(Box<Expr>),
    IsNotNull(Box<Expr>),
    IsUnknown(Box<Expr>),
    IsNotUnknown(Box<Expr>),
    Between {
        expr: Box<Expr>,
        negated: bool,
        low: Box<Expr>,
        high: Box<Expr>,
    },
    IsDistinctFrom {
        left: Box<Expr>,
        right: Box<Expr>,
    },
    IsNotDistinctFrom {
        left: Box<Expr>,
        right: Box<Expr>,
    },
    SimilarTo {
        expr: Box<Expr>,
        pattern: Box<Expr>,
        negated: bool,
        escape_char: Option<char>,
        case_insensitive: bool,
    },
    Table {
        expr: Box<Expr>,
    },
    UnresolvedDate {
        value: String,
    },
    UnresolvedTime {
        value: String,
    },
    UnresolvedTimestamp {
        value: String,
        timestamp_type: TimestampType,
    },
    IdentifierClause {
        expr: Box<Expr>,
    },
}

impl Expr {
    /// Returns the expression with the naming rule of an item of a projection list applied
    /// to a cast at the top of the expression, where the cast keeps the name of its child
    /// when the child is a named expression. The rule belongs to the projection list rather
    /// than to the cast itself: the same cast nested in another expression is always named
    /// `CAST(... AS ...)`, and a cast written in `selectExpr` follows the DataFrame API
    /// rules rather than the SQL ones.
    pub fn with_projection_item_cast_naming(self, naming: CastNaming) -> Self {
        match self {
            Self::Cast {
                expr,
                cast_to_type,
                naming: _,
                is_try,
            } => Self::Cast {
                // The DataFrame API looks through a whole chain of casts for a named
                // expression, so that `df.a.cast("int").cast("string")` is named `a`,
                // while SQL looks through a single cast only.
                expr: match naming {
                    CastNaming::DataFrameProjectionItem => {
                        Box::new(expr.with_projection_item_cast_naming(naming))
                    }
                    CastNaming::Cast | CastNaming::SqlProjectionItem => expr,
                },
                cast_to_type,
                naming,
                is_try,
            },
            expr => expr,
        }
    }

    /// Returns whether this expression contains an explicit `DEFAULT` column value marker
    /// within the current query scope (without crossing `QueryPlan` subquery boundaries).
    pub fn contains_default_column_value(&self) -> bool {
        match self {
            Self::DefaultColumnValue => true,
            Self::Placeholder(id) => id == DEFAULT_COLUMN_VALUE_PLACEHOLDER_ID,
            Self::Literal(_)
            | Self::UnresolvedAttribute { .. }
            | Self::UnresolvedRegex { .. }
            | Self::UnresolvedNamedLambdaVariable(_)
            | Self::ScalarSubquery { .. }
            | Self::Exists { .. }
            | Self::UnresolvedDate { .. }
            | Self::UnresolvedTime { .. }
            | Self::UnresolvedTimestamp { .. } => false,
            Self::UnresolvedStar {
                target: _,
                plan_id: _,
                wildcard_options,
            } => wildcard_options
                .replace_columns
                .as_deref()
                .is_some_and(|cols| {
                    cols.iter()
                        .any(|col| col.expression.contains_default_column_value())
                }),
            Self::UnresolvedFunction(UnresolvedFunction {
                function_name: _,
                arguments,
                named_arguments,
                is_distinct: _,
                is_user_defined_function: _,
                is_internal: _,
                ignore_nulls: _,
                filter,
                order_by,
            }) => {
                arguments.iter().any(Self::contains_default_column_value)
                    || named_arguments
                        .iter()
                        .any(|(_, expr)| expr.contains_default_column_value())
                    || filter
                        .as_deref()
                        .is_some_and(Self::contains_default_column_value)
                    || order_by.as_deref().is_some_and(|orders| {
                        orders.iter().any(SortOrder::contains_default_column_value)
                    })
            }
            Self::Alias {
                expr,
                name: _,
                metadata: _,
            }
            | Self::Cast {
                expr,
                cast_to_type: _,
                naming: _,
                is_try: _,
            }
            | Self::LambdaFunction {
                function: expr,
                arguments: _,
            }
            | Self::NamedArgument {
                key: _,
                value: expr,
            }
            | Self::InSubquery {
                expr,
                subquery: _,
                negated: _,
            }
            | Self::IsFalse(expr)
            | Self::IsNotFalse(expr)
            | Self::IsTrue(expr)
            | Self::IsNotTrue(expr)
            | Self::IsNull(expr)
            | Self::IsNotNull(expr)
            | Self::IsUnknown(expr)
            | Self::IsNotUnknown(expr)
            | Self::Table { expr }
            | Self::IdentifierClause { expr } => expr.contains_default_column_value(),
            Self::SortOrder(sort) => sort.contains_default_column_value(),
            Self::Window {
                window_function,
                window,
            } => {
                window_function.contains_default_column_value()
                    || window.contains_default_column_value()
            }
            Self::UnresolvedExtractValue { child, extraction } => {
                child.contains_default_column_value() || extraction.contains_default_column_value()
            }
            Self::UpdateFields {
                struct_expression,
                field_name: _,
                value_expression,
            } => {
                struct_expression.contains_default_column_value()
                    || value_expression
                        .as_deref()
                        .is_some_and(Self::contains_default_column_value)
            }
            Self::CommonInlineUserDefinedFunction(udf) => udf
                .arguments
                .iter()
                .any(Self::contains_default_column_value),
            Self::CallFunction {
                function_name: _,
                arguments,
            }
            | Self::Rollup(arguments)
            | Self::Cube(arguments)
            | Self::Subquery {
                plan_id: _,
                subquery_type: _,
                in_subquery_values: arguments,
                negated: _,
            } => arguments.iter().any(Self::contains_default_column_value),
            Self::GroupingSets(sets) => sets
                .iter()
                .any(|set| set.iter().any(Self::contains_default_column_value)),
            Self::InList {
                expr,
                list,
                negated: _,
            } => {
                expr.contains_default_column_value()
                    || list.iter().any(Self::contains_default_column_value)
            }
            Self::Between {
                expr,
                negated: _,
                low,
                high,
            } => {
                expr.contains_default_column_value()
                    || low.contains_default_column_value()
                    || high.contains_default_column_value()
            }
            Self::IsDistinctFrom { left, right } | Self::IsNotDistinctFrom { left, right } => {
                left.contains_default_column_value() || right.contains_default_column_value()
            }
            Self::SimilarTo {
                expr,
                pattern,
                negated: _,
                escape_char: _,
                case_insensitive: _,
            } => expr.contains_default_column_value() || pattern.contains_default_column_value(),
        }
    }
}

/// An identifier with only one part.
/// It is the raw value without quotes or escape characters.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Identifier(String);

impl From<String> for Identifier {
    fn from(s: String) -> Self {
        Self(s)
    }
}

impl From<&str> for Identifier {
    fn from(s: &str) -> Self {
        Self(s.to_string())
    }
}

impl From<Identifier> for String {
    fn from(id: Identifier) -> Self {
        id.0
    }
}

impl AsRef<str> for Identifier {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

/// An object name with potentially multiple parts.
/// Each part is a raw value without quotes or escape characters.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ObjectName(Vec<Identifier>);

impl ObjectName {
    pub fn bare(name: impl Into<Identifier>) -> Self {
        Self(vec![name.into()])
    }

    pub fn child(self, name: impl Into<Identifier>) -> Self {
        let mut names = self.0;
        names.push(name.into());
        Self(names)
    }

    pub fn parts(&self) -> &[Identifier] {
        &self.0
    }
}

impl<T, S> From<T> for ObjectName
where
    T: IntoIterator<Item = S>,
    S: Into<Identifier>,
{
    fn from(value: T) -> Self {
        Self(value.into_iter().map(|x| x.into()).collect())
    }
}

impl From<ObjectName> for Vec<String> {
    fn from(name: ObjectName) -> Self {
        name.0.into_iter().map(String::from).collect()
    }
}

/// How a cast expression is named.
///
/// A cast that is the top-level expression of a projection item keeps the name of its
/// child when the child is a named expression, but the two Spark front ends unfold a
/// chain of casts to a different depth before giving up on that rule. Anywhere else,
/// including inside another expression, a cast is named `CAST(... AS ...)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CastNaming {
    /// Name the expression `CAST(... AS ...)`.
    Cast,
    /// Keep the name of the child expression if the child is a named expression,
    /// the way `ResolveAliases` names an item of a SQL projection list.
    SqlProjectionItem,
    /// Keep the name of the innermost expression of the cast chain if it is a named
    /// expression, the way `Column.named` names an item of a DataFrame projection list.
    DataFrameProjectionItem,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SortOrder {
    pub child: Box<Expr>,
    pub direction: SortDirection,
    pub null_ordering: NullOrdering,
}

impl SortOrder {
    pub fn contains_default_column_value(&self) -> bool {
        self.child.contains_default_column_value()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SortDirection {
    Unspecified,
    Ascending,
    Descending,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum NullOrdering {
    Unspecified,
    NullsFirst,
    NullsLast,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UnresolvedFunction {
    pub function_name: ObjectName,
    /// A list of positional arguments.
    pub arguments: Vec<Expr>,
    /// A list of named arguments, which must come after positional arguments.
    pub named_arguments: Vec<(Identifier, Expr)>,
    pub is_distinct: bool,
    pub is_user_defined_function: bool,
    pub is_internal: Option<bool>,
    pub ignore_nulls: Option<bool>,
    pub filter: Option<Box<Expr>>,
    pub order_by: Option<Vec<SortOrder>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum Window {
    Named(Identifier),
    Unnamed {
        cluster_by: Vec<Expr>,
        partition_by: Vec<Expr>,
        order_by: Vec<SortOrder>,
        frame: Option<WindowFrame>,
    },
}

impl Window {
    pub fn contains_default_column_value(&self) -> bool {
        match self {
            Self::Named(_) => false,
            Self::Unnamed {
                cluster_by,
                partition_by,
                order_by,
                frame,
            } => {
                cluster_by.iter().any(Expr::contains_default_column_value)
                    || partition_by.iter().any(Expr::contains_default_column_value)
                    || order_by
                        .iter()
                        .any(SortOrder::contains_default_column_value)
                    || frame
                        .as_ref()
                        .is_some_and(WindowFrame::contains_default_column_value)
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WindowFrame {
    pub frame_type: WindowFrameType,
    pub lower: WindowFrameBoundary,
    pub upper: WindowFrameBoundary,
}

impl WindowFrame {
    pub fn contains_default_column_value(&self) -> bool {
        self.lower.contains_default_column_value() || self.upper.contains_default_column_value()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum WindowFrameType {
    Row,
    Range,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum WindowFrameBoundary {
    CurrentRow,
    UnboundedPreceding,
    UnboundedFollowing,
    Preceding(Box<Expr>),
    Following(Box<Expr>),
    /// An alternative way to specify a window frame boundary, where
    /// a negative value is a preceding boundary and a positive value is a following boundary.
    Value(Box<Expr>),
}

impl WindowFrameBoundary {
    pub fn contains_default_column_value(&self) -> bool {
        match self {
            Self::CurrentRow | Self::UnboundedPreceding | Self::UnboundedFollowing => false,
            Self::Preceding(expr) | Self::Following(expr) | Self::Value(expr) => {
                expr.contains_default_column_value()
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommonInlineUserDefinedFunction {
    pub function_name: Identifier,
    pub deterministic: bool,
    pub is_distinct: bool,
    pub arguments: Vec<Expr>,
    #[serde(flatten)]
    pub function: FunctionDefinition,
}

#[expect(clippy::enum_variant_names)]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum FunctionDefinition {
    PythonUdf {
        output_type: DataType,
        eval_type: PySparkUdfType,
        command: Vec<u8>,
        python_version: String,
        additional_includes: Vec<String>,
    },
    ScalarScalaUdf {
        payload: Vec<u8>,
        input_types: Vec<DataType>,
        output_type: DataType,
        nullable: bool,
        aggregate: bool,
    },
    JavaUdf {
        class_name: String,
        output_type: Option<DataType>,
        aggregate: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommonInlineUserDefinedTableFunction {
    pub function_name: Identifier,
    pub deterministic: bool,
    pub arguments: Vec<Expr>,
    #[serde(flatten)]
    pub function: TableFunctionDefinition,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum TableFunctionDefinition {
    PythonUdtf {
        /// The return type of the UDTF. When `None`, the UDTF uses an `analyze` static method
        /// to determine the return type dynamically at query analysis time.
        return_type: Option<DataType>,
        eval_type: PySparkUdfType,
        command: Vec<u8>,
        python_version: String,
    },
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Serialize,
    Deserialize,
    TryFromPrimitive,
    IntoPrimitive,
)]
#[serde(rename_all = "camelCase")]
#[num_enum(error_type(name = CommonError, constructor = PySparkUdfType::invalid))]
#[repr(i32)]
pub enum PySparkUdfType {
    None = 0,
    Batched = 100,
    ArrowBatched = 101,
    ScalarPandas = 200,
    GroupedMapPandas = 201,
    GroupedAggPandas = 202,
    WindowAggPandas = 203,
    ScalarPandasIter = 204,
    MapPandasIter = 205,
    CogroupedMapPandas = 206,
    MapArrowIter = 207,
    GroupedMapPandasWithState = 208,
    GroupedMapArrow = 209,
    CogroupedMapArrow = 210,
    TransformWithStatePandas = 211,
    TransformWithStatePandasInitState = 212,
    TransformWithStatePythonRow = 213,
    TransformWithStatePythonRowInitState = 214,
    GroupedMapArrowIter = 215,
    GroupedMapPandasIter = 216,
    GroupedAggPandasIter = 217,
    // Spark 4.0 Arrow-native UDF types (Arrow-in, Arrow-out — no Pandas conversion)
    ScalarArrow = 250,
    ScalarArrowIter = 251,
    GroupedAggArrow = 252,
    WindowAggArrow = 253,
    GroupedAggArrowIter = 254,
    Table = 300,
    ArrowTable = 301,
    ArrowUdtf = 302,
}

impl PySparkUdfType {
    fn invalid(v: i32) -> CommonError {
        CommonError::invalid(format!("invalid PySpark UDF type: {v}"))
    }

    pub fn is_table_function(&self) -> bool {
        matches!(
            self,
            PySparkUdfType::Table | PySparkUdfType::ArrowTable | PySparkUdfType::ArrowUdtf
        )
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UnresolvedNamedLambdaVariable {
    pub name: ObjectName,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct WildcardOptions {
    pub ilike_pattern: Option<String>,
    pub exclude_columns: Option<Vec<Identifier>>,
    pub except_columns: Option<Vec<Identifier>>,
    pub replace_columns: Option<Vec<WildcardReplaceColumn>>,
    pub rename_columns: Option<Vec<IdentifierWithAlias>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WildcardReplaceColumn {
    pub expression: Box<Expr>,
    pub column_name: Identifier,
    pub as_keyword: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IdentifierWithAlias {
    pub identifier: Identifier,
    pub alias: Identifier,
}

/// The type of subquery expression.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SubqueryType {
    In,
    Scalar,
    Exists,
}
