// SPDX-License-Identifier: Apache-2.0

pub(crate) mod fragment;
mod ops;
#[cfg(not(lean))]
mod remap;

use alloc::vec;
use alloc::vec::Vec;

use crate::graph::data_type::Field;
use crate::graph::deferred::Deferred;
pub(crate) use crate::graph::expression::ops::push_window_spec_children;
use crate::graph::id::{
    AttributeId, DataTypeId, ExpressionId, FunctionId, InputIndex, LambdaId, RelationId, SiteId,
    SymbolId,
};
use crate::graph::metadata::Metadata;
use crate::graph::origin::Origin;
use crate::graph::value::TypedValue;

/// Physical column slot identifying a child input and column position.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub struct InputSlot {
    pub input: InputIndex,
    pub position: u32,
}

/// Unresolved column name syntax preserved until analysis.
#[derive(PartialEq, Clone)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub struct UnresolvedColumn {
    pub qualifier: Vec<SymbolId>,
    pub name: SymbolId,
    pub plan_id: Option<i64>,
    pub is_metadata_column: bool,
    pub resolved_index: Option<usize>,
}

/// Column reference lifecycle: unresolved syntax, resolved attribute identity, and bound physical slot.
#[derive(PartialEq, Clone)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub enum ColumnReference {
    Unresolved(UnresolvedColumn),
    Resolved(AttributeId),
    Bound {
        attribute: AttributeId,
        slot: InputSlot,
    },
}

/// Unary expression operator.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub enum UnaryOperator {
    Not,
    Negate,
    BitwiseNot,
    IsNull,
    IsNotNull,
    IsTrue,
    IsNotTrue,
    IsFalse,
    IsNotFalse,
    IsUnknown,
    IsNotUnknown,
}

/// Binary expression operator.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub enum BinaryOperator {
    Equal,
    NotEqual,
    LessThan,
    LessThanOrEqual,
    GreaterThan,
    GreaterThanOrEqual,
    Add,
    Subtract,
    Multiply,
    Divide,
    Modulo,
    And,
    Or,
    IsDistinctFrom,
    IsNotDistinctFrom,
    BitwiseAnd,
    BitwiseOr,
    BitwiseXor,
    BitwiseShiftLeft,
    BitwiseShiftRight,
    StringConcat,
    RegexMatch,
    RegexNotMatch,
}

/// Groups binary operators by their operand and result type rules.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum BinaryOperatorKind {
    Logical,
    Comparison,
    NullSafeComparison,
    Arithmetic,
    Bitwise,
    StringConcat,
    Regex,
}

impl BinaryOperator {
    pub fn kind(self) -> BinaryOperatorKind {
        match self {
            Self::And | Self::Or => BinaryOperatorKind::Logical,
            Self::Equal
            | Self::NotEqual
            | Self::LessThan
            | Self::LessThanOrEqual
            | Self::GreaterThan
            | Self::GreaterThanOrEqual => BinaryOperatorKind::Comparison,
            Self::IsDistinctFrom | Self::IsNotDistinctFrom => {
                BinaryOperatorKind::NullSafeComparison
            }
            Self::Add | Self::Subtract | Self::Multiply | Self::Divide | Self::Modulo => {
                BinaryOperatorKind::Arithmetic
            }
            Self::BitwiseAnd
            | Self::BitwiseOr
            | Self::BitwiseXor
            | Self::BitwiseShiftLeft
            | Self::BitwiseShiftRight => BinaryOperatorKind::Bitwise,
            Self::StringConcat => BinaryOperatorKind::StringConcat,
            Self::RegexMatch | Self::RegexNotMatch => BinaryOperatorKind::Regex,
        }
    }
}

/// Cast expression naming mode preserved independently of ANSI mode.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum CastNaming {
    Cast,
    SqlProjectionItem,
    DataFrameProjectionItem,
    ByName,
}

/// Cast expression retaining target type, naming mode, and `is_try` flag.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct CastExpression {
    pub expression: ExpressionId,
    pub target_type: DataTypeId,
    pub naming: CastNaming,
    pub is_try: bool,
}

/// Sort key expression with direction and null ordering.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct SortOrderExpression {
    pub expression: ExpressionId,
    pub ascending: bool,
    pub nulls_first: bool,
    pub explicit_direction: bool,
    pub explicit_nulls: bool,
}

/// Window frame kind.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub enum WindowFrameKind {
    Rows,
    Range,
}

/// Window frame boundary specification.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub enum WindowFrameBoundary {
    UnboundedPreceding,
    CurrentRow,
    UnboundedFollowing,
    Preceding(ExpressionId),
    Following(ExpressionId),
    Value(ExpressionId),
}

/// Window frame specification.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub struct WindowFrame {
    pub kind: WindowFrameKind,
    pub lower: WindowFrameBoundary,
    pub upper: WindowFrameBoundary,
}

/// Window specification (either named reference or inline specification).
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum WindowSpec {
    Named(SymbolId),
    Inline {
        cluster_by: Vec<ExpressionId>,
        partition_by: Vec<ExpressionId>,
        order_by: Vec<SortOrderExpression>,
        frame: Option<WindowFrame>,
    },
}

/// Window expression pairing a function expression with a window specification.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct WindowExpression {
    pub function: ExpressionId,
    pub spec: WindowSpec,
}

/// Relational output shape discovered for generator functions before desugaring.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub enum GeneratorOutputShape {
    None,
    SingleColumn,
    PosExplode,
    Inline,
    VariantExplode,
    Stack,
    TimeWindow,
    JsonTuple,
}

/// Higher-order lambda parameter inference signature discovered before type checking.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum HigherOrderSignature {
    None,
    TransformOrFilter,
    ExistsOrForall,
    ArraySort,
    ZipWith,
    Aggregate,
    MapKv,
    MapZipWith,
}

/// Invocation capabilities discovered for a pending function call before desugaring.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct FunctionInvocationCapabilities {
    pub is_scalar: bool,
    pub is_aggregate: bool,
    pub is_window: bool,
    pub aggregate_as_window: bool,
    pub is_generator: bool,
    pub is_outer_generator: bool,
    pub generator_shape: GeneratorOutputShape,
    pub higher_order_signature: HigherOrderSignature,
    pub is_volatile: bool,
    pub foldable_at_plan_time: bool,
    pub produces_map: bool,
    pub preserves_child_map_shape: bool,
    pub target_handle: Option<u32>,
}

impl FunctionInvocationCapabilities {
    pub const fn unknown() -> Self {
        Self {
            is_scalar: false,
            is_aggregate: false,
            is_window: false,
            aggregate_as_window: false,
            is_generator: false,
            is_outer_generator: false,
            generator_shape: GeneratorOutputShape::None,
            higher_order_signature: HigherOrderSignature::None,
            is_volatile: false,
            foldable_at_plan_time: false,
            produces_map: false,
            preserves_child_map_shape: false,
            target_handle: None,
        }
    }
}

/// Unresolved function call syntax preserved until function resolution.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct FunctionSyntax {
    pub name: Vec<SymbolId>,
    pub inline_id: Option<u32>,
    pub inline_is_aggregate: bool,
    pub is_distinct: bool,
    pub is_user_defined: bool,
    pub is_internal: Option<bool>,
    pub ignore_nulls: Option<bool>,
    pub filter: Option<ExpressionId>,
    pub order_by: Vec<SortOrderExpression>,
    pub capabilities: Deferred<FunctionInvocationCapabilities>,
    pub output_field_names: Vec<SymbolId>,
}

impl FunctionSyntax {
    pub fn simple(name: Vec<SymbolId>, is_distinct: bool) -> Self {
        Self {
            name,
            inline_id: None,
            inline_is_aggregate: false,
            is_distinct,
            is_user_defined: false,
            is_internal: None,
            ignore_nulls: None,
            filter: None,
            order_by: Vec::new(),
            capabilities: Deferred::pending(),
            output_field_names: Vec::new(),
        }
    }

    /// Constructs syntax for an internal system-generated built-in call that bypasses user
    /// function shadowing.
    pub fn system(name: SymbolId, is_distinct: bool) -> Self {
        Self {
            name: vec![name],
            inline_id: None,
            inline_is_aggregate: false,
            is_distinct,
            is_user_defined: false,
            is_internal: Some(true),
            ignore_nulls: None,
            filter: None,
            order_by: Vec::new(),
            capabilities: Deferred::pending(),
            output_field_names: Vec::new(),
        }
    }
}

/// Argument slot in a function call.
#[derive(Clone, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub struct CallArgument {
    pub name: Option<SymbolId>,
    pub expression: ExpressionId,
}

/// Function call using one variant throughout resolution.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct FunctionCall {
    pub site: SiteId,
    pub function: Deferred<FunctionId, FunctionSyntax>,
    pub arguments: Vec<CallArgument>,
    pub argument_constants: Vec<Option<TypedValue>>,
    pub argument_metadata: Vec<Option<Metadata>>,
    pub is_distinct: bool,
    pub ignore_nulls: Option<bool>,
    pub filter: Option<ExpressionId>,
    pub order_by: Vec<SortOrderExpression>,
}

/// Surface alias syntax desugared during analysis.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct AliasSyntax {
    pub expression: ExpressionId,
    pub name: SymbolId,
    pub metadata: Option<Metadata>,
}

/// Surface multi-alias syntax (`AS (a, b)`) desugared during analysis.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct MultiAliasSyntax {
    pub expression: ExpressionId,
    pub names: Vec<SymbolId>,
    pub metadata: Option<Metadata>,
}

/// Surface `BETWEEN` syntax rewritten to comparisons during desugaring.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct BetweenSyntax {
    pub expression: ExpressionId,
    pub low: ExpressionId,
    pub high: ExpressionId,
    pub negated: bool,
}

/// `CASE [operand] WHEN ... THEN ... [ELSE ...] END` expression.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct CaseExpression {
    pub operand: Option<ExpressionId>,
    pub when_then: Vec<(ExpressionId, ExpressionId)>,
    pub else_expression: Option<ExpressionId>,
}

/// `expr [NOT] IN (e1, e2, ...)` list membership expression.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct InListExpression {
    pub expression: ExpressionId,
    pub list: Vec<ExpressionId>,
    pub negated: bool,
}

/// Pattern matching expression (`LIKE`, `ILIKE`, `SIMILAR TO`).
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct LikeExpression {
    pub expression: ExpressionId,
    pub pattern: ExpressionId,
    pub negated: bool,
    pub escape_char: Option<u32>,
    pub case_insensitive: bool,
    pub is_similar_to: bool,
}

/// Resolved struct field access by position.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct GetStructField {
    pub expression: ExpressionId,
    pub field_index: u32,
    pub field_name: SymbolId,
}

/// Struct field update or drop (`withField` / `dropFields`).
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct UpdateFields {
    pub struct_expression: ExpressionId,
    pub field_path: Vec<SymbolId>,
    pub value_expression: Option<ExpressionId>,
}

/// Grouping set specification (`ROLLUP`, `CUBE`, `GROUPING SETS`).
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum GroupingSetExpression {
    Rollup(Vec<ExpressionId>),
    Cube(Vec<ExpressionId>),
    GroupingSets(Vec<Vec<ExpressionId>>),
}

/// Lambda parameter declaration.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct LambdaParameter {
    pub name: Vec<SymbolId>,
    pub id: LambdaId,
    pub field: Deferred<Field>,
}

/// Higher-order lambda expression.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct LambdaExpression {
    pub parameters: Vec<LambdaParameter>,
    pub body: ExpressionId,
}

/// Kind of subquery reference inside `WithRelations`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum SubqueryRefKind {
    In,
    Scalar,
    Exists,
}

/// Kind of unresolved temporal string literal (`DATE '...'`, `TIME '...'`, `TIMESTAMP '...'`).
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum TemporalLiteralKind {
    Date,
    Time,
    TimestampDefault,
    TimestampLtz,
    TimestampNtz,
}

/// Wildcard column replacement (`* REPLACE (expr AS col)`).
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct WildcardReplaceColumn {
    pub expression: ExpressionId,
    pub column_name: SymbolId,
    pub as_keyword: bool,
}

/// Wildcard modifier options (`ILIKE`, `EXCLUDE`, `EXCEPT`, `REPLACE`, `RENAME`).
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, Default, PartialEq, Eq))]
pub struct WildcardOptions {
    pub ilike_pattern: Option<SymbolId>,
    pub exclude_columns: Option<Vec<SymbolId>>,
    pub except_columns: Option<Vec<SymbolId>>,
    pub replace_columns: Option<Vec<WildcardReplaceColumn>>,
    pub rename_columns: Option<Vec<(SymbolId, SymbolId)>>,
}

/// Projection item slot in a `Project` relation.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum SelectItem {
    Expression {
        expression: ExpressionId,
        alias: Option<SymbolId>,
        metadata: Option<Metadata>,
    },
    Wildcard {
        qualifier: Vec<SymbolId>,
        plan_id: Option<i64>,
        options: WildcardOptions,
    },
    Regex {
        pattern: SymbolId,
        plan_id: Option<i64>,
    },
}

/// Expression properties tracked for safe optimization and pushdown.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ExpressionProperties {
    pub volatile: bool,
    pub fallible: bool,
    pub constant: bool,
}

impl ExpressionProperties {
    /// Combines the properties of two inputs before accounting for the operator itself.
    pub fn combine(self, other: Self) -> Self {
        Self {
            volatile: self.volatile || other.volatile,
            fallible: self.fallible || other.fallible,
            constant: self.constant && other.constant,
        }
    }

    pub const fn pure_total() -> Self {
        Self {
            volatile: false,
            fallible: false,
            constant: false,
        }
    }

    pub const fn constant_total() -> Self {
        Self {
            volatile: false,
            fallible: false,
            constant: true,
        }
    }
}

/// Closed set of expression forms in a `PlanGraph`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum ExpressionKind {
    Literal(TypedValue),
    Column(ColumnReference),
    OuterReference {
        attribute: AttributeId,
    },
    Unary {
        operator: UnaryOperator,
        expression: ExpressionId,
    },
    Binary {
        operator: BinaryOperator,
        left: ExpressionId,
        right: ExpressionId,
    },
    Cast(CastExpression),
    Case(CaseExpression),
    InList(InListExpression),
    Like(LikeExpression),
    GetStructField(GetStructField),
    ExtractValue {
        child: ExpressionId,
        extraction: ExpressionId,
    },
    UpdateFields(UpdateFields),
    FunctionCall(FunctionCall),
    Window(WindowExpression),
    Lambda(LambdaExpression),
    LambdaVariable {
        name: Vec<SymbolId>,
        id: Option<LambdaId>,
    },
    GroupingSet(GroupingSetExpression),
    ScalarSubquery {
        subquery: RelationId,
    },
    Exists {
        subquery: RelationId,
        negated: bool,
    },
    InSubquery {
        expression: ExpressionId,
        subquery: RelationId,
        negated: bool,
    },
    Wildcard {
        qualifier: Vec<SymbolId>,
        options: Option<WildcardOptions>,
    },
    TableArgument {
        relation: RelationId,
    },
    ArgumentSlot(u32),
    // Surface syntax forms lowered during analysis.
    Alias(AliasSyntax),
    MultiAlias(MultiAliasSyntax),
    Between(BetweenSyntax),
    SubqueryRef {
        plan_id: i64,
        kind: SubqueryRefKind,
        in_values: Vec<ExpressionId>,
        negated: bool,
    },
    UnresolvedRegex {
        pattern: SymbolId,
        plan_id: Option<i64>,
    },
    Placeholder {
        name: SymbolId,
    },
    DefaultColumnValue,
    IdentifierClause {
        expression: ExpressionId,
    },
    UnresolvedTemporal {
        kind: TemporalLiteralKind,
        value: SymbolId,
    },
    SortOrder(SortOrderExpression),
}

/// Expression arena entry.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Expression {
    pub kind: ExpressionKind,
    pub field: Deferred<Field>,
    pub properties: Deferred<ExpressionProperties>,
    pub origin: Origin,
}

impl Expression {
    pub fn new(kind: ExpressionKind, origin: Origin) -> Self {
        Self {
            kind,
            field: Deferred::pending(),
            properties: Deferred::pending(),
            origin,
        }
    }
}
