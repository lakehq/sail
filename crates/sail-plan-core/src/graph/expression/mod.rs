// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::data_type::Field;
use crate::graph::deferred::Deferred;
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
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub struct SortOrderExpr {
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
        order_by: Vec<SortOrderExpr>,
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
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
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
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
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
#[derive(PartialEq, Clone)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub struct FunctionSyntax {
    pub name: Vec<SymbolId>,
    pub inline_id: Option<u32>,
    pub inline_is_aggregate: bool,
    pub is_distinct: bool,
    pub is_user_defined: bool,
    pub is_internal: Option<bool>,
    pub ignore_nulls: Option<bool>,
    pub filter: Option<ExpressionId>,
    pub order_by: Vec<SortOrderExpr>,
    pub capabilities: Deferred<FunctionInvocationCapabilities>,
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
        }
    }

    /// Constructs syntax for an internal system-generated built-in call that bypasses user
    /// function shadowing.
    pub fn system(name: SymbolId, is_distinct: bool) -> Self {
        Self {
            name: alloc::vec![name],
            inline_id: None,
            inline_is_aggregate: false,
            is_distinct,
            is_user_defined: false,
            is_internal: Some(true),
            ignore_nulls: None,
            filter: None,
            order_by: Vec::new(),
            capabilities: Deferred::pending(),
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
    pub is_distinct: bool,
    pub ignore_nulls: Option<bool>,
    pub filter: Option<ExpressionId>,
    pub order_by: Vec<SortOrderExpr>,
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
    pub else_expr: Option<ExpressionId>,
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
    pub struct_expr: ExpressionId,
    pub field_path: Vec<SymbolId>,
    pub value_expr: Option<ExpressionId>,
}

/// Grouping set specification (`ROLLUP`, `CUBE`, `GROUPING SETS`).
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum GroupingSetExpr {
    Rollup(Vec<ExpressionId>),
    Cube(Vec<ExpressionId>),
    GroupingSets(Vec<Vec<ExpressionId>>),
}

/// Lambda parameter declaration.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct LambdaParam {
    pub name: Vec<SymbolId>,
    pub id: LambdaId,
    pub field: Deferred<Field>,
}

/// Higher-order lambda expression.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct LambdaExpression {
    pub parameters: Vec<LambdaParam>,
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
    GroupingSet(GroupingSetExpr),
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
    SortOrder(SortOrderExpr),
}

impl ExpressionKind {
    pub fn as_literal(&self) -> Option<TypedValue> {
        match self {
            Self::Literal(value) => Some(*value),
            _ => None,
        }
    }

    pub fn as_column(&self) -> Option<&ColumnReference> {
        match self {
            Self::Column(column) => Some(column),
            _ => None,
        }
    }

    pub fn as_unresolved_column(&self) -> Option<&UnresolvedColumn> {
        match self {
            Self::Column(ColumnReference::Unresolved(col)) => Some(col),
            _ => None,
        }
    }

    pub fn as_argument_slot(&self) -> Option<u32> {
        match self {
            Self::ArgumentSlot(slot) => Some(*slot),
            _ => None,
        }
    }

    pub fn as_unresolved_regex(&self) -> Option<(SymbolId, Option<i64>)> {
        match self {
            Self::UnresolvedRegex { pattern, plan_id } => Some((*pattern, *plan_id)),
            _ => None,
        }
    }

    pub fn as_alias(&self) -> Option<&AliasSyntax> {
        match self {
            Self::Alias(alias) => Some(alias),
            _ => None,
        }
    }

    pub fn as_function_call(&self) -> Option<&FunctionCall> {
        match self {
            Self::FunctionCall(call) => Some(call),
            _ => None,
        }
    }

    pub fn as_unary(&self) -> Option<(UnaryOperator, ExpressionId)> {
        match self {
            Self::Unary {
                operator,
                expression,
            } => Some((*operator, *expression)),
            _ => None,
        }
    }

    pub fn as_binary(&self) -> Option<(BinaryOperator, ExpressionId, ExpressionId)> {
        match self {
            Self::Binary {
                operator,
                left,
                right,
            } => Some((*operator, *left, *right)),
            _ => None,
        }
    }

    pub fn as_cast(&self) -> Option<&CastExpression> {
        match self {
            Self::Cast(cast) => Some(cast),
            _ => None,
        }
    }

    pub fn as_case(&self) -> Option<&CaseExpression> {
        match self {
            Self::Case(case) => Some(case),
            _ => None,
        }
    }

    pub fn as_in_list(&self) -> Option<&InListExpression> {
        match self {
            Self::InList(in_list) => Some(in_list),
            _ => None,
        }
    }

    pub fn as_like(&self) -> Option<&LikeExpression> {
        match self {
            Self::Like(like) => Some(like),
            _ => None,
        }
    }

    pub fn as_get_struct_field(&self) -> Option<&GetStructField> {
        match self {
            Self::GetStructField(gsf) => Some(gsf),
            _ => None,
        }
    }

    pub fn as_extract_value(&self) -> Option<(ExpressionId, ExpressionId)> {
        match self {
            Self::ExtractValue { child, extraction } => Some((*child, *extraction)),
            _ => None,
        }
    }

    pub fn as_outer_reference(&self) -> Option<AttributeId> {
        match self {
            Self::OuterReference { attribute } => Some(*attribute),
            _ => None,
        }
    }

    pub fn as_in_subquery(&self) -> Option<(ExpressionId, RelationId, bool)> {
        match self {
            Self::InSubquery {
                expression,
                subquery,
                negated,
            } => Some((*expression, *subquery, *negated)),
            _ => None,
        }
    }

    pub fn is_correlated_or_subquery(&self) -> bool {
        matches!(
            self,
            Self::OuterReference { .. }
                | Self::ScalarSubquery { .. }
                | Self::Exists { .. }
                | Self::InSubquery { .. }
        )
    }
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

    /// Returns whether this expression is a surface syntax form that must be removed before
    /// `Desugared` holds.
    pub fn is_surface_syntax(&self) -> bool {
        matches!(
            self.kind,
            ExpressionKind::Alias(_)
                | ExpressionKind::MultiAlias(_)
                | ExpressionKind::Between(_)
                | ExpressionKind::SubqueryRef { .. }
                | ExpressionKind::UnresolvedRegex { .. }
                | ExpressionKind::Placeholder { .. }
                | ExpressionKind::IdentifierClause { .. }
                | ExpressionKind::UnresolvedTemporal { .. }
                | ExpressionKind::SortOrder(_)
        )
    }

    /// Pushes any direct subquery `RelationId` references owned by this expression onto `stack`.
    pub fn push_subquery_relations(&self, stack: &mut Vec<RelationId>) {
        match &self.kind {
            ExpressionKind::ScalarSubquery { subquery }
            | ExpressionKind::Exists { subquery, .. }
            | ExpressionKind::InSubquery { subquery, .. } => stack.push(*subquery),
            ExpressionKind::TableArgument { relation } => stack.push(*relation),
            _ => {}
        }
    }

    /// Pushes all direct child expression IDs onto `stack`.
    pub fn push_children(&self, stack: &mut Vec<ExpressionId>) {
        match &self.kind {
            ExpressionKind::Literal(_)
            | ExpressionKind::Column(_)
            | ExpressionKind::OuterReference { .. }
            | ExpressionKind::LambdaVariable { .. }
            | ExpressionKind::ScalarSubquery { .. }
            | ExpressionKind::Exists { .. }
            | ExpressionKind::Wildcard { .. }
            | ExpressionKind::TableArgument { .. }
            | ExpressionKind::ArgumentSlot(_)
            | ExpressionKind::UnresolvedRegex { .. }
            | ExpressionKind::Placeholder { .. }
            | ExpressionKind::DefaultColumnValue
            | ExpressionKind::UnresolvedTemporal { .. } => {}
            ExpressionKind::Unary { expression, .. } => stack.push(*expression),
            ExpressionKind::Binary { left, right, .. } => {
                stack.push(*left);
                stack.push(*right);
            }
            ExpressionKind::Cast(cast) => stack.push(cast.expression),
            ExpressionKind::Case(case) => {
                if let Some(operand) = case.operand {
                    stack.push(operand);
                }
                for &(when_expr, then_expr) in &case.when_then {
                    stack.push(when_expr);
                    stack.push(then_expr);
                }
                if let Some(else_expr) = case.else_expr {
                    stack.push(else_expr);
                }
            }
            ExpressionKind::InList(in_list) => {
                stack.push(in_list.expression);
                for &item in &in_list.list {
                    stack.push(item);
                }
            }
            ExpressionKind::Like(like) => {
                stack.push(like.expression);
                stack.push(like.pattern);
            }
            ExpressionKind::GetStructField(get) => stack.push(get.expression),
            ExpressionKind::ExtractValue { child, extraction } => {
                stack.push(*child);
                stack.push(*extraction);
            }
            ExpressionKind::UpdateFields(update) => {
                stack.push(update.struct_expr);
                if let Some(value) = update.value_expr {
                    stack.push(value);
                }
            }
            ExpressionKind::FunctionCall(call) => {
                for argument in &call.arguments {
                    stack.push(argument.expression);
                }
                if let Some(filter) = call.filter {
                    stack.push(filter);
                }
                for order in &call.order_by {
                    stack.push(order.expression);
                }
                if let Deferred::Pending(syntax) = &call.function {
                    if let Some(filter) = syntax.filter {
                        stack.push(filter);
                    }
                    for order in &syntax.order_by {
                        stack.push(order.expression);
                    }
                }
            }
            ExpressionKind::Window(window) => {
                stack.push(window.function);
                push_window_spec_children(&window.spec, stack);
            }
            ExpressionKind::Lambda(lambda) => stack.push(lambda.body),
            ExpressionKind::GroupingSet(grouping) => match grouping {
                GroupingSetExpr::Rollup(items) | GroupingSetExpr::Cube(items) => {
                    for &item in items {
                        stack.push(item);
                    }
                }
                GroupingSetExpr::GroupingSets(sets) => {
                    for set in sets {
                        for &item in set {
                            stack.push(item);
                        }
                    }
                }
            },
            ExpressionKind::InSubquery { expression, .. } => stack.push(*expression),
            ExpressionKind::Alias(alias) => stack.push(alias.expression),
            ExpressionKind::MultiAlias(alias) => stack.push(alias.expression),
            ExpressionKind::Between(between) => {
                stack.push(between.expression);
                stack.push(between.low);
                stack.push(between.high);
            }
            ExpressionKind::SubqueryRef { in_values, .. } => {
                for &value in in_values {
                    stack.push(value);
                }
            }
            ExpressionKind::IdentifierClause { expression } => stack.push(*expression),
            ExpressionKind::SortOrder(order) => stack.push(order.expression),
        }
    }

    /// Pushes direct children onto a post-order work stack in reverse order so the first child
    /// is visited first. Returns `ConstraintViolation` on surface syntax unless `allow_surface_syntax` is true.
    pub fn push_children_post_order(
        &self,
        stack: &mut Vec<(ExpressionId, bool)>,
        allow_surface_syntax: bool,
    ) -> PlanResult<()> {
        if !allow_surface_syntax && self.is_surface_syntax() {
            return Err(PlanError::ConstraintViolation {
                origin: self.origin,
            });
        }
        let mut children = Vec::new();
        self.push_children(&mut children);
        let count = children.len();
        for i in 0..count {
            stack.push((children[count - 1 - i], false));
        }
        Ok(())
    }

    /// Remaps every direct child `ExpressionId` in place using `(from, to)` replacement pairs.
    pub fn remap_children_from_pairs(&mut self, pairs: &[(ExpressionId, ExpressionId)]) {
        if pairs.is_empty() {
            return;
        }
        match &mut self.kind {
            ExpressionKind::Literal(_)
            | ExpressionKind::Column(_)
            | ExpressionKind::OuterReference { .. }
            | ExpressionKind::LambdaVariable { .. }
            | ExpressionKind::ScalarSubquery { .. }
            | ExpressionKind::Exists { .. }
            | ExpressionKind::Wildcard { .. }
            | ExpressionKind::TableArgument { .. }
            | ExpressionKind::ArgumentSlot(_)
            | ExpressionKind::UnresolvedRegex { .. }
            | ExpressionKind::Placeholder { .. }
            | ExpressionKind::DefaultColumnValue
            | ExpressionKind::UnresolvedTemporal { .. } => {}
            ExpressionKind::Unary { expression, .. } => {
                *expression = lookup_expr_pair(pairs, *expression);
            }
            ExpressionKind::Binary { left, right, .. } => {
                *left = lookup_expr_pair(pairs, *left);
                *right = lookup_expr_pair(pairs, *right);
            }
            ExpressionKind::Cast(cast) => {
                cast.expression = lookup_expr_pair(pairs, cast.expression);
            }
            ExpressionKind::Case(case) => {
                if let Some(operand) = &mut case.operand {
                    *operand = lookup_expr_pair(pairs, *operand);
                }
                remap_expr_pair_slice(case.when_then.as_mut_slice(), pairs);
                if let Some(else_expr) = &mut case.else_expr {
                    *else_expr = lookup_expr_pair(pairs, *else_expr);
                }
            }
            ExpressionKind::InList(in_list) => {
                in_list.expression = lookup_expr_pair(pairs, in_list.expression);
                remap_expr_id_slice(in_list.list.as_mut_slice(), pairs);
            }
            ExpressionKind::Like(like) => {
                like.expression = lookup_expr_pair(pairs, like.expression);
                like.pattern = lookup_expr_pair(pairs, like.pattern);
            }
            ExpressionKind::GetStructField(get) => {
                get.expression = lookup_expr_pair(pairs, get.expression);
            }
            ExpressionKind::ExtractValue { child, extraction } => {
                *child = lookup_expr_pair(pairs, *child);
                *extraction = lookup_expr_pair(pairs, *extraction);
            }
            ExpressionKind::UpdateFields(update) => {
                update.struct_expr = lookup_expr_pair(pairs, update.struct_expr);
                if let Some(value) = &mut update.value_expr {
                    *value = lookup_expr_pair(pairs, *value);
                }
            }
            ExpressionKind::FunctionCall(call) => {
                remap_call_arg_slice(call.arguments.as_mut_slice(), pairs);
                if let Some(filter) = &mut call.filter {
                    *filter = lookup_expr_pair(pairs, *filter);
                }
                remap_sort_order_slice(call.order_by.as_mut_slice(), pairs);
                if let Deferred::Pending(syntax) = &mut call.function {
                    if let Some(filter) = &mut syntax.filter {
                        *filter = lookup_expr_pair(pairs, *filter);
                    }
                    remap_sort_order_slice(syntax.order_by.as_mut_slice(), pairs);
                }
            }
            ExpressionKind::Window(window) => {
                window.function = lookup_expr_pair(pairs, window.function);
                remap_window_spec_children(&mut window.spec, pairs);
            }
            ExpressionKind::Lambda(lambda) => {
                lambda.body = lookup_expr_pair(pairs, lambda.body);
            }
            ExpressionKind::GroupingSet(grouping) => match grouping {
                GroupingSetExpr::Rollup(items) | GroupingSetExpr::Cube(items) => {
                    remap_expr_id_slice(items.as_mut_slice(), pairs);
                }
                GroupingSetExpr::GroupingSets(sets) => {
                    let mut i = 0usize;
                    while i < sets.len() {
                        remap_expr_id_slice(sets[i].as_mut_slice(), pairs);
                        i += 1;
                    }
                }
            },
            ExpressionKind::InSubquery { expression, .. } => {
                *expression = lookup_expr_pair(pairs, *expression);
            }
            ExpressionKind::Alias(alias) => {
                alias.expression = lookup_expr_pair(pairs, alias.expression);
            }
            ExpressionKind::MultiAlias(alias) => {
                alias.expression = lookup_expr_pair(pairs, alias.expression);
            }
            ExpressionKind::Between(between) => {
                between.expression = lookup_expr_pair(pairs, between.expression);
                between.low = lookup_expr_pair(pairs, between.low);
                between.high = lookup_expr_pair(pairs, between.high);
            }
            ExpressionKind::SubqueryRef { in_values, .. } => {
                remap_expr_id_slice(in_values.as_mut_slice(), pairs);
            }
            ExpressionKind::IdentifierClause { expression } => {
                *expression = lookup_expr_pair(pairs, *expression);
            }
            ExpressionKind::SortOrder(order) => {
                order.expression = lookup_expr_pair(pairs, order.expression);
            }
        }
    }
}

fn remap_expr_id_slice(items: &mut [ExpressionId], pairs: &[(ExpressionId, ExpressionId)]) {
    let mut i = 0usize;
    while i < items.len() {
        items[i] = lookup_expr_pair(pairs, items[i]);
        i += 1;
    }
}

fn remap_expr_pair_slice(
    items: &mut [(ExpressionId, ExpressionId)],
    pairs: &[(ExpressionId, ExpressionId)],
) {
    let mut i = 0usize;
    while i < items.len() {
        let (a, b) = items[i];
        items[i] = (lookup_expr_pair(pairs, a), lookup_expr_pair(pairs, b));
        i += 1;
    }
}

fn remap_call_arg_slice(items: &mut [CallArgument], pairs: &[(ExpressionId, ExpressionId)]) {
    let mut i = 0usize;
    while i < items.len() {
        items[i].expression = lookup_expr_pair(pairs, items[i].expression);
        i += 1;
    }
}

fn remap_sort_order_slice(items: &mut [SortOrderExpr], pairs: &[(ExpressionId, ExpressionId)]) {
    let mut i = 0usize;
    while i < items.len() {
        items[i].expression = lookup_expr_pair(pairs, items[i].expression);
        i += 1;
    }
}

fn lookup_expr_pair(pairs: &[(ExpressionId, ExpressionId)], id: ExpressionId) -> ExpressionId {
    let mut i = 0usize;
    while i < pairs.len() {
        if pairs[i].0 == id {
            return pairs[i].1;
        }
        i += 1;
    }
    id
}

fn remap_window_spec_children(spec: &mut WindowSpec, pairs: &[(ExpressionId, ExpressionId)]) {
    if let WindowSpec::Inline {
        cluster_by,
        partition_by,
        order_by,
        frame,
    } = spec
    {
        remap_expr_id_slice(cluster_by.as_mut_slice(), pairs);
        remap_expr_id_slice(partition_by.as_mut_slice(), pairs);
        remap_sort_order_slice(order_by.as_mut_slice(), pairs);
        if let Some(frame) = frame {
            remap_window_boundary_children(&mut frame.lower, pairs);
            remap_window_boundary_children(&mut frame.upper, pairs);
        }
    }
}

fn remap_window_boundary_children(
    boundary: &mut WindowFrameBoundary,
    pairs: &[(ExpressionId, ExpressionId)],
) {
    match boundary {
        WindowFrameBoundary::Preceding(id)
        | WindowFrameBoundary::Following(id)
        | WindowFrameBoundary::Value(id) => {
            *id = lookup_expr_pair(pairs, *id);
        }
        WindowFrameBoundary::UnboundedPreceding
        | WindowFrameBoundary::CurrentRow
        | WindowFrameBoundary::UnboundedFollowing => {}
    }
}

pub(crate) fn push_window_spec_children(spec: &WindowSpec, stack: &mut Vec<ExpressionId>) {
    if let WindowSpec::Inline {
        cluster_by,
        partition_by,
        order_by,
        frame,
    } = spec
    {
        for &item in cluster_by {
            stack.push(item);
        }
        for &item in partition_by {
            stack.push(item);
        }
        for order in order_by {
            stack.push(order.expression);
        }
        if let Some(frame) = frame {
            push_window_boundary_children(frame.lower, stack);
            push_window_boundary_children(frame.upper, stack);
        }
    }
}

fn push_window_boundary_children(boundary: WindowFrameBoundary, stack: &mut Vec<ExpressionId>) {
    match boundary {
        WindowFrameBoundary::Preceding(id)
        | WindowFrameBoundary::Following(id)
        | WindowFrameBoundary::Value(id) => stack.push(id),
        WindowFrameBoundary::UnboundedPreceding
        | WindowFrameBoundary::CurrentRow
        | WindowFrameBoundary::UnboundedFollowing => {}
    }
}
