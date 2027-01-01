// SPDX-License-Identifier: Apache-2.0

use std::cmp::Ordering;

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::functions::core::getfield::GetFieldFunc;
use datafusion::functions::math::nans::IsNanFunc;
use datafusion::functions::string::starts_with::StartsWithFunc;
use datafusion_common::ScalarValue;
use datafusion_expr::utils::split_binary;
use datafusion_expr::{BinaryExpr, Expr, Operator};
use ordered_float::OrderedFloat;
use serde::{Deserialize, Serialize};

use crate::spec::manifest_list::FieldSummary;
use crate::spec::{
    DataFile, Literal, PartitionSpec, PrimitiveLiteral, PrimitiveType, Schema, Transform, Type,
};
use crate::utils::conversions::scalar_to_primitive_literal;
use crate::utils::transform::apply_transform;

/// Possible SQL outcomes for rows in a file or manifest. Missing evidence widens
/// this set; only absence of TRUE permits pruning.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Truth(u8);

impl Truth {
    const TRUE: Self = Self(1);
    const FALSE: Self = Self(2);
    const NULL: Self = Self(4);
    const UNKNOWN: Self = Self(7);

    pub(crate) fn may_match(self) -> bool {
        self.0 & 1 != 0
    }
    pub(crate) fn all_match(self) -> bool {
        self == Self::TRUE
    }

    fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }
    fn intersect(self, other: Self) -> Self {
        Self(self.0 & other.0)
    }
    fn not(self) -> Self {
        Self(((self.0 & 1) << 1) | ((self.0 & 2) >> 1) | (self.0 & 4))
    }
    /// Widen a necessary condition `Q` (`P => Q`) into possible outcomes of `P`:
    /// `Q = TRUE` permits `P` to be `TRUE` or `FALSE`, while `Q = FALSE` forces `FALSE`
    /// and `Q = NULL` forces `NULL`.
    fn necessary(self) -> Self {
        Self(self.0 | if self.0 & 1 != 0 { 2 } else { 0 })
    }
    fn boolean(value: bool) -> Self {
        if value { Self::TRUE } else { Self::FALSE }
    }

    fn combine(self, other: Self, and: bool) -> Self {
        let mut result = Self(0);
        for a in [Self::TRUE, Self::FALSE, Self::NULL] {
            for b in [Self::TRUE, Self::FALSE, Self::NULL] {
                if self.0 & a.0 == 0 || other.0 & b.0 == 0 {
                    continue;
                }
                let value = if and {
                    if a == Self::FALSE || b == Self::FALSE {
                        Self::FALSE
                    } else if a == Self::NULL || b == Self::NULL {
                        Self::NULL
                    } else {
                        Self::TRUE
                    }
                } else if a == Self::TRUE || b == Self::TRUE {
                    Self::TRUE
                } else if a == Self::NULL || b == Self::NULL {
                    Self::NULL
                } else {
                    Self::FALSE
                };
                result = result.union(value);
            }
        }
        result
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub(crate) enum Predicate {
    Unknown,
    Constant(Option<bool>),
    // Keep IN lists and scan filter conjunctions shallow when serialized to workers.
    And(Vec<Self>),
    Or(Vec<Self>),
    Not(Box<Self>),
    IsTrue(Box<Self>),
    IsNull(Box<Self>),
    /// Necessary-only approximation (`P => inner`): can prune files/manifests when
    /// `inner` cannot match, but never proves `all_match` or claims exact pushdown.
    Necessary(Box<Self>),
    /// Simplified `CASE cond WHEN true THEN then_value ELSE NULL END` (e.g. `col LIKE '%'`).
    CaseTrue {
        cond: Box<Self>,
        then_value: bool,
    },
    Leaf {
        id: i32,
        primitive: PrimitiveType,
        operation: Operation,
        #[serde(default)]
        nested: bool,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub(crate) enum Operation {
    Eq(#[serde(with = "crate::utils::literal_serde")] PrimitiveLiteral),
    Lt(#[serde(with = "crate::utils::literal_serde")] PrimitiveLiteral),
    LtEq(#[serde(with = "crate::utils::literal_serde")] PrimitiveLiteral),
    Gt(#[serde(with = "crate::utils::literal_serde")] PrimitiveLiteral),
    GtEq(#[serde(with = "crate::utils::literal_serde")] PrimitiveLiteral),
    IsNull,
    IsNan,
    StartsWith(String),
}

impl Predicate {
    pub(crate) fn conjunction(schema: &Schema, filters: &[Expr]) -> Self {
        Self::And(filters.iter().map(|expr| Self::new(schema, expr)).collect())
    }

    pub(crate) fn new(schema: &Schema, expr: &Expr) -> Self {
        match expr {
            Expr::Alias(alias) => Self::new(schema, &alias.expr),
            Expr::Literal(ScalarValue::Boolean(value), _) => Self::Constant(*value),
            Expr::Literal(value, _) if value.is_null() => Self::Constant(None),
            Expr::BinaryExpr(binary) if matches!(binary.op, Operator::And | Operator::Or) => {
                // Keep associative chains shallow when sending filters to workers.
                let predicates = split_binary(expr, binary.op)
                    .into_iter()
                    .map(|child| Self::new(schema, child))
                    .collect();
                if binary.op == Operator::And {
                    Self::And(predicates)
                } else {
                    Self::Or(predicates)
                }
            }
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
                let (field, scalar, op) = if let (Some(field), Expr::Literal(value, _)) =
                    (source_field(schema, left), right.as_ref())
                {
                    (field, value, *op)
                } else if let (Expr::Literal(value, _), Some(field), Some(op)) =
                    (left.as_ref(), source_field(schema, right), op.swap())
                {
                    (field, value, op)
                } else {
                    return Self::Unknown;
                };
                let Type::Primitive(primitive) = field.field_type.as_ref() else {
                    return Self::Unknown;
                };
                if scalar.is_null() {
                    return match op {
                        Operator::IsNotDistinctFrom => {
                            Self::schema_leaf(schema, field.id, primitive, Operation::IsNull)
                        }
                        Operator::IsDistinctFrom => {
                            Self::schema_leaf(schema, field.id, primitive, Operation::IsNull)
                                .negate()
                        }
                        Operator::Eq
                        | Operator::NotEq
                        | Operator::Lt
                        | Operator::LtEq
                        | Operator::Gt
                        | Operator::GtEq => Self::Constant(None),
                        _ => Self::Unknown,
                    };
                }
                let value = match predicate_scalar_to_literal(scalar, &field.field_type, op) {
                    Ok(value) => value,
                    Err(LiteralError::Unsupported) => return Self::Unknown,
                    Err(error) => {
                        let non_null_result = match (op, error) {
                            (Operator::IsNotDistinctFrom | Operator::IsDistinctFrom, _) => {
                                return Self::Constant(Some(op == Operator::IsDistinctFrom));
                            }
                            (Operator::Eq, _) => false,
                            (Operator::NotEq, _) => true,
                            (Operator::Lt | Operator::LtEq, LiteralError::OutOfRange { above }) => {
                                above
                            }
                            (Operator::Gt | Operator::GtEq, LiteralError::OutOfRange { above }) => {
                                !above
                            }
                            _ => return Self::Unknown,
                        };
                        // An impossible equality is FALSE for non-null rows and NULL
                        // for null rows. Keep that distinction under NOT, IN and IS NULL.
                        let is_null =
                            Self::schema_leaf(schema, field.id, primitive, Operation::IsNull);
                        let impossible = Self::And(vec![is_null, Self::Constant(None)]);
                        return if non_null_result {
                            impossible.negate()
                        } else {
                            impossible
                        };
                    }
                };
                let operation = match op {
                    Operator::Eq
                    | Operator::NotEq
                    | Operator::IsDistinctFrom
                    | Operator::IsNotDistinctFrom => Operation::Eq(value),
                    Operator::Lt => Operation::Lt(value),
                    Operator::LtEq => Operation::LtEq(value),
                    Operator::Gt => Operation::Gt(value),
                    Operator::GtEq => Operation::GtEq(value),
                    _ => return Self::Unknown,
                };
                let mut predicate = Self::schema_leaf(schema, field.id, primitive, operation);
                if matches!(op, Operator::IsDistinctFrom | Operator::IsNotDistinctFrom) {
                    predicate = Self::IsTrue(Box::new(predicate));
                }
                if matches!(op, Operator::NotEq | Operator::IsDistinctFrom) {
                    predicate = predicate.negate();
                }
                predicate
            }
            Expr::Not(value) => Self::new(schema, value).negate(),
            Expr::IsTrue(value) => Self::IsTrue(Box::new(Self::new(schema, value))),
            Expr::IsNotTrue(value) => Self::IsTrue(Box::new(Self::new(schema, value))).negate(),
            Expr::IsFalse(value) => Self::IsTrue(Box::new(Self::new(schema, value).negate())),
            Expr::IsNotFalse(value) => {
                Self::IsTrue(Box::new(Self::new(schema, value).negate())).negate()
            }
            Expr::IsNull(value) | Expr::IsNotNull(value) => {
                let predicate = if let Some(field) = source_field(schema, value) {
                    let Type::Primitive(primitive) = field.field_type.as_ref() else {
                        return Self::Unknown;
                    };
                    Self::schema_leaf(schema, field.id, primitive, Operation::IsNull)
                } else {
                    Self::IsNull(Box::new(Self::new(schema, value)))
                };
                if matches!(expr, Expr::IsNotNull(_)) {
                    predicate.negate()
                } else {
                    predicate
                }
            }
            Expr::InList(list) => {
                let predicate = Self::Or(
                    list.list
                        .iter()
                        .map(|value| {
                            Self::new(schema, &list.expr.as_ref().clone().eq(value.clone()))
                        })
                        .collect(),
                );
                if list.negated {
                    predicate.negate()
                } else {
                    predicate
                }
            }
            Expr::Between(between) => {
                let predicate = Self::new(
                    schema,
                    &between
                        .expr
                        .as_ref()
                        .clone()
                        .gt_eq(between.low.as_ref().clone())
                        .and(
                            between
                                .expr
                                .as_ref()
                                .clone()
                                .lt_eq(between.high.as_ref().clone()),
                        ),
                );
                if between.negated {
                    predicate.negate()
                } else {
                    predicate
                }
            }
            Expr::ScalarFunction(function) => {
                if function.func.inner().is::<GetFieldFunc>() {
                    return Self::boolean_field(schema, expr);
                }
                let Some(field) = function
                    .args
                    .first()
                    .and_then(|arg| source_field(schema, arg))
                else {
                    return Self::Unknown;
                };
                let Type::Primitive(primitive) = field.field_type.as_ref() else {
                    return Self::Unknown;
                };
                match function.args.as_slice() {
                    [_] if function.func.inner().is::<IsNanFunc>() && floating(primitive) => {
                        Self::schema_leaf(schema, field.id, primitive, Operation::IsNan)
                    }
                    [_, Expr::Literal(value, _)]
                        if function.func.inner().is::<StartsWithFunc>() =>
                    {
                        if value.is_null() {
                            Self::Constant(None)
                        } else {
                            scalar_string(value)
                                .map(|prefix| {
                                    Self::schema_leaf(
                                        schema,
                                        field.id,
                                        primitive,
                                        Operation::StartsWith(prefix.to_string()),
                                    )
                                })
                                .unwrap_or(Self::Unknown)
                        }
                    }
                    _ => Self::Unknown,
                }
            }
            Expr::Like(like) => {
                let Expr::Literal(value, _) = like.pattern.as_ref() else {
                    return Self::Unknown;
                };
                if value.is_null() {
                    return Self::Constant(None);
                }
                let Some(field) = source_field(schema, &like.expr) else {
                    return Self::Unknown;
                };
                let Type::Primitive(primitive @ PrimitiveType::String) = field.field_type.as_ref()
                else {
                    return Self::Unknown;
                };
                let Some(pattern) = scalar_string(value) else {
                    return Self::Unknown;
                };
                let predicate = if like.case_insensitive {
                    if pattern.is_empty() {
                        Self::schema_leaf(
                            schema,
                            field.id,
                            primitive,
                            Operation::Eq(PrimitiveLiteral::String(String::new())),
                        )
                    } else if pattern.chars().all(|c| c == '%') {
                        Self::schema_leaf(
                            schema,
                            field.id,
                            primitive,
                            Operation::StartsWith(String::new()),
                        )
                    } else {
                        Self::Necessary(Box::new(Self::schema_leaf(
                            schema,
                            field.id,
                            primitive,
                            Operation::StartsWith(String::new()),
                        )))
                    }
                } else {
                    match parse_like_pattern(pattern, like.escape_char.unwrap_or('\\')) {
                        LikePattern::Exact(literal) => Self::schema_leaf(
                            schema,
                            field.id,
                            primitive,
                            Operation::Eq(PrimitiveLiteral::String(literal)),
                        ),
                        LikePattern::Prefix(prefix) => Self::schema_leaf(
                            schema,
                            field.id,
                            primitive,
                            Operation::StartsWith(prefix),
                        ),
                        LikePattern::MatchAllNonNull => Self::schema_leaf(
                            schema,
                            field.id,
                            primitive,
                            Operation::StartsWith(String::new()),
                        ),
                        LikePattern::EscapedExact(literal) => {
                            Self::Necessary(Box::new(Self::schema_leaf(
                                schema,
                                field.id,
                                primitive,
                                Operation::Eq(PrimitiveLiteral::String(literal)),
                            )))
                        }
                        LikePattern::NecessaryPrefix(prefix) => {
                            Self::Necessary(Box::new(Self::schema_leaf(
                                schema,
                                field.id,
                                primitive,
                                Operation::StartsWith(prefix),
                            )))
                        }
                        LikePattern::NecessaryNonNull => {
                            Self::Necessary(Box::new(Self::schema_leaf(
                                schema,
                                field.id,
                                primitive,
                                Operation::StartsWith(String::new()),
                            )))
                        }
                    }
                };
                if like.negated {
                    predicate.negate()
                } else {
                    predicate
                }
            }
            Expr::Case(case) => {
                if case.else_expr.is_none()
                    && let Some(cond) = &case.expr
                    && let [(when_expr, then_expr)] = case.when_then_expr.as_slice()
                    && matches!(
                        when_expr.as_ref(),
                        Expr::Literal(ScalarValue::Boolean(Some(true)), _)
                    )
                    && let Expr::Literal(ScalarValue::Boolean(Some(then_value)), _) =
                        then_expr.as_ref()
                {
                    Self::CaseTrue {
                        cond: Box::new(Self::new(schema, cond)),
                        then_value: *then_value,
                    }
                } else {
                    Self::Unknown
                }
            }
            Expr::Column(_) | Expr::Cast(_) => Self::boolean_field(schema, expr),
            _ => Self::Unknown,
        }
    }

    fn boolean_field(schema: &Schema, expr: &Expr) -> Self {
        let Some(field) = source_field(schema, expr) else {
            return Self::Unknown;
        };
        if field.field_type.as_ref() == &Type::Primitive(PrimitiveType::Boolean) {
            Self::schema_leaf(
                schema,
                field.id,
                &PrimitiveType::Boolean,
                Operation::Eq(PrimitiveLiteral::Boolean(true)),
            )
        } else {
            Self::Unknown
        }
    }

    #[cfg(test)]
    pub(crate) fn leaf(id: i32, primitive: &PrimitiveType, operation: Operation) -> Self {
        Self::Leaf {
            id,
            primitive: primitive.clone(),
            operation,
            nested: false,
        }
    }

    fn schema_leaf(
        schema: &Schema,
        id: i32,
        primitive: &PrimitiveType,
        operation: Operation,
    ) -> Self {
        Self::Leaf {
            id,
            primitive: primitive.clone(),
            operation,
            nested: schema.as_struct().field_by_id(id).is_none(),
        }
    }
    fn negate(self) -> Self {
        Self::Not(Box::new(self))
    }

    pub(crate) fn supported(&self) -> bool {
        match self {
            Self::Unknown | Self::Necessary(_) => false,
            Self::And(predicates) | Self::Or(predicates) => predicates.iter().all(Self::supported),
            Self::Not(value) | Self::IsTrue(value) | Self::IsNull(value) => value.supported(),
            Self::CaseTrue { cond, .. } => cond.supported(),
            _ => true,
        }
    }

    fn evaluate(&self, leaf: &impl Fn(i32, &PrimitiveType, &Operation, bool) -> Truth) -> Truth {
        match self {
            Self::Unknown => Truth::UNKNOWN,
            Self::Constant(value) => value.map(Truth::boolean).unwrap_or(Truth::NULL),
            Self::And(predicates) => predicates
                .iter()
                .map(|predicate| predicate.evaluate(leaf))
                .reduce(|left, right| left.combine(right, true))
                .unwrap_or(Truth::TRUE),
            Self::Or(predicates) => predicates
                .iter()
                .map(|predicate| predicate.evaluate(leaf))
                .reduce(|left, right| left.combine(right, false))
                .unwrap_or(Truth::FALSE),
            Self::Not(value) => value.evaluate(leaf).not(),
            Self::IsTrue(value) => {
                let truth = value.evaluate(leaf);
                Truth((truth.0 & 1) | if truth.0 & 6 != 0 { 2 } else { 0 })
            }
            Self::IsNull(value) => {
                let truth = value.evaluate(leaf);
                Truth(if truth.0 & 4 != 0 { 1 } else { 0 } | if truth.0 & 3 != 0 { 2 } else { 0 })
            }
            Self::Necessary(value) => value.evaluate(leaf).necessary(),
            Self::CaseTrue { cond, then_value } => {
                let truth = cond.evaluate(leaf);
                let matched = if *then_value {
                    truth.0 & 1
                } else {
                    (truth.0 & 1) << 1
                };
                Truth(matched | if truth.0 & 6 != 0 { 4 } else { 0 })
            }
            Self::Leaf {
                id,
                primitive,
                operation,
                nested,
            } => leaf(*id, primitive, operation, *nested),
        }
    }

    /// Raw manifest entries have not passed the scan's name-mapping check.
    /// A deleted entry identifies the deleting snapshot, so conflict checks
    /// cannot use that ID to prove the original footer mapping.
    pub(crate) fn raw_file_may_match(
        &self,
        file: &DataFile,
        spec: Option<&PartitionSpec>,
        trusted_import: bool,
    ) -> bool {
        if !trusted_import && crate::spec::may_have_imported_metrics(file, None) {
            return file.record_count > 0
                && spec.is_none_or(|spec| self.partition(spec, &file.partition).may_match());
        }
        self.file(file, spec).may_match()
    }

    pub(crate) fn file(&self, file: &DataFile, spec: Option<&PartitionSpec>) -> Truth {
        if file.record_count == 0 {
            return Truth(0);
        }
        self.evaluate(&|id, primitive, operation, _| {
            let metrics = Domain::file(file, id, primitive).evaluate(operation, primitive);
            let partition = spec
                .map(|spec| {
                    partition_truth(spec, id, primitive, operation, |index, _| {
                        file.partition
                            .get(index)
                            .map(|value| Domain::value(value.as_ref()))
                    })
                })
                .unwrap_or(Truth::UNKNOWN);
            metrics.intersect(partition)
        })
    }

    /// Strict file evaluation matching Apache Iceberg's `StrictMetricsEvaluator`:
    /// proves that every row in `file` matches the predicate. Nested columns are
    /// never proved from file metrics alone (only from partition values).
    pub(crate) fn file_all_match(&self, file: &DataFile, spec: Option<&PartitionSpec>) -> bool {
        if file.record_count == 0 {
            return false;
        }
        self.evaluate(&|id, primitive, operation, nested| {
            let metrics = if nested {
                Truth::UNKNOWN
            } else {
                Domain::file(file, id, primitive).evaluate(operation, primitive)
            };
            let partition = spec
                .map(|spec| {
                    partition_truth(spec, id, primitive, operation, |index, _| {
                        file.partition
                            .get(index)
                            .map(|value| Domain::value(value.as_ref()))
                    })
                })
                .unwrap_or(Truth::UNKNOWN);
            metrics.intersect(partition)
        })
        .all_match()
    }

    pub(crate) fn partition(&self, spec: &PartitionSpec, values: &[Option<Literal>]) -> Truth {
        self.evaluate(&|id, primitive, operation, _| {
            partition_truth(spec, id, primitive, operation, |index, _| {
                values.get(index).map(|value| Domain::value(value.as_ref()))
            })
        })
    }

    pub(crate) fn manifest(&self, spec: &PartitionSpec, summaries: &[FieldSummary]) -> Truth {
        self.evaluate(&|id, primitive, operation, _| {
            partition_truth(spec, id, primitive, operation, |index, transform| {
                let result_type = transform
                    .result_type(&Type::Primitive(primitive.clone()))
                    .ok()?;
                let Type::Primitive(result_type) = result_type else {
                    return None;
                };
                Some(Domain::summary(summaries.get(index)?, &result_type))
            })
        })
    }
}

enum LikePattern {
    Exact(String),
    Prefix(String),
    MatchAllNonNull,
    EscapedExact(String),
    NecessaryPrefix(String),
    NecessaryNonNull,
}

fn parse_like_pattern(pattern: &str, escape: char) -> LikePattern {
    if escape != '\\' {
        return LikePattern::NecessaryNonNull;
    }
    let mut prefix = String::new();
    let mut had_escape = false;
    let mut chars = pattern.chars();
    while let Some(ch) = chars.next() {
        if ch == escape {
            had_escape = true;
            match chars.next() {
                Some(next) => prefix.push(next),
                None => prefix.push(escape),
            }
        } else if ch == '%' {
            let only_percent_remaining = chars.all(|rest| rest == '%');
            return if only_percent_remaining {
                if prefix.is_empty() {
                    if had_escape {
                        LikePattern::NecessaryNonNull
                    } else {
                        LikePattern::MatchAllNonNull
                    }
                } else if had_escape {
                    LikePattern::NecessaryPrefix(prefix)
                } else {
                    LikePattern::Prefix(prefix)
                }
            } else if prefix.is_empty() {
                LikePattern::NecessaryNonNull
            } else {
                LikePattern::NecessaryPrefix(prefix)
            };
        } else if ch == '_' {
            return if prefix.is_empty() {
                LikePattern::NecessaryNonNull
            } else {
                LikePattern::NecessaryPrefix(prefix)
            };
        } else {
            prefix.push(ch);
        }
    }
    if had_escape {
        LikePattern::EscapedExact(prefix)
    } else {
        LikePattern::Exact(prefix)
    }
}

fn source_field<'a>(
    schema: &'a Schema,
    expr: &Expr,
) -> Option<&'a crate::spec::types::NestedFieldRef> {
    match expr {
        Expr::Alias(alias) => source_field(schema, &alias.expr),
        Expr::Column(column) => schema.as_struct().field_by_name(&column.name).or_else(|| {
            schema
                .field_by_name(&column.name)
                .filter(|field| schema.field_path_by_id(field.id).is_some())
        }),
        Expr::ScalarFunction(function) if function.func.inner().is::<GetFieldFunc>() => {
            let [parent, field_names @ ..] = function.args.as_slice() else {
                return None;
            };
            if field_names.is_empty() {
                return None;
            }
            let mut field = source_field(schema, parent)?;
            for name_expr in field_names {
                let Expr::Literal(value, _) = name_expr else {
                    return None;
                };
                let Type::Struct(children) = field.field_type.as_ref() else {
                    return None;
                };
                field = children.field_by_name(scalar_string(value)?)?;
            }
            Some(field)
        }
        Expr::Cast(cast) => {
            let field = source_field(schema, &cast.expr)?;
            if crate::datasource::type_converter::iceberg_type_to_arrow(&field.field_type)
                .ok()
                .as_ref()
                == Some(cast.field.data_type())
            {
                return Some(field);
            }
            match (field.field_type.as_ref(), cast.field.data_type()) {
                (
                    Type::Primitive(PrimitiveType::String),
                    DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8,
                ) => Some(field),
                (
                    Type::Primitive(integer @ (PrimitiveType::Int | PrimitiveType::Long)),
                    DataType::Decimal128(precision, scale),
                ) if *scale >= 0 => {
                    // The inner casts already preserve the original integer domain.
                    // Converting a float to decimal can still round during scaling.
                    let mut input = cast.expr.as_ref();
                    while let Expr::Alias(alias) = input {
                        input = &alias.expr;
                    }
                    if let Expr::Cast(inner) = input
                        && inner.field.data_type().is_floating()
                    {
                        return None;
                    }
                    let digits = if *integer == PrimitiveType::Int {
                        10
                    } else {
                        19
                    };
                    (i16::from(*precision) - i16::from(*scale) >= digits).then_some(field)
                }
                (Type::Primitive(PrimitiveType::Int), DataType::Int64 | DataType::Float64)
                | (Type::Primitive(PrimitiveType::Float), DataType::Float64) => Some(field),
                (
                    Type::Primitive(PrimitiveType::Decimal { precision, scale }),
                    DataType::Decimal128(p2, s2),
                ) if *s2 >= 0
                    && u32::from(*p2) >= (*s2 as u32)
                    && *precision >= *scale
                    && u32::from(*p2) >= *precision
                    && (*s2 as u32) >= *scale
                    && u32::from(*p2) - (*s2 as u32) >= *precision - *scale =>
                {
                    Some(field)
                }
                (
                    Type::Primitive(PrimitiveType::Timestamptz),
                    DataType::Timestamp(TimeUnit::Microsecond, Some(_)),
                )
                | (
                    Type::Primitive(PrimitiveType::TimestamptzNs),
                    DataType::Timestamp(TimeUnit::Nanosecond, Some(_)),
                ) => Some(field),
                _ => None,
            }
        }
        _ => None,
    }
}

#[derive(Debug)]
enum LiteralError {
    Inexact,
    OutOfRange { above: bool },
    Unsupported,
}

/// Convert a predicate literal scalar to the column's Iceberg primitive type,
/// preserving the comparison after a lossless widening cast. For ordered
/// comparisons, round the bound up for `<` and `>=`, down for `>` and `<=`.
/// Equality requires an exactly representable literal.
fn predicate_scalar_to_literal(
    scalar: &ScalarValue,
    iceberg_type: &Type,
    op: Operator,
) -> Result<PrimitiveLiteral, LiteralError> {
    if let Ok(literal) = scalar_to_primitive_literal(scalar, iceberg_type) {
        return Ok(literal);
    }
    match (iceberg_type, scalar) {
        (Type::Primitive(PrimitiveType::Int), ScalarValue::Int64(Some(value))) => {
            i32::try_from(*value)
                .map(PrimitiveLiteral::Int)
                .map_err(|_| LiteralError::OutOfRange { above: *value > 0 })
        }
        (Type::Primitive(PrimitiveType::Int), ScalarValue::Float64(Some(value))) => {
            let bound = match op {
                Operator::Lt | Operator::GtEq => value.ceil(),
                Operator::Gt | Operator::LtEq => value.floor(),
                _ => *value,
            };
            let narrowed = bound as i32;
            if f64::from(narrowed) == bound {
                Ok(PrimitiveLiteral::Int(narrowed))
            } else if bound.is_finite() && bound.fract() != 0.0 {
                Err(LiteralError::Inexact)
            } else {
                // Arrow totalOrder puts negative NaNs below all finite numbers
                // and positive NaNs above them.
                Err(LiteralError::OutOfRange {
                    above: value.is_sign_positive(),
                })
            }
        }
        (
            Type::Primitive(integer @ (PrimitiveType::Int | PrimitiveType::Long)),
            ScalarValue::Decimal128(Some(value), _, scale),
        ) => {
            let scale = u32::try_from(*scale).map_err(|_| LiteralError::Unsupported)?;
            let bound = reduce_decimal_scale(*value, scale, op)?;
            if *integer == PrimitiveType::Int {
                i32::try_from(bound).map(PrimitiveLiteral::Int)
            } else {
                i64::try_from(bound).map(PrimitiveLiteral::Long)
            }
            .map_err(|_| LiteralError::OutOfRange { above: bound > 0 })
        }
        (Type::Primitive(PrimitiveType::Float), ScalarValue::Float64(Some(value))) => {
            if value.is_nan() {
                let nan = if value.is_sign_negative() {
                    -f32::NAN
                } else {
                    f32::NAN
                };
                Ok(PrimitiveLiteral::Float(OrderedFloat(nan)))
            } else {
                let nearest = *value as f32;
                let rounded = f64::from(nearest);
                let bound = match op {
                    Operator::Lt | Operator::GtEq if rounded < *value => nearest.next_up(),
                    Operator::Gt | Operator::LtEq if rounded > *value => nearest.next_down(),
                    Operator::Lt | Operator::GtEq | Operator::Gt | Operator::LtEq => nearest,
                    _ if rounded == *value => nearest,
                    _ => return Err(LiteralError::Inexact),
                };
                Ok(PrimitiveLiteral::Float(OrderedFloat(bound)))
            }
        }
        (
            Type::Primitive(PrimitiveType::Decimal { precision, scale }),
            ScalarValue::Decimal32(Some(v), _, src_scale),
        ) => rescale_decimal_literal(i128::from(*v), *src_scale, *precision, *scale, op),
        (
            Type::Primitive(PrimitiveType::Decimal { precision, scale }),
            ScalarValue::Decimal64(Some(v), _, src_scale),
        ) => rescale_decimal_literal(i128::from(*v), *src_scale, *precision, *scale, op),
        (
            Type::Primitive(PrimitiveType::Decimal { precision, scale }),
            ScalarValue::Decimal128(Some(v), _, src_scale),
        ) => rescale_decimal_literal(*v, *src_scale, *precision, *scale, op),
        // Arrow timezone-aware timestamps always store UTC epoch ticks regardless of
        // the display timezone label.
        (
            Type::Primitive(PrimitiveType::Timestamptz),
            ScalarValue::TimestampMicrosecond(Some(value), Some(_)),
        )
        | (
            Type::Primitive(PrimitiveType::TimestamptzNs),
            ScalarValue::TimestampNanosecond(Some(value), Some(_)),
        ) => Ok(PrimitiveLiteral::Long(*value)),
        (
            Type::Primitive(PrimitiveType::Timestamptz),
            ScalarValue::TimestampSecond(Some(value), Some(_)),
        ) => value
            .checked_mul(1_000_000)
            .map(PrimitiveLiteral::Long)
            .ok_or(LiteralError::Unsupported),
        (
            Type::Primitive(PrimitiveType::Timestamptz),
            ScalarValue::TimestampMillisecond(Some(value), Some(_)),
        ) => value
            .checked_mul(1_000)
            .map(PrimitiveLiteral::Long)
            .ok_or(LiteralError::Unsupported),
        (
            Type::Primitive(PrimitiveType::Timestamptz),
            ScalarValue::TimestampNanosecond(Some(value), Some(_)),
        ) if value.rem_euclid(1_000) == 0 => Ok(PrimitiveLiteral::Long(value / 1_000)),
        _ => Err(LiteralError::Unsupported),
    }
}

fn reduce_decimal_scale(value: i128, digits: u32, op: Operator) -> Result<i128, LiteralError> {
    let factor = 10i128
        .checked_pow(digits)
        .ok_or(LiteralError::Unsupported)?;
    let floor = value.div_euclid(factor);
    if value.rem_euclid(factor) == 0 {
        return Ok(floor);
    }
    match op {
        Operator::Lt | Operator::GtEq => Ok(floor + 1),
        Operator::Gt | Operator::LtEq => Ok(floor),
        _ => Err(LiteralError::Inexact),
    }
}

fn rescale_decimal_literal(
    value: i128,
    source_scale: i8,
    target_precision: u32,
    target_scale: u32,
    op: Operator,
) -> Result<PrimitiveLiteral, LiteralError> {
    let source_scale = u32::try_from(source_scale).map_err(|_| LiteralError::Unsupported)?;
    let rescaled = if source_scale == target_scale {
        value
    } else if source_scale > target_scale {
        reduce_decimal_scale(value, source_scale - target_scale, op)?
    } else {
        let factor = 10i128
            .checked_pow(target_scale - source_scale)
            .ok_or(LiteralError::Unsupported)?;
        value
            .checked_mul(factor)
            .ok_or(LiteralError::OutOfRange { above: value > 0 })?
    };
    if target_precision < 39
        && let Some(limit) = 10i128.checked_pow(target_precision)
        && rescaled.unsigned_abs() >= limit as u128
    {
        return Err(LiteralError::OutOfRange {
            above: rescaled > 0,
        });
    }
    Ok(PrimitiveLiteral::Int128(rescaled))
}

fn scalar_string(value: &ScalarValue) -> Option<&str> {
    match value {
        ScalarValue::Utf8(Some(value))
        | ScalarValue::LargeUtf8(Some(value))
        | ScalarValue::Utf8View(Some(value)) => Some(value),
        _ => None,
    }
}
fn floating(primitive: &PrimitiveType) -> bool {
    matches!(primitive, PrimitiveType::Float | PrimitiveType::Double)
}
fn nan(value: &PrimitiveLiteral) -> bool {
    matches!(value, PrimitiveLiteral::Float(value) if value.is_nan())
        || matches!(value, PrimitiveLiteral::Double(value) if value.is_nan())
}

pub(crate) fn compare(left: &PrimitiveLiteral, right: &PrimitiveLiteral) -> Option<Ordering> {
    use PrimitiveLiteral::*;
    match (left, right) {
        (Int(left), Long(right)) => Some(i64::from(*left).cmp(right)),
        (Long(left), Int(right)) => Some(left.cmp(&i64::from(*right))),
        (Float(left), Double(right)) => Some(compare_float(f64::from(left.0), right.0)),
        (Double(left), Float(right)) => Some(compare_float(left.0, f64::from(right.0))),
        (Float(left), Float(right)) => Some(compare_float(f64::from(left.0), f64::from(right.0))),
        (Double(left), Double(right)) => Some(compare_float(left.0, right.0)),
        _ if std::mem::discriminant(left) == std::mem::discriminant(right) => Some(left.cmp(right)),
        _ => None,
    }
}

fn compare_float(left: f64, right: f64) -> Ordering {
    if left == 0.0 && right == 0.0 {
        Ordering::Equal
    } else {
        left.total_cmp(&right)
    }
}

struct Domain {
    lower: Option<PrimitiveLiteral>,
    upper: Option<PrimitiveLiteral>,
    null: bool,
    nan: bool,
    ordinary: bool,
}

impl Domain {
    fn file(file: &DataFile, id: i32, primitive: &PrimitiveType) -> Self {
        let value_count = file.value_counts.get(&id).copied();
        let raw_nulls = file.null_value_counts.get(&id).copied();
        let all_null = file.record_count > 0
            && raw_nulls.is_some_and(|count| {
                count >= file.record_count && value_count.is_none_or(|vc| count >= vc)
            });
        let raw_nans = if all_null || !floating(primitive) {
            Some(0)
        } else {
            file.nan_value_counts.get(&id).copied()
        };
        let all_nan = file.record_count > 0
            && raw_nans.is_some_and(|count| {
                count >= file.record_count && value_count.is_none_or(|vc| count >= vc)
            });
        let nulls = if all_nan { Some(0) } else { raw_nulls };
        let nans = raw_nans;
        // Row-level primitive fields have at most one value per row, including
        // nulls under optional structs. Repeated list/map leaves are never bound.
        let null =
            !all_nan && (nulls != Some(0) || value_count.is_some_and(|vc| vc < file.record_count));
        let nan = !all_null && nans != Some(0);
        let ordinary = !all_null
            && !all_nan
            && nulls
                .zip(nans)
                .is_none_or(|(nulls, nans)| nulls.saturating_add(nans) < file.record_count);
        Self {
            lower: file
                .lower_bounds
                .get(&id)
                .map(|d| d.literal.clone())
                .filter(|v| !self::nan(v)),
            upper: file
                .upper_bounds
                .get(&id)
                .map(|d| d.literal.clone())
                .filter(|v| !self::nan(v)),
            null,
            nan,
            ordinary,
        }
    }
    fn value(value: Option<&Literal>) -> Self {
        match value {
            None => Self {
                lower: None,
                upper: None,
                null: true,
                nan: false,
                ordinary: false,
            },
            Some(Literal::Primitive(value)) => Self {
                lower: Some(value.clone()),
                upper: Some(value.clone()),
                null: false,
                nan: nan(value),
                ordinary: !nan(value),
            },
            _ => Self {
                lower: None,
                upper: None,
                null: true,
                nan: true,
                ordinary: true,
            },
        }
    }
    fn summary(summary: &FieldSummary, primitive: &PrimitiveType) -> Self {
        Self {
            lower: summary
                .lower_bound_bytes
                .as_ref()
                .and_then(|bytes| primitive.literal_from_bytes(bytes).ok()),
            upper: summary
                .upper_bound_bytes
                .as_ref()
                .and_then(|bytes| primitive.literal_from_bytes(bytes).ok()),
            null: summary.contains_null,
            nan: floating(primitive) && summary.contains_nan != Some(false),
            ordinary: summary.lower_bound_bytes.is_some() || summary.upper_bound_bytes.is_some(),
        }
    }
    fn evaluate(&self, operation: &Operation, primitive: &PrimitiveType) -> Truth {
        let mut result = Truth(0);
        if self.null {
            result = result.union(match operation {
                Operation::IsNull => Truth::TRUE,
                _ => Truth::NULL,
            });
        }
        if self.nan {
            // Counts and partition equality do not preserve NaN sign/payload.
            // Row comparisons use totalOrder, so ordering comparisons and
            // NaN equality stay conservative, while equality against a non-NaN
            // value is always FALSE.
            result = result.union(match operation {
                Operation::IsNull => Truth::FALSE,
                Operation::IsNan => Truth::TRUE,
                Operation::Eq(value) if !nan(value) => Truth::FALSE,
                _ => Truth::TRUE.union(Truth::FALSE),
            });
        }
        if self.ordinary {
            let (lower, upper) = match primitive {
                // Spatial bounds encode bounding-box coordinates, while rows contain WKB.
                PrimitiveType::Geometry { .. } | PrimitiveType::Geography { .. } => (None, None),
                // Java Iceberg orders UUIDs by two signed longs. Arrow compares unsigned
                // bytes, so only exact values are independent of the ordering.
                PrimitiveType::Uuid if self.lower != self.upper => (None, None),
                _ => (self.lower.as_ref(), self.upper.as_ref()),
            };
            result = result.union(self.ordinary_truth(operation, lower, upper));
        }
        result
    }
    fn ordinary_truth(
        &self,
        operation: &Operation,
        lower: Option<&PrimitiveLiteral>,
        upper: Option<&PrimitiveLiteral>,
    ) -> Truth {
        use Operation::*;
        let (yes, no) = match operation {
            IsNull => (false, true),
            IsNan => (lower.is_some_and(nan), !lower.is_some_and(nan)),
            Eq(value) => (
                lower
                    .and_then(|bound| compare(bound, value))
                    .is_none_or(|c| c != Ordering::Greater)
                    && upper
                        .and_then(|bound| compare(bound, value))
                        .is_none_or(|c| c != Ordering::Less),
                !(lower.and_then(|bound| compare(bound, value)) == Some(Ordering::Equal)
                    && upper.and_then(|bound| compare(bound, value)) == Some(Ordering::Equal)),
            ),
            Lt(value) => (
                lower
                    .and_then(|bound| compare(bound, value))
                    .is_none_or(|c| c.is_lt()),
                upper
                    .and_then(|bound| compare(bound, value))
                    .is_none_or(|c| !c.is_lt()),
            ),
            LtEq(value) => (
                lower
                    .and_then(|bound| compare(bound, value))
                    .is_none_or(|c| !c.is_gt()),
                upper
                    .and_then(|bound| compare(bound, value))
                    .is_none_or(|c| c.is_gt()),
            ),
            Gt(value) => (
                upper
                    .and_then(|bound| compare(bound, value))
                    .is_none_or(|c| c.is_gt()),
                lower
                    .and_then(|bound| compare(bound, value))
                    .is_none_or(|c| !c.is_gt()),
            ),
            GtEq(value) => (
                upper
                    .and_then(|bound| compare(bound, value))
                    .is_none_or(|c| !c.is_lt()),
                lower
                    .and_then(|bound| compare(bound, value))
                    .is_none_or(|c| c.is_lt()),
            ),
            StartsWith(prefix) => {
                if prefix.is_empty() {
                    return Truth::TRUE;
                }
                let lower = match lower {
                    Some(PrimitiveLiteral::String(value)) => Some(value.as_str()),
                    _ => None,
                };
                let upper = match upper {
                    Some(PrimitiveLiteral::String(value)) => Some(value.as_str()),
                    _ => None,
                };
                let end = prefix_end(prefix);
                (
                    upper.is_none_or(|value| value >= prefix.as_str())
                        && lower
                            .zip(end.as_deref())
                            .is_none_or(|(value, end)| value < end),
                    !(lower.is_some_and(|value| value.starts_with(prefix))
                        && upper.is_some_and(|value| value.starts_with(prefix))),
                )
            }
        };
        Truth(if yes { 1 } else { 0 } | if no { 2 } else { 0 })
    }
}

fn prefix_end(prefix: &str) -> Option<String> {
    let mut chars = prefix.chars().collect::<Vec<_>>();
    while let Some(last) = chars.pop() {
        let next = if last as u32 + 1 == 0xd800 {
            0xe000
        } else {
            last as u32 + 1
        };
        if let Some(next) = char::from_u32(next) {
            chars.push(next);
            return Some(chars.into_iter().collect());
        }
    }
    None
}

fn partition_truth(
    spec: &PartitionSpec,
    id: i32,
    primitive: &PrimitiveType,
    operation: &Operation,
    domain: impl Fn(usize, Transform) -> Option<Domain>,
) -> Truth {
    spec.fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| {
            field.source_id == id
                && !matches!(field.transform, Transform::Void | Transform::Unknown)
        })
        .fold(Truth::UNKNOWN, |truth, (index, field)| {
            let Some(domain) = domain(index, field.transform) else {
                return truth;
            };
            if field.transform == Transform::Identity {
                return truth.intersect(domain.evaluate(operation, primitive));
            }
            if matches!(operation, Operation::IsNull) {
                return truth.intersect(domain.evaluate(operation, primitive));
            }
            let null = if domain.null { Truth::NULL } else { Truth(0) };
            let non_null = if domain.ordinary || domain.nan {
                let yes =
                    projected_may_match(operation, false, field.transform, primitive, &domain);
                let no = projected_may_match(operation, true, field.transform, primitive, &domain);
                Truth(if yes { 1 } else { 0 } | if no { 2 } else { 0 })
            } else {
                Truth(0)
            };
            truth.intersect(null.union(non_null))
        })
}

fn projected_may_match(
    operation: &Operation,
    negated: bool,
    transform: Transform,
    primitive: &PrimitiveType,
    domain: &Domain,
) -> bool {
    use Operation::*;
    // Java Iceberg adds the width to a signed INT remainder before taking
    // the modulus again. Above 2^30 that sum can overflow even for positive
    // values. A LONG column may still have partitions written as INT.
    if let Transform::Truncate(width) = transform
        && width > (1 << 30)
        && matches!(primitive, PrimitiveType::Int | PrimitiveType::Long)
    {
        return true;
    }
    // Project TRUE and FALSE independently; complementing an inclusive
    // projection would discard rows in transform collisions.
    let operation = match (operation, negated) {
        (Lt(value), true) => GtEq(value.clone()),
        (LtEq(value), true) => Gt(value.clone()),
        (Gt(value), true) => LtEq(value.clone()),
        (GtEq(value), true) => Lt(value.clone()),
        (Eq(value), true) => {
            if let Transform::Truncate(width) = transform
                && (matches!(value, PrimitiveLiteral::String(text) if text.chars().count() < width as usize)
                    || matches!(value, PrimitiveLiteral::Binary(bytes) if bytes.len() < width as usize))
            {
                return !domain.evaluate(&Eq(value.clone()), primitive).all_match();
            }
            return true;
        }
        (StartsWith(prefix), _) => {
            let Transform::Truncate(width) = transform else {
                return true;
            };
            if width as usize >= prefix.chars().count() {
                let truth = domain.evaluate(operation, primitive);
                return if negated {
                    truth.not().may_match()
                } else {
                    truth.may_match()
                };
            }
            if negated {
                return true;
            }
            let prefix = PrimitiveLiteral::String(prefix.chars().take(width as usize).collect());
            return domain.evaluate(&Eq(prefix), primitive).may_match();
        }
        (IsNan, _) => return true,
        _ => operation.clone(),
    };
    let (literal, increment) = match &operation {
        Eq(value) | LtEq(value) | GtEq(value) => (value.clone(), None),
        Lt(value) => (value.clone(), Some(false)),
        Gt(value) => (value.clone(), Some(true)),
        _ => return true,
    };
    if !matches!(operation, Eq(_)) && !transform.preserves_order() {
        return true;
    }
    if !matches!(operation, Eq(_))
        && let Transform::Truncate(width) = transform
    {
        let wrapped = match primitive {
            PrimitiveType::Int => i32::try_from(width)
                .ok()
                .filter(|width| *width > 0)
                .and_then(|width| {
                    let remainder = i32::MIN.rem_euclid(width);
                    (remainder != 0)
                        .then(|| PrimitiveLiteral::Int(i32::MIN.wrapping_sub(remainder)))
                }),
            PrimitiveType::Long if width > 0 => {
                let remainder = i64::MIN.rem_euclid(i64::from(width));
                (remainder != 0).then(|| PrimitiveLiteral::Long(i64::MIN.wrapping_sub(remainder)))
            }
            _ => None,
        };
        if wrapped.is_some_and(|value| domain.evaluate(&Eq(value), primitive).may_match()) {
            return true;
        }
        if *primitive == PrimitiveType::Long
            && let Ok(width) = i32::try_from(width)
            && width > 0
        {
            let remainder = i32::MIN.rem_euclid(width);
            if remainder != 0
                && domain
                    .evaluate(
                        &Eq(PrimitiveLiteral::Int(i32::MIN.wrapping_sub(remainder))),
                        primitive,
                    )
                    .may_match()
            {
                return true;
            }
        }
    }

    let shifted = increment.and_then(|increment| shift(&literal, increment));
    let adjusted = shifted.as_ref().unwrap_or(&literal).clone();
    if let Transform::Truncate(width) = transform
        && *primitive == PrimitiveType::Long
        && let PrimitiveLiteral::Long(value) = adjusted
        && let (Ok(value), Ok(width)) = (i32::try_from(value), i32::try_from(width))
        && width > 0
        && value.checked_sub(value.rem_euclid(width)).is_none()
    {
        // A promoted INT column can retain the original wrapped INT partition.
        if !matches!(operation, Eq(_))
            || domain
                .evaluate(
                    &Eq(PrimitiveLiteral::Int(
                        value.wrapping_sub(value.rem_euclid(width)),
                    )),
                    primitive,
                )
                .may_match()
        {
            return true;
        }
    }
    if transform == Transform::Hour
        && matches!(
            primitive,
            PrimitiveType::Timestamp | PrimitiveType::Timestamptz
        )
        && !matches!(operation, Eq(_))
    {
        let lower_wrap = (i64::MAX.div_euclid(3_600_000_000) as i32).wrapping_add(1);
        let upper_wrap = (i64::MIN.div_euclid(3_600_000_000) as i32).wrapping_sub(1);
        if domain
            .evaluate(
                &LtEq(PrimitiveLiteral::Int(lower_wrap)),
                &PrimitiveType::Int,
            )
            .may_match()
            || domain
                .evaluate(
                    &GtEq(PrimitiveLiteral::Int(upper_wrap)),
                    &PrimitiveType::Int,
                )
                .may_match()
            || matches!(&adjusted, PrimitiveLiteral::Long(value) if i32::try_from(value.div_euclid(3_600_000_000)).is_err())
        {
            return true;
        }
    }
    if !matches!(operation, Eq(_))
        && let Transform::Truncate(width) = transform
    {
        let overflow = match &adjusted {
            PrimitiveLiteral::Int(value) => i32::try_from(width)
                .ok()
                .filter(|width| *width > 0)
                .is_none_or(|width| value.checked_sub(value.rem_euclid(width)).is_none()),
            PrimitiveLiteral::Long(value) if width > 0 => value
                .checked_sub(value.rem_euclid(i64::from(width)))
                .is_none(),
            _ => false,
        };
        if overflow {
            return true;
        }
    }

    let negative_time = matches!(&adjusted, PrimitiveLiteral::Int(value) if *value < 0)
        || matches!(&adjusted, PrimitiveLiteral::Long(value) if *value < 0);
    let Some(Literal::Primitive(mut value)) = apply_transform(
        transform,
        &Type::Primitive(primitive.clone()),
        Some(Literal::Primitive(adjusted)),
    ) else {
        return true;
    };
    let legacy = matches!(
        transform,
        Transform::Year | Transform::Month | Transform::Day | Transform::Hour
    ) && !matches!(
        (primitive, transform),
        (PrimitiveType::Date, Transform::Day)
    );
    if legacy
        && let PrimitiveLiteral::Int(partition) = value
        && negative_time
    {
        match operation {
            Eq(_) => {
                return domain
                    .evaluate(&Eq(PrimitiveLiteral::Int(partition)), &PrimitiveType::Int)
                    .may_match()
                    || domain
                        .evaluate(
                            &Eq(PrimitiveLiteral::Int(partition.wrapping_add(1))),
                            &PrimitiveType::Int,
                        )
                        .may_match();
            }
            Lt(_) | LtEq(_) => value = PrimitiveLiteral::Int(partition.wrapping_add(1)),
            _ => {}
        }
    }
    let short_truncate = matches!(transform, Transform::Truncate(width) if matches!(&literal, PrimitiveLiteral::String(text) if text.chars().count() < width as usize) || matches!(&literal, PrimitiveLiteral::Binary(bytes) if bytes.len() < width as usize));
    let projected = match operation {
        Eq(_) => Eq(value),
        Lt(_) if short_truncate => Lt(value),
        Gt(_) if short_truncate => Gt(value),
        Lt(_) | LtEq(_) => LtEq(value),
        Gt(_) | GtEq(_) => GtEq(value),
        _ => return true,
    };
    let result_type = transform
        .result_type(&Type::Primitive(primitive.clone()))
        .ok();
    let Some(Type::Primitive(result_type)) = result_type else {
        return true;
    };
    domain.evaluate(&projected, &result_type).may_match()
}

fn shift(value: &PrimitiveLiteral, increment: bool) -> Option<PrimitiveLiteral> {
    let offset = if increment { 1 } else { -1 };
    match value {
        PrimitiveLiteral::Int(value) => value.checked_add(offset).map(PrimitiveLiteral::Int),
        PrimitiveLiteral::Long(value) => value
            .checked_add(i64::from(offset))
            .map(PrimitiveLiteral::Long),
        PrimitiveLiteral::Int128(value) => value
            .checked_add(i128::from(offset))
            .map(PrimitiveLiteral::Int128),
        _ => None,
    }
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use datafusion_expr::{col, lit};

    use super::*;
    use crate::spec::NestedField;

    #[test]
    fn time_projection_includes_historical_offsets_and_never_overclaims() {
        let primitive = PrimitiveType::Timestamp;
        let schema = Schema::builder()
            .with_fields([
                NestedField::optional(1, "ts", Type::Primitive(primitive.clone())).into(),
            ])
            .build()
            .expect("schema");
        for transform in [
            Transform::Year,
            Transform::Month,
            Transform::Day,
            Transform::Hour,
        ] {
            let spec = PartitionSpec::builder()
                .add_field_with_id(1, 1000, "period", transform)
                .build();
            for value in [
                -31_536_000_000_001i64,
                -86_400_000_000,
                -3_600_000_001,
                -1,
                0,
                1,
                86_400_000_000,
            ] {
                let literal = PrimitiveLiteral::Long(value);
                let partition = apply_transform(
                    transform,
                    &Type::Primitive(primitive.clone()),
                    Some(Literal::Primitive(literal.clone())),
                )
                .expect("partition");
                let mut partitions = vec![partition.clone()];
                if let Literal::Primitive(PrimitiveLiteral::Int(value)) = partition
                    && value < 0
                {
                    partitions.push(Literal::Primitive(PrimitiveLiteral::Int(value + 1)));
                }
                for bound in [-86_400_000_000i64, -1, 0, 1, 86_400_000_000] {
                    for operation in [
                        Operation::Eq(PrimitiveLiteral::Long(bound)),
                        Operation::Lt(PrimitiveLiteral::Long(bound)),
                        Operation::LtEq(PrimitiveLiteral::Long(bound)),
                        Operation::Gt(PrimitiveLiteral::Long(bound)),
                        Operation::GtEq(PrimitiveLiteral::Long(bound)),
                    ] {
                        let actual = Domain::value(Some(&Literal::Primitive(literal.clone())))
                            .evaluate(&operation, &primitive);
                        let predicate = Predicate::leaf(1, &primitive, operation);
                        for partition in &partitions {
                            let evidence = predicate.partition(&spec, &[Some(partition.clone())]);
                            assert_eq!(
                                actual.intersect(evidence),
                                actual,
                                "{transform:?} {value} {bound} {partition:?}"
                            );
                        }
                    }
                }
            }
        }
        assert!(
            Predicate::new(
                &schema,
                &col("ts").lt(lit(ScalarValue::TimestampMicrosecond(Some(0), None)))
            )
            .supported()
        );
    }

    #[test]
    fn serialized_predicates_preserve_literal_types_and_nonfinite_bits() {
        for (primitive, value) in [
            (
                PrimitiveType::Double,
                PrimitiveLiteral::Double(f64::NAN.into()),
            ),
            (
                PrimitiveType::Float,
                PrimitiveLiteral::Float(f32::INFINITY.into()),
            ),
            (PrimitiveType::Long, PrimitiveLiteral::Long(i64::MIN)),
            (
                PrimitiveType::Decimal {
                    precision: 38,
                    scale: 2,
                },
                PrimitiveLiteral::Int128(12_345),
            ),
        ] {
            let predicate = Predicate::leaf(1, &primitive, Operation::Eq(value.clone()));
            let bytes = serde_json::to_vec(&predicate).expect("encode");
            let decoded: Predicate = serde_json::from_slice(&bytes).expect("decode");
            let value = Literal::Primitive(value);
            assert!(
                decoded
                    .evaluate(&|_, primitive, operation, _| Domain::value(Some(&value))
                        .evaluate(operation, primitive))
                    .may_match()
            );
            assert_eq!(serde_json::to_vec(&decoded).expect("re-encode"), bytes);
        }
    }

    #[test]
    fn spatial_and_uuid_metrics_cannot_prove_binary_comparisons() {
        use crate::spec::Datum;

        // WKB POINT (0 0) and its Iceberg bounding box encode the same point differently.
        let mut point = vec![1, 1, 0, 0, 0];
        point.extend([0; 16]);
        let high = (1_u128 << 127).to_be_bytes().to_vec();
        let low = (1_u128 << 126).to_be_bytes().to_vec();
        for (primitive, lower, upper, value) in [
            (
                PrimitiveType::Geometry { crs: None },
                vec![0; 16],
                vec![0; 16],
                ScalarValue::LargeBinary(Some(point.clone())),
            ),
            (
                PrimitiveType::Geography {
                    crs: None,
                    algorithm: None,
                },
                vec![0; 16],
                vec![0; 16],
                ScalarValue::LargeBinary(Some(point)),
            ),
            (
                PrimitiveType::Uuid,
                high,
                low.clone(),
                ScalarValue::FixedSizeBinary(16, Some(low)),
            ),
        ] {
            let schema = Schema::builder()
                .with_fields([
                    NestedField::optional(1, "v", Type::Primitive(primitive.clone())).into(),
                ])
                .build()
                .expect("schema");
            let mut file: DataFile = serde_json::from_value(serde_json::json!({
                "content": "DATA", "file_path": "data.parquet", "file_format": "PARQUET",
                "partition": [], "record_count": 2, "file_size_in_bytes": 100, "partition_spec_id": 0
            })).expect("data file");
            file.null_value_counts.insert(1, 0);
            let bound = |bytes: &[u8]| {
                Datum::new(
                    primitive.clone(),
                    primitive.literal_from_bytes(bytes).expect("bound"),
                )
            };
            file.lower_bounds.insert(1, bound(&lower));
            file.upper_bounds.insert(1, bound(&upper));
            let eq = Predicate::new(&schema, &col("v").eq(lit(value)));
            assert!(eq.supported());
            assert!(eq.file(&file, None).may_match());
            assert!(!eq.negate().file_all_match(&file, None));
            assert!(Predicate::new(&schema, &col("v").is_not_null()).file_all_match(&file, None));
        }
    }

    #[test]
    fn uuid_manifest_range_preserves_candidates_and_identity_partitions_remain_exact() {
        let primitive = PrimitiveType::Uuid;
        let spec = PartitionSpec::builder()
            .add_field_with_id(1, 1000, "u", Transform::Identity)
            .build();
        let high = 1_u128 << 127;
        let low = 1_u128 << 126;
        let summary = FieldSummary::new(false)
            .with_lower_bound_bytes(high.to_be_bytes().to_vec())
            .with_upper_bound_bytes(low.to_be_bytes().to_vec());
        let eq = Predicate::leaf(1, &primitive, Operation::Eq(PrimitiveLiteral::UInt128(low)));
        assert!(eq.manifest(&spec, &[summary]).may_match());
        let partition = |value| [Some(Literal::Primitive(PrimitiveLiteral::UInt128(value)))];
        assert!(eq.partition(&spec, &partition(low)).all_match());
        assert!(!eq.partition(&spec, &partition(high)).may_match());
    }

    #[test]
    fn nan_null_and_finite_bounds_have_distinct_outcomes() {
        let domain = Domain {
            lower: Some(PrimitiveLiteral::Double(1.0.into())),
            upper: Some(PrimitiveLiteral::Double(1.0.into())),
            null: true,
            nan: true,
            ordinary: true,
        };
        assert_eq!(
            domain.evaluate(
                &Operation::Eq(PrimitiveLiteral::Double(f64::NAN.into())),
                &PrimitiveType::Double
            ),
            Truth::UNKNOWN
        );
        assert_eq!(
            domain.evaluate(
                &Operation::Gt(PrimitiveLiteral::Double(1.0.into())),
                &PrimitiveType::Double
            ),
            Truth::UNKNOWN
        );
        assert_eq!(
            domain.evaluate(&Operation::IsNan, &PrimitiveType::Double),
            Truth::UNKNOWN
        );
        assert_eq!(Truth::NULL.not(), Truth::NULL);
        assert_eq!(Truth::NULL.combine(Truth::FALSE, true), Truth::FALSE);
        assert_eq!(Truth::NULL.combine(Truth::TRUE, false), Truth::TRUE);
    }

    #[test]
    fn integer_truncate_wrapping_partition_is_not_a_range_proof() {
        let primitive = PrimitiveType::Int;
        let transform = Transform::Truncate(10);
        let spec = PartitionSpec::builder()
            .add_field_with_id(1, 1000, "truncated", transform)
            .build();
        let value = Literal::Primitive(PrimitiveLiteral::Int(i32::MIN));
        let partition =
            apply_transform(transform, &Type::Primitive(primitive.clone()), Some(value))
                .expect("partition");
        for source in [i32::MIN, i32::MIN + 1, -1, 0, 1, i32::MAX] {
            let value = Literal::Primitive(PrimitiveLiteral::Int(source));
            let partition = apply_transform(
                transform,
                &Type::Primitive(primitive.clone()),
                Some(value.clone()),
            )
            .expect("partition");
            for bound in [i32::MIN, i32::MIN + 1, -1, 0, i32::MAX] {
                for operation in [
                    Operation::Lt(PrimitiveLiteral::Int(bound)),
                    Operation::LtEq(PrimitiveLiteral::Int(bound)),
                    Operation::Gt(PrimitiveLiteral::Int(bound)),
                    Operation::GtEq(PrimitiveLiteral::Int(bound)),
                ] {
                    let actual = Domain::value(Some(&value)).evaluate(&operation, &primitive);
                    let evidence = Predicate::leaf(1, &primitive, operation)
                        .partition(&spec, &[Some(partition.clone())]);
                    assert_eq!(
                        actual.intersect(evidence),
                        actual,
                        "source={source} bound={bound}"
                    );
                }
            }
        }
        for operation in [
            Operation::Eq(PrimitiveLiteral::Int(i32::MIN)),
            Operation::Lt(PrimitiveLiteral::Int(0)),
        ] {
            assert!(
                Predicate::leaf(1, &primitive, operation)
                    .partition(&spec, &[Some(partition.clone())])
                    .may_match()
            );
        }
    }

    #[test]
    fn large_java_int_truncate_partitions_remain_candidates_after_promotion() {
        // Apache Iceberg 1.12.0 TruncateUtil.truncateInt(width, source).
        for (width, source, partition) in [
            ((1 << 30) + 1, 1_073_741_823, 2_147_483_646_i32),
            (2_000_000_000, 400_000_000, -2_000_000_000),
            (2_147_483_647, 400_000_000, -2_147_483_647),
        ] {
            let spec = PartitionSpec::builder()
                .add_field_with_id(1, 1000, "p", Transform::Truncate(width))
                .build();
            let summary = FieldSummary::new(false)
                .with_lower_bound_bytes(partition.to_le_bytes().to_vec())
                .with_upper_bound_bytes(partition.to_le_bytes().to_vec());
            let values = [Some(Literal::Primitive(PrimitiveLiteral::Int(partition)))];
            for primitive in [PrimitiveType::Int, PrimitiveType::Long] {
                let literal = |v| match primitive {
                    PrimitiveType::Int => PrimitiveLiteral::Int(v),
                    _ => PrimitiveLiteral::Long(i64::from(v)),
                };
                let eq = Predicate::leaf(1, &primitive, Operation::Eq(literal(source)));
                assert!(
                    eq.manifest(&spec, std::slice::from_ref(&summary))
                        .may_match()
                );
                assert!(eq.partition(&spec, &values).may_match());
                let negative = Predicate::leaf(1, &primitive, Operation::Lt(literal(0)));
                assert!(!negative.partition(&spec, &values).all_match());
            }
        }
    }

    #[test]
    fn promoted_integer_and_extreme_hour_partitions_preserve_row_truth() {
        for (primitive, written_type, transform, values) in [
            (
                PrimitiveType::Long,
                PrimitiveType::Int,
                Transform::Truncate(10),
                vec![
                    i64::from(i32::MIN),
                    i64::from(i32::MIN) + 1,
                    -1,
                    0,
                    i64::from(i32::MAX),
                ],
            ),
            (
                PrimitiveType::Timestamp,
                PrimitiveType::Timestamp,
                Transform::Hour,
                vec![
                    i64::MIN,
                    -7_730_941_132_800_000_000,
                    -1,
                    0,
                    7_730_941_132_800_000_000,
                    i64::MAX,
                ],
            ),
        ] {
            let spec = PartitionSpec::builder()
                .add_field_with_id(1, 1000, "p", transform)
                .build();
            for source in &values {
                let value = Literal::Primitive(PrimitiveLiteral::Long(*source));
                let written = if written_type == PrimitiveType::Int {
                    PrimitiveLiteral::Int(*source as i32)
                } else {
                    PrimitiveLiteral::Long(*source)
                };
                let partition = apply_transform(
                    transform,
                    &Type::Primitive(written_type.clone()),
                    Some(Literal::Primitive(written)),
                )
                .expect("partition");
                for bound in &values {
                    for operation in [
                        Operation::Eq(PrimitiveLiteral::Long(*bound)),
                        Operation::Lt(PrimitiveLiteral::Long(*bound)),
                        Operation::LtEq(PrimitiveLiteral::Long(*bound)),
                        Operation::Gt(PrimitiveLiteral::Long(*bound)),
                        Operation::GtEq(PrimitiveLiteral::Long(*bound)),
                    ] {
                        let actual = Domain::value(Some(&value)).evaluate(&operation, &primitive);
                        let evidence = Predicate::leaf(1, &primitive, operation)
                            .partition(&spec, &[Some(partition.clone())]);
                        assert_eq!(
                            actual.intersect(evidence),
                            actual,
                            "{transform:?}: {source} {bound} {partition:?}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn escaped_like_and_same_name_udfs_do_not_claim_builtin_semantics() {
        use std::sync::Arc;

        use datafusion::arrow::datatypes::DataType;
        use datafusion_expr::{ColumnarValue, Volatility, create_udf};
        let schema = Schema::builder()
            .with_fields([
                NestedField::optional(1, "p", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::optional(2, "f", Type::Primitive(PrimitiveType::Double)).into(),
            ])
            .build()
            .expect("schema");
        for pattern in [r"a\%", r"a\\%", r"a\_%"] {
            assert!(!Predicate::new(&schema, &col("p").like(lit(pattern))).supported());
        }
        for (name, args, types) in [
            ("isnan", vec![col("f")], vec![DataType::Float64]),
            (
                "starts_with",
                vec![col("p"), lit("a")],
                vec![DataType::Utf8, DataType::Utf8],
            ),
            (
                "get_field",
                vec![col("p"), lit("a")],
                vec![DataType::Utf8, DataType::Utf8],
            ),
        ] {
            let function = create_udf(
                name,
                types,
                DataType::Boolean,
                Volatility::Immutable,
                Arc::new(|_| Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(false))))),
            );
            let predicate = Predicate::new(&schema, &function.call(args).eq(lit(true)));
            assert!(!predicate.supported());
            assert_eq!(
                predicate.evaluate(&|_, _, _, _| Truth::TRUE),
                Truth::UNKNOWN
            );
        }
    }

    #[test]
    fn nan_evidence_contains_physical_comparison_outcomes() -> datafusion_common::Result<()> {
        use std::sync::Arc;

        use datafusion::arrow::array::{Float64Array, as_boolean_array};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::prelude::SessionContext;
        use datafusion_common::ToDFSchema;
        let schema = Schema::builder()
            .with_fields([
                NestedField::optional(1, "p", Type::Primitive(PrimitiveType::Double)).into(),
            ])
            .build()
            .expect("schema");
        let arrow = Arc::new(crate::datasource::type_converter::iceberg_schema_to_arrow(
            &schema,
        )?);
        let values = [
            f64::NAN,
            f64::from_bits(0xfff8_0000_0000_0000),
            f64::from_bits(0x7ff8_0000_0000_0001),
        ];
        let batch = RecordBatch::try_new(
            arrow.clone(),
            vec![Arc::new(Float64Array::from(values.to_vec()))],
        )?;
        let domain = Domain {
            lower: None,
            upper: None,
            null: false,
            nan: true,
            ordinary: false,
        };
        for value in [0.0, f64::NAN, values[1], values[2]] {
            for op in [Operator::Eq, Operator::NotEq, Operator::Lt, Operator::Gt] {
                let expr = Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(col("p")),
                    op,
                    Box::new(lit(value)),
                ));
                let expected = SessionContext::new()
                    .state()
                    .create_physical_expr(expr.clone(), &arrow.clone().to_dfschema()?)?
                    .evaluate(&batch)?
                    .into_array(values.len())?;
                let evidence = Predicate::new(&schema, &expr)
                    .evaluate(&|_, primitive, operation, _| domain.evaluate(operation, primitive));
                for actual in as_boolean_array(expected.as_ref()).iter().flatten() {
                    assert_eq!(
                        evidence.intersect(Truth::boolean(actual)),
                        Truth::boolean(actual)
                    );
                }
            }
        }
        Ok(())
    }

    fn test_data_file(record_count: u64) -> DataFile {
        serde_json::from_value(serde_json::json!({
            "content": "DATA",
            "file_path": "data.parquet",
            "file_format": "PARQUET",
            "partition": [],
            "record_count": record_count,
            "file_size_in_bytes": 100,
            "partition_spec_id": 0
        }))
        .expect("data file")
    }

    #[test]
    fn like_patterns_prune_soundly_and_mark_complex_as_necessary() {
        use datafusion_expr::{Case, Like};

        let schema = Schema::builder()
            .with_fields([
                NestedField::optional(1, "s", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .expect("schema");

        let mut file_a = test_data_file(2);
        file_a.lower_bounds.insert(
            1,
            crate::spec::Datum::new(
                PrimitiveType::String,
                PrimitiveLiteral::String("aaa".into()),
            ),
        );
        file_a.upper_bounds.insert(
            1,
            crate::spec::Datum::new(
                PrimitiveType::String,
                PrimitiveLiteral::String("aab".into()),
            ),
        );
        file_a.null_value_counts.insert(1, 0);

        let mut file_b = test_data_file(4);
        file_b.lower_bounds.insert(
            1,
            crate::spec::Datum::new(
                PrimitiveType::String,
                PrimitiveLiteral::String("bb%z".into()),
            ),
        );
        file_b.upper_bounds.insert(
            1,
            crate::spec::Datum::new(
                PrimitiveType::String,
                PrimitiveLiteral::String("bbz".into()),
            ),
        );
        file_b.null_value_counts.insert(1, 0);

        let mut file_null = test_data_file(2);
        file_null.null_value_counts.insert(1, 2);

        // Simple prefix LIKE: supported, prunes A and NULL, all_match on B.
        let simple = Predicate::new(&schema, &col("s").like(lit("bb%")));
        assert!(simple.supported());
        assert!(!simple.file(&file_a, None).may_match());
        assert!(simple.file(&file_b, None).all_match());
        assert!(!simple.file(&file_null, None).may_match());

        // Complex LIKE patterns: unsupported (preserves residual), prunes A and NULL, partial on B.
        for pattern in ["bb%z", "bb_z", "bb_", r"bb\%z", r"bb\_z", r"bb\\%"] {
            let pred = Predicate::new(&schema, &col("s").like(lit(pattern)));
            assert!(!pred.supported(), "{pattern}");
            assert!(!pred.file(&file_a, None).may_match(), "{pattern}");
            assert!(pred.file(&file_b, None).may_match(), "{pattern}");
            assert!(!pred.file(&file_b, None).all_match(), "{pattern}");
            assert!(!pred.file(&file_null, None).may_match(), "{pattern}");
        }

        // Leading wildcards & ILIKE: unsupported, prune NULL only.
        for expr in [
            col("s").like(lit("%z")),
            col("s").like(lit("_ba")),
            col("s").ilike(lit("BB%")),
        ] {
            let pred = Predicate::new(&schema, &expr);
            assert!(!pred.supported(), "{expr}");
            assert!(pred.file(&file_a, None).may_match(), "{expr}");
            assert!(!pred.file(&file_a, None).all_match(), "{expr}");
            assert!(!pred.file(&file_null, None).may_match(), "{expr}");
        }

        // Negated simple prefix vs negated complex prefix.
        let not_simple = Predicate::new(&schema, &col("s").not_like(lit("bb%")));
        assert!(not_simple.supported());
        assert!(not_simple.file(&file_a, None).all_match());
        assert!(!not_simple.file(&file_b, None).may_match());
        assert!(!not_simple.file(&file_null, None).may_match());

        let not_complex = Predicate::new(&schema, &col("s").not_like(lit("bb%z")));
        assert!(!not_complex.supported());
        assert!(not_complex.file(&file_a, None).may_match());
        assert!(not_complex.file(&file_b, None).may_match());
        assert!(!not_complex.file(&file_b, None).all_match());
        assert!(!not_complex.file(&file_null, None).may_match());

        // Match-all '%' and simplified CASE (s IS NOT NULL) WHEN true THEN true/false ELSE NULL END.
        let match_all = Predicate::new(&schema, &col("s").like(lit("%")));
        assert!(match_all.supported());
        assert!(match_all.file(&file_a, None).all_match());
        assert!(!match_all.file(&file_null, None).may_match());

        let case_match_all = Expr::Case(Case::new(
            Some(Box::new(col("s").is_not_null())),
            vec![(Box::new(lit(true)), Box::new(lit(true)))],
            None,
        ));
        let pred_case = Predicate::new(&schema, &case_match_all);
        assert!(pred_case.supported());
        assert!(pred_case.file(&file_a, None).all_match());
        assert!(!pred_case.file(&file_null, None).may_match());

        let case_never = Expr::Case(Case::new(
            Some(Box::new(col("s").is_not_null())),
            vec![(Box::new(lit(true)), Box::new(lit(false)))],
            None,
        ));
        let pred_never = Predicate::new(&schema, &case_never);
        assert!(!pred_never.file(&file_a, None).may_match());
        assert!(!pred_never.file(&file_null, None).may_match());

        // NULL pattern never matches.
        let null_like = Expr::Like(Like::new(
            false,
            Box::new(col("s")),
            Box::new(Expr::Literal(ScalarValue::Utf8(None), None)),
            None,
            false,
        ));
        assert!(
            !Predicate::new(&schema, &null_like)
                .file(&file_a, None)
                .may_match()
        );

        // Serde round-trip of Necessary and CaseTrue variants.
        for pred in [
            Predicate::new(&schema, &col("s").like(lit("bb%z"))),
            pred_case,
        ] {
            let encoded = serde_json::to_string(&pred).expect("serialize");
            let decoded: Predicate = serde_json::from_str(&encoded).expect("deserialize");
            assert_eq!(decoded, pred);
        }
    }

    #[test]
    fn all_null_and_all_nan_float_files_and_summaries_prune_soundly() {
        let schema = Schema::builder()
            .with_fields([
                NestedField::optional(1, "f", Type::Primitive(PrimitiveType::Double)).into(),
            ])
            .build()
            .expect("schema");

        // All-NULL double file without nan_value_counts must prune IS NOT NULL, =, !=, isnan.
        let mut null_file = test_data_file(3);
        null_file.null_value_counts.insert(1, 3);
        assert!(
            !Predicate::new(&schema, &col("f").is_not_null())
                .file(&null_file, None)
                .may_match()
        );
        assert!(
            Predicate::new(&schema, &col("f").is_null())
                .file(&null_file, None)
                .all_match()
        );
        assert!(
            !Predicate::new(&schema, &col("f").eq(lit(1.0)))
                .file(&null_file, None)
                .may_match()
        );
        assert!(
            !Predicate::new(&schema, &col("f").not_eq(lit(1.0)))
                .file(&null_file, None)
                .may_match()
        );

        // All-NaN double file without null_value_counts must prune IS NULL and equality against ordinary values.
        let mut nan_file = test_data_file(3);
        nan_file.nan_value_counts.insert(1, 3);
        assert!(
            !Predicate::new(&schema, &col("f").is_null())
                .file(&nan_file, None)
                .may_match()
        );
        assert!(
            Predicate::new(&schema, &col("f").is_not_null())
                .file(&nan_file, None)
                .all_match()
        );
        assert!(
            !Predicate::new(&schema, &col("f").eq(lit(1.0)))
                .file(&nan_file, None)
                .may_match()
        );
        // Negative NaN can satisfy `< 1.0` under Arrow float total ordering, so `< 1.0` stays conservative.
        assert!(
            Predicate::new(&schema, &col("f").lt(lit(1.0)))
                .file(&nan_file, None)
                .may_match()
        );

        // All-NaN manifest summary (no nulls, has NaNs, no bounds) has ordinary = false.
        let spec = PartitionSpec::builder()
            .add_field_with_id(1, 1000, "f", Transform::Identity)
            .build();
        let summary = FieldSummary {
            contains_null: false,
            contains_nan: Some(true),
            lower_bound_bytes: None,
            upper_bound_bytes: None,
        };
        assert!(
            !Predicate::new(&schema, &col("f").eq(lit(1.0)))
                .manifest(&spec, std::slice::from_ref(&summary))
                .may_match()
        );
        assert!(
            Predicate::new(&schema, &col("f").not_eq(lit(1.0)))
                .manifest(&spec, &[summary])
                .may_match()
        );
    }

    #[test]
    fn widened_int_and_float_casts_prune_soundly() {
        use datafusion::arrow::datatypes::DataType;
        use datafusion_expr::cast;

        let schema = Schema::builder()
            .with_fields([
                NestedField::optional(1, "i", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::optional(2, "f", Type::Primitive(PrimitiveType::Float)).into(),
            ])
            .build()
            .expect("schema");

        let mut file = test_data_file(2);
        file.lower_bounds.insert(
            1,
            crate::spec::Datum::new(PrimitiveType::Int, PrimitiveLiteral::Int(10)),
        );
        file.upper_bounds.insert(
            1,
            crate::spec::Datum::new(PrimitiveType::Int, PrimitiveLiteral::Int(20)),
        );
        file.null_value_counts.insert(1, 0);
        file.lower_bounds.insert(
            2,
            crate::spec::Datum::new(PrimitiveType::Float, PrimitiveLiteral::Float(1.5f32.into())),
        );
        file.upper_bounds.insert(
            2,
            crate::spec::Datum::new(PrimitiveType::Float, PrimitiveLiteral::Float(2.5f32.into())),
        );
        file.null_value_counts.insert(2, 0);
        file.nan_value_counts.insert(2, 0);

        let cast_i = cast(col("i"), DataType::Int64);
        assert!(
            !Predicate::new(&schema, &cast_i.clone().eq(lit(5_i64)))
                .file(&file, None)
                .may_match()
        );
        assert!(
            Predicate::new(&schema, &cast_i.clone().eq(lit(15_i64)))
                .file(&file, None)
                .may_match()
        );
        // Out-of-range i64 comparison against INT column.
        assert!(
            !Predicate::new(&schema, &cast_i.clone().gt(lit(3_000_000_000_i64)))
                .file(&file, None)
                .may_match()
        );
        assert!(
            Predicate::new(&schema, &cast_i.lt(lit(3_000_000_000_i64)))
                .file(&file, None)
                .all_match()
        );

        // A widened float can only equal a double that is exactly representable as f32.
        let cast_f = cast(col("f"), DataType::Float64);
        assert!(
            !Predicate::new(&schema, &cast_f.clone().eq(lit(4.0_f64)))
                .file(&file, None)
                .may_match()
        );
        // Both literals are inside the file bounds, but only the rounded one can match.
        let inexact = Predicate::new(&schema, &cast_f.clone().eq(lit(2.1_f64)));
        let exact = Predicate::new(&schema, &cast_f.eq(lit(f64::from(2.1_f32))));
        assert!(exact.file(&file, None).may_match());
        assert!(inexact.supported());
        assert_eq!(inexact.file(&file, None), Truth::FALSE);
        file.null_value_counts.insert(2, file.record_count);
        assert_eq!(inexact.file(&file, None), Truth::NULL);
    }

    #[test]
    fn compound_partition_and_metrics_predicate_prunes_combined() {
        let schema = Schema::builder()
            .with_fields([
                NestedField::required(1, "p", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::required(2, "v", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .expect("schema");
        let spec = PartitionSpec::builder()
            .add_field_with_id(1, 1000, "p", Transform::Identity)
            .build();

        let mut file3 = test_data_file(1);
        file3.partition = vec![Some(Literal::Primitive(PrimitiveLiteral::Int(3)))];
        file3.lower_bounds.insert(
            2,
            crate::spec::Datum::new(PrimitiveType::Int, PrimitiveLiteral::Int(30)),
        );
        file3.upper_bounds.insert(
            2,
            crate::spec::Datum::new(PrimitiveType::Int, PrimitiveLiteral::Int(30)),
        );
        file3.null_value_counts.insert(2, 0);

        let pred = Predicate::new(&schema, &col("p").eq(lit(1)).or(col("v").eq(lit(20))));
        assert!(!pred.file(&file3, Some(&spec)).may_match());
    }

    #[test]
    fn long_mixed_overwrite_filter_round_trips() {
        use crate::operations::conflict::OverwriteFilter;

        let schema = Schema::builder()
            .with_fields([
                NestedField::optional(1, "i", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .expect("schema");
        let disjunction = (1..80).fold(col("i").eq(lit(0)), |expr, i| expr.or(col("i").eq(lit(i))));
        let expr = (1..80).fold(disjunction, |expr, i| expr.and(col("i").not_eq(lit(i))));
        let predicate = Predicate::new(&schema, &expr);
        for (value, expected) in [(0, Truth::TRUE), (1, Truth::FALSE), (80, Truth::FALSE)] {
            let literal = Literal::Primitive(PrimitiveLiteral::Int(value));
            let domain = Domain::value(Some(&literal));
            assert_eq!(
                predicate.evaluate(&|_, ty, op, _| domain.evaluate(op, ty)),
                expected
            );
        }
        let filter = OverwriteFilter::new(predicate);
        let json = filter.to_json().expect("serialize filter");
        assert_eq!(
            OverwriteFilter::from_json(&json).expect("deserialize filter"),
            filter
        );
    }

    #[test]
    fn widened_float_ordering_preserves_adjacent_values() -> Result<(), String> {
        let ty = Type::Primitive(PrimitiveType::Float);
        for threshold in [
            f64::NEG_INFINITY,
            -f64::MAX,
            -1.00000001,
            -f64::MIN_POSITIVE,
            -0.0,
            0.0,
            f64::MIN_POSITIVE,
            1.00000001,
            f64::MAX,
            f64::INFINITY,
        ] {
            let nearest = threshold as f32;
            for op in [Operator::Lt, Operator::LtEq, Operator::Gt, Operator::GtEq] {
                let scalar = ScalarValue::Float64(Some(threshold));
                let Ok(PrimitiveLiteral::Float(bound)) =
                    predicate_scalar_to_literal(&scalar, &ty, op)
                else {
                    return Err("expected a float bound".into());
                };
                let test = |x: f64, y: f64| match op {
                    Operator::Lt => x < y,
                    Operator::LtEq => x <= y,
                    Operator::Gt => x > y,
                    _ => x >= y,
                };
                for x in [nearest.next_down(), nearest, nearest.next_up()] {
                    assert_eq!(
                        test(f64::from(x), f64::from(bound.0)),
                        test(f64::from(x), threshold),
                        "{x:?} {op} {threshold:?}"
                    );
                }
            }
        }
        Ok(())
    }

    #[test]
    fn widened_casts_preserve_comparisons_and_reject_lossy_casts() {
        use datafusion_expr::cast;

        let schema = Schema::builder()
            .with_fields([
                NestedField::optional(1, "i", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::optional(2, "f", Type::Primitive(PrimitiveType::Float)).into(),
                NestedField::optional(
                    3,
                    "d",
                    Type::Primitive(PrimitiveType::Decimal {
                        precision: 6,
                        scale: 2,
                    }),
                )
                .into(),
                NestedField::optional(4, "ts", Type::Primitive(PrimitiveType::Timestamptz)).into(),
                NestedField::optional(5, "ntz", Type::Primitive(PrimitiveType::Timestamp)).into(),
                NestedField::optional(6, "big", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .expect("schema");

        let check_non_null = |expr: Expr, expected: bool| {
            let predicate = Predicate::new(&schema, &expr);
            for (nulls, outcome) in [
                (Truth::TRUE, Truth::NULL),
                (Truth::FALSE, Truth::boolean(expected)),
                (
                    Truth::TRUE.union(Truth::FALSE),
                    Truth::NULL.union(Truth::boolean(expected)),
                ),
            ] {
                assert_eq!(
                    predicate.evaluate(&|_, _, operation, _| {
                        assert_eq!(*operation, Operation::IsNull);
                        nulls
                    }),
                    outcome,
                    "{expr}"
                );
            }
        };

        let long = cast(col("i"), DataType::Int64);
        assert!(Predicate::new(&schema, &long.clone().lt_eq(lit(42i64))).supported());
        for (value, above) in [(i64::MIN, false), (i64::MAX, true)] {
            check_non_null(long.clone().lt(lit(value)), above);
            check_non_null(long.clone().lt_eq(lit(value)), above);
            check_non_null(long.clone().gt(lit(value)), !above);
            check_non_null(long.clone().gt_eq(lit(value)), !above);
            check_non_null(long.clone().eq(lit(value)), false);
            check_non_null(long.clone().not_eq(lit(value)), true);
        }

        let widened = cast(col("i"), DataType::Float64);
        for value in [i32::MIN, 0, i32::MAX] {
            assert_eq!(
                Predicate::new(&schema, &widened.clone().eq(lit(f64::from(value)))),
                Predicate::new(&schema, &col("i").eq(lit(value))),
            );
        }
        for value in [1.5, f64::from(i32::MAX) + 1.0, f64::NAN, f64::INFINITY] {
            check_non_null(widened.clone().eq(lit(value)), false);
        }
        for value in [f64::NAN, -f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            check_non_null(widened.clone().lt(lit(value)), value.is_sign_positive());
        }

        assert_eq!(
            Predicate::new(&schema, &widened.clone().eq(lit(-0.0f64))),
            Predicate::new(&schema, &col("i").eq(lit(0))),
        );

        for op in [Operator::IsNotDistinctFrom, Operator::IsDistinctFrom] {
            let compare = |left: Expr, right: Expr| {
                Predicate::new(
                    &schema,
                    &Expr::BinaryExpr(BinaryExpr::new(Box::new(left), op, Box::new(right))),
                )
            };
            let impossible = Predicate::Constant(Some(op == Operator::IsDistinctFrom));
            assert_eq!(compare(widened.clone(), lit(1.5f64)), impossible);
            assert_eq!(
                compare(cast(col("i"), DataType::Int64), lit(i64::MAX)),
                impossible
            );
            assert_eq!(
                compare(
                    cast(col("d"), DataType::Decimal128(10, 2)),
                    lit(ScalarValue::Decimal128(Some(10_000_000), 10, 2))
                ),
                impossible
            );
            assert_eq!(
                compare(widened.clone(), lit(1.0f64)),
                compare(col("i"), lit(1))
            );
            assert!(!compare(cast(col("big"), DataType::Float64), lit(1.5f64)).supported());
            assert!(
                !compare(
                    col("ntz"),
                    lit(ScalarValue::TimestampNanosecond(Some(1), None))
                )
                .supported()
            );
        }

        let decimal = cast(col("i"), DataType::Decimal128(11, 1));
        let fraction = lit(ScalarValue::Decimal128(Some(-15), 11, 1));
        for (op, bound) in [
            (Operator::Lt, -1),
            (Operator::GtEq, -1),
            (Operator::Gt, -2),
            (Operator::LtEq, -2),
        ] {
            let comparison = |left: Expr, right: Expr| {
                Predicate::new(
                    &schema,
                    &Expr::BinaryExpr(BinaryExpr::new(Box::new(left), op, Box::new(right))),
                )
            };
            assert_eq!(
                comparison(
                    cast(col("d"), DataType::Decimal128(10, 3)),
                    lit(ScalarValue::Decimal128(Some(-15), 10, 3)),
                ),
                comparison(
                    col("d"),
                    lit(ScalarValue::Decimal128(Some(i128::from(bound)), 6, 2))
                ),
            );
            let expected = comparison(col("i"), lit(bound));
            assert_eq!(comparison(widened.clone(), lit(-1.5f64)), expected);
            assert_eq!(comparison(decimal.clone(), fraction.clone()), expected);
            assert_eq!(
                comparison(
                    cast(col("big"), DataType::Decimal128(21, 1)),
                    lit(ScalarValue::Decimal128(Some(-15), 21, 1)),
                ),
                comparison(col("big"), lit(i64::from(bound))),
            );
        }
        let wide = DataType::Decimal128(38, 28);
        for inner in [long, decimal.clone()] {
            let exact = cast(inner, wide.clone());
            let literal = lit(ScalarValue::Decimal128(Some(10_i128.pow(28)), 38, 28));
            assert_eq!(
                Predicate::new(&schema, &exact.eq(literal)),
                Predicate::new(&schema, &col("i").eq(lit(1))),
            );
        }
        for inner in [widened.clone(), widened.alias("i")] {
            assert!(!Predicate::new(&schema, &cast(inner, wide.clone()).is_null()).supported());
        }
        check_non_null(decimal.eq(fraction.clone()), false);
        for target in [DataType::Float32, DataType::Decimal128(10, 1)] {
            assert!(
                !Predicate::new(&schema, &cast(col("i"), target).lt(fraction.clone())).supported()
            );
        }

        let big = cast(col("big"), DataType::Decimal128(21, 1));
        for value in [i64::MIN, i64::MAX] {
            let exact = lit(ScalarValue::Decimal128(Some(i128::from(value) * 10), 21, 1));
            assert_eq!(
                Predicate::new(&schema, &big.clone().eq(exact)),
                Predicate::new(&schema, &col("big").eq(lit(value))),
            );
        }
        let above_max = lit(ScalarValue::Decimal128(
            Some(i128::from(i64::MAX) * 10 + 1),
            21,
            1,
        ));
        check_non_null(big.lt(above_max), true);
        for target in [DataType::Float64, DataType::Decimal128(19, 1)] {
            assert!(!Predicate::new(&schema, &cast(col("big"), target).is_null()).supported());
        }

        let double = cast(col("f"), DataType::Float64);
        assert!(Predicate::new(&schema, &double.clone().eq(lit(1.5f64))).supported());
        check_non_null(double.eq(lit(1.1f64)), false);

        let finer = cast(col("d"), DataType::Decimal128(10, 3));
        let scaled = |value| lit(ScalarValue::Decimal128(Some(value), 10, 3));
        assert!(Predicate::new(&schema, &finer.clone().eq(scaled(1500))).supported());
        check_non_null(finer.clone().eq(scaled(1505)), false);
        check_non_null(finer.clone().eq(scaled(10_000_000)), false);
        check_non_null(finer.clone().gt(scaled(-10_000_000)), true);
        check_non_null(finer.lt(scaled(-10_000_000)), false);

        // Timestamptz with non-UTC display timezone label shares UTC epoch ticks; NTZ rejects TZ cast.
        let tz = Some(std::sync::Arc::from("America/New_York"));
        assert!(
            Predicate::new(
                &schema,
                &cast(
                    col("ts"),
                    DataType::Timestamp(TimeUnit::Microsecond, tz.clone())
                )
                .lt(lit(ScalarValue::TimestampMicrosecond(
                    Some(1_000),
                    tz.clone()
                )))
            )
            .supported()
        );
        assert!(
            !Predicate::new(
                &schema,
                &cast(
                    col("ntz"),
                    DataType::Timestamp(TimeUnit::Microsecond, tz.clone())
                )
                .lt(lit(ScalarValue::TimestampMicrosecond(Some(1_000), tz)))
            )
            .supported()
        );
    }

    #[test]
    fn nested_struct_strict_evaluation_requires_partition_proof() {
        use std::collections::HashMap;
        use std::sync::Arc;

        use datafusion::functions::core::get_field;

        use crate::spec::{DataContentType, DataFileFormat, Datum, StructType};

        let schema = Schema::builder()
            .with_fields([NestedField::optional(
                1,
                "s",
                Type::Struct(StructType::new(vec![Arc::new(NestedField::optional(
                    2,
                    "a",
                    Type::Primitive(PrimitiveType::Int),
                ))])),
            )
            .into()])
            .build()
            .expect("schema");

        let expr = get_field().call(vec![col("s"), lit("a")]).eq(lit(1i32));
        let pred = Predicate::new(&schema, &expr);
        assert!(pred.supported());

        let unpart_file = DataFile {
            content: DataContentType::Data,
            file_path: "data/f1.parquet".to_string(),
            file_format: DataFileFormat::Parquet,
            partition: vec![],
            record_count: 2,
            file_size_in_bytes: 100,
            column_sizes: HashMap::new(),
            value_counts: HashMap::from([(2, 2)]),
            null_value_counts: HashMap::from([(2, 0)]),
            nan_value_counts: HashMap::new(),
            lower_bounds: HashMap::from([(
                2,
                Datum::new(PrimitiveType::Int, PrimitiveLiteral::Int(1)),
            )]),
            upper_bounds: HashMap::from([(
                2,
                Datum::new(PrimitiveType::Int, PrimitiveLiteral::Int(1)),
            )]),
            block_size_in_bytes: None,
            key_metadata: None,
            split_offsets: vec![],
            equality_ids: vec![],
            sort_order_id: None,
            first_row_id: None,
            partition_spec_id: 0,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        };

        // Unpartitioned nested column: inclusive matches, strict refuses metrics-only proof.
        assert!(pred.file(&unpart_file, None).may_match());
        assert!(!pred.file_all_match(&unpart_file, None));

        // Disjoint nested column metric still prunes inclusively.
        let disjoint = Predicate::new(
            &schema,
            &get_field().call(vec![col("s"), lit("a")]).eq(lit(99i32)),
        );
        assert!(!disjoint.file(&unpart_file, None).may_match());

        // Partitioned by s.a: partition value proves all_match.
        let spec = PartitionSpec::builder()
            .with_spec_id(1)
            .add_field_with_id(2, 1000, "s_a", Transform::Identity)
            .build();
        let mut part_file = unpart_file;
        part_file.partition_spec_id = 1;
        part_file.partition = vec![Some(Literal::Primitive(PrimitiveLiteral::Int(1)))];
        assert!(pred.file_all_match(&part_file, Some(&spec)));
    }

    #[test]
    fn dotted_top_level_column_binds_before_nested_struct_path() {
        use std::sync::Arc;

        use datafusion::functions::core::get_field;

        use crate::spec::StructType;

        let schema = Schema::builder()
            .with_fields([
                NestedField::optional(1, "s.a", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::optional(
                    2,
                    "s",
                    Type::Struct(StructType::new(vec![Arc::new(NestedField::optional(
                        3,
                        "a",
                        Type::Primitive(PrimitiveType::Int),
                    ))])),
                )
                .into(),
            ])
            .build()
            .expect("schema");

        let top_level = Predicate::new(&schema, &col(r#""s.a""#).eq(lit(1i32)));
        assert_eq!(
            top_level,
            Predicate::Leaf {
                id: 1,
                primitive: PrimitiveType::Int,
                operation: Operation::Eq(PrimitiveLiteral::Int(1)),
                nested: false,
            }
        );

        let nested = Predicate::new(
            &schema,
            &get_field().call(vec![col("s"), lit("a")]).eq(lit(1i32)),
        );
        assert_eq!(
            nested,
            Predicate::Leaf {
                id: 3,
                primitive: PrimitiveType::Int,
                operation: Operation::Eq(PrimitiveLiteral::Int(1)),
                nested: true,
            }
        );
    }

    #[test]
    fn nested_boolean_struct_field_converts_to_boolean_leaf() {
        use std::sync::Arc;

        use datafusion::functions::core::get_field;

        use crate::spec::StructType;

        let schema = Schema::builder()
            .with_fields([NestedField::optional(
                1,
                "s",
                Type::Struct(StructType::new(vec![Arc::new(NestedField::optional(
                    2,
                    "flag",
                    Type::Primitive(PrimitiveType::Boolean),
                ))])),
            )
            .into()])
            .build()
            .expect("schema");

        let expr = get_field().call(vec![col("s"), lit("flag")]);
        let pred = Predicate::new(&schema, &expr);
        assert_eq!(
            pred,
            Predicate::Leaf {
                id: 2,
                primitive: PrimitiveType::Boolean,
                operation: Operation::Eq(PrimitiveLiteral::Boolean(true)),
                nested: true,
            }
        );
        assert!(pred.supported());
    }

    #[test]
    fn nan_domain_excludes_non_nan_equality_and_proves_inequality() {
        let nan_only = Domain {
            lower: None,
            upper: None,
            null: false,
            nan: true,
            ordinary: false,
        };
        assert_eq!(
            nan_only.evaluate(
                &Operation::Eq(PrimitiveLiteral::Double(0.0.into())),
                &PrimitiveType::Double,
            ),
            Truth::FALSE
        );
        assert_eq!(
            nan_only
                .evaluate(
                    &Operation::Eq(PrimitiveLiteral::Double(0.0.into())),
                    &PrimitiveType::Double,
                )
                .not(),
            Truth::TRUE
        );
        assert_eq!(
            nan_only.evaluate(
                &Operation::Eq(PrimitiveLiteral::Double(f64::NAN.into())),
                &PrimitiveType::Double,
            ),
            Truth::TRUE.union(Truth::FALSE)
        );
        let mixed_nan = Domain {
            lower: Some(PrimitiveLiteral::Double(10.0.into())),
            upper: Some(PrimitiveLiteral::Double(10.0.into())),
            null: false,
            nan: true,
            ordinary: true,
        };
        assert!(
            !mixed_nan
                .evaluate(
                    &Operation::Eq(PrimitiveLiteral::Double(0.0.into())),
                    &PrimitiveType::Double,
                )
                .may_match()
        );
    }

    #[test]
    fn multi_level_get_field_binds_nested_struct_and_boolean_leaves() {
        use std::sync::Arc;

        use datafusion::functions::core::get_field;

        use crate::spec::StructType;

        let schema = Schema::builder()
            .with_fields([NestedField::optional(
                1,
                "s",
                Type::Struct(StructType::new(vec![Arc::new(NestedField::optional(
                    2,
                    "inner",
                    Type::Struct(StructType::new(vec![
                        Arc::new(NestedField::optional(
                            3,
                            "b",
                            Type::Primitive(PrimitiveType::String),
                        )),
                        Arc::new(NestedField::optional(
                            4,
                            "flag",
                            Type::Primitive(PrimitiveType::Boolean),
                        )),
                    ])),
                ))])),
            )
            .into()])
            .build()
            .expect("schema");

        let str_expr = get_field()
            .call(vec![col("s"), lit("inner"), lit("b")])
            .eq(lit("x"));
        assert_eq!(
            Predicate::new(&schema, &str_expr),
            Predicate::Leaf {
                id: 3,
                primitive: PrimitiveType::String,
                operation: Operation::Eq(PrimitiveLiteral::String("x".to_string())),
                nested: true,
            }
        );

        let bool_expr = get_field().call(vec![col("s"), lit("inner"), lit("flag")]);
        assert_eq!(
            Predicate::new(&schema, &bool_expr),
            Predicate::Leaf {
                id: 4,
                primitive: PrimitiveType::Boolean,
                operation: Operation::Eq(PrimitiveLiteral::Boolean(true)),
                nested: true,
            }
        );
    }

    #[test]
    fn all_null_and_all_nan_float_files_prove_exact_domain_without_complementary_counts() {
        use std::collections::HashMap;

        use crate::spec::{DataContentType, DataFileFormat};

        let base_file = DataFile {
            content: DataContentType::Data,
            file_path: "data/f.parquet".to_string(),
            file_format: DataFileFormat::Parquet,
            partition: vec![],
            record_count: 2,
            file_size_in_bytes: 100,
            column_sizes: HashMap::new(),
            value_counts: HashMap::from([(1, 2)]),
            null_value_counts: HashMap::new(),
            nan_value_counts: HashMap::new(),
            lower_bounds: HashMap::new(),
            upper_bounds: HashMap::new(),
            block_size_in_bytes: None,
            key_metadata: None,
            split_offsets: vec![],
            equality_ids: vec![],
            sort_order_id: None,
            first_row_id: None,
            partition_spec_id: 0,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        };

        // All-NULL double file without nan_value_counts still proves IS NULL.
        let mut all_null = base_file.clone();
        all_null.null_value_counts.insert(1, 2);
        let is_null = Predicate::leaf(1, &PrimitiveType::Double, Operation::IsNull);
        assert!(is_null.file_all_match(&all_null, None));
        let eq_zero = Predicate::leaf(
            1,
            &PrimitiveType::Double,
            Operation::Eq(PrimitiveLiteral::Double(0.0.into())),
        );
        assert!(!eq_zero.file(&all_null, None).may_match());

        // All-NaN double file without null_value_counts still proves IS NAN and != 0.0.
        let mut all_nan = base_file.clone();
        all_nan.nan_value_counts.insert(1, 2);
        let is_nan = Predicate::leaf(1, &PrimitiveType::Double, Operation::IsNan);
        assert!(is_nan.file_all_match(&all_nan, None));
        assert!(eq_zero.clone().negate().file_all_match(&all_nan, None));
        assert!(!is_null.file(&all_nan, None).may_match());

        // Partial-NULL double file without nan_value_counts remains conservative.
        let mut partial_null = base_file;
        partial_null.null_value_counts.insert(1, 1);
        assert!(!is_null.file_all_match(&partial_null, None));
        assert!(eq_zero.file(&partial_null, None).may_match());
    }

    #[test]
    fn partial_value_counts_treat_missing_rows_as_nullable() {
        use std::collections::HashMap;
        use std::sync::Arc;

        use datafusion::functions::core::get_field;

        use crate::spec::{DataContentType, DataFileFormat, Datum, StructType};

        let schema = Schema::builder()
            .with_fields([NestedField::optional(
                1,
                "s",
                Type::Struct(StructType::new(vec![Arc::new(NestedField::optional(
                    2,
                    "inner",
                    Type::Struct(StructType::new(vec![Arc::new(NestedField::optional(
                        3,
                        "b",
                        Type::Primitive(PrimitiveType::String),
                    ))])),
                ))])),
            )
            .into()])
            .build()
            .expect("schema");

        let file = DataFile {
            content: DataContentType::Data,
            file_path: "data/nested.parquet".to_string(),
            file_format: DataFileFormat::Parquet,
            partition: vec![],
            record_count: 2,
            file_size_in_bytes: 100,
            column_sizes: HashMap::new(),
            value_counts: HashMap::from([(3, 1)]),
            null_value_counts: HashMap::from([(3, 0)]),
            nan_value_counts: HashMap::new(),
            lower_bounds: HashMap::from([(
                3,
                Datum::new(
                    PrimitiveType::String,
                    PrimitiveLiteral::String("x".to_string()),
                ),
            )]),
            upper_bounds: HashMap::from([(
                3,
                Datum::new(
                    PrimitiveType::String,
                    PrimitiveLiteral::String("x".to_string()),
                ),
            )]),
            block_size_in_bytes: None,
            key_metadata: None,
            split_offsets: vec![],
            equality_ids: vec![],
            sort_order_id: None,
            first_row_id: None,
            partition_spec_id: 0,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        };

        let is_null = Predicate::new(
            &schema,
            &get_field()
                .call(vec![col("s"), lit("inner"), lit("b")])
                .is_null(),
        );
        assert!(is_null.file(&file, None).may_match());
        assert!(!is_null.file_all_match(&file, None));

        let eq_x = Predicate::new(
            &schema,
            &get_field()
                .call(vec![col("s"), lit("inner"), lit("b")])
                .eq(lit("x")),
        );
        assert!(eq_x.file(&file, None).may_match());
        assert!(!eq_x.file_all_match(&file, None));
    }

    #[test]
    fn widened_float_cast_preserves_nan_sign_for_total_order() -> datafusion_common::Result<()> {
        use std::collections::HashMap;
        use std::sync::Arc;

        use datafusion::arrow::array::{Float32Array, as_boolean_array};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::prelude::SessionContext;
        use datafusion_common::ToDFSchema;
        use datafusion_expr::cast;

        use crate::spec::{DataContentType, DataFileFormat, Datum};

        let schema = Schema::builder()
            .with_fields([
                NestedField::optional(1, "f", Type::Primitive(PrimitiveType::Float)).into(),
            ])
            .build()
            .expect("schema");
        let arrow = Arc::new(crate::datasource::type_converter::iceberg_schema_to_arrow(
            &schema,
        )?);
        let batch = RecordBatch::try_new(
            Arc::clone(&arrow),
            vec![Arc::new(Float32Array::from(vec![1.0f32, 2.0f32]))],
        )?;
        let file = DataFile {
            content: DataContentType::Data,
            file_path: "data/f.parquet".to_string(),
            file_format: DataFileFormat::Parquet,
            partition: vec![],
            record_count: 2,
            file_size_in_bytes: 100,
            column_sizes: HashMap::new(),
            value_counts: HashMap::from([(1, 2)]),
            null_value_counts: HashMap::from([(1, 0)]),
            nan_value_counts: HashMap::from([(1, 0)]),
            lower_bounds: HashMap::from([(
                1,
                Datum::new(PrimitiveType::Float, PrimitiveLiteral::Float(1.0.into())),
            )]),
            upper_bounds: HashMap::from([(
                1,
                Datum::new(PrimitiveType::Float, PrimitiveLiteral::Float(2.0.into())),
            )]),
            block_size_in_bytes: None,
            key_metadata: None,
            split_offsets: vec![],
            equality_ids: vec![],
            sort_order_id: None,
            first_row_id: None,
            partition_spec_id: 0,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        };
        let neg_nan = f64::from_bits(0xfff8_0000_0000_0000);
        let pos_nan = f64::from_bits(0x7ff8_0000_0000_0000);
        for value in [pos_nan, neg_nan] {
            for op in [
                Operator::Eq,
                Operator::NotEq,
                Operator::Lt,
                Operator::LtEq,
                Operator::Gt,
                Operator::GtEq,
            ] {
                let expr = Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(cast(col("f"), DataType::Float64)),
                    op,
                    Box::new(lit(value)),
                ));
                let expected = SessionContext::new()
                    .state()
                    .create_physical_expr(expr.clone(), &arrow.clone().to_dfschema()?)?
                    .evaluate(&batch)?
                    .into_array(batch.num_rows())?;
                let pred = Predicate::new(&schema, &expr);
                assert!(pred.supported(), "op={op:?} value={value:?}");
                let decoded: Predicate =
                    serde_json::from_slice(&serde_json::to_vec(&pred).expect("encode"))
                        .expect("decode");
                let truth = decoded.file(&file, None);
                let all_match = decoded.file_all_match(&file, None);
                let rows: Vec<bool> = as_boolean_array(expected.as_ref())
                    .iter()
                    .flatten()
                    .collect();
                assert_eq!(rows.len(), 2);
                if rows.iter().any(|&v| v) {
                    assert!(truth.may_match(), "pruned matching rows: {op:?} {value:?}");
                } else {
                    assert!(!truth.may_match(), "failed to prune: {op:?} {value:?}");
                }
                assert_eq!(
                    all_match,
                    rows.iter().all(|&v| v),
                    "all_match mismatch: {op:?} {value:?}"
                );
            }
        }
        Ok(())
    }
}
