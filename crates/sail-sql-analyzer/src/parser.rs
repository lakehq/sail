// SPDX-License-Identifier: Apache-2.0

use chumsky::Parser;
use chumsky::input::Input;
use chumsky::span::SimpleSpan;
use sail_common::spec;
use sail_sql_parser::ast::data_type::DataType;
use sail_sql_parser::ast::expression::{AtomExpr, Expr, FunctionArgument, IntervalLiteral};
use sail_sql_parser::ast::identifier::{ObjectName, QualifiedWildcard};
use sail_sql_parser::ast::query::NamedExpr;
use sail_sql_parser::ast::statement::Statement;
use sail_sql_parser::lexer::create_lexer;
use sail_sql_parser::options::ParserOptions;
use sail_sql_parser::parser::{
    create_data_type_parser, create_expression_parser, create_interval_literal_parser,
    create_named_expression_parser, create_object_name_parser, create_parser,
    create_qualified_wildcard_parser, create_replace_on_expression_parser,
    create_sort_order_parser,
};
use sail_sql_parser::token::{Punctuation, Token};

use crate::error::{SqlError, SqlResult};
use crate::expression::{from_ast_expression, from_ast_order_by};
use crate::literal::datetime::{
    DateValue, TimeValue, TimestampValue, create_date_parser, create_time_parser,
    create_timestamp_parser,
};
use crate::literal::interval::{IntervalValue, parse_unqualified_interval_string};

fn map_parser_input<'a, C>(
    (t, s): &'a (Token<'a>, SimpleSpan<usize, C>),
) -> (&'a Token<'a>, &'a SimpleSpan<usize, C>) {
    (t, s)
}

fn tokenize<'a>(
    input: &'a str,
    options: &ParserOptions,
) -> SqlResult<Vec<(Token<'a>, SimpleSpan<usize>)>> {
    let lexer = create_lexer::<_, chumsky::extra::Err<chumsky::error::Rich<_, _>>>(options);
    lexer.parse(input).into_result().map_err(SqlError::parser)
}

macro_rules! parse {
    ($input:ident, $parser:ident $(,)?) => {{
        let options = ParserOptions::default();
        let length = $input.len();
        let tokens = tokenize($input, &options)?;
        let tokens = tokens
            .as_slice()
            .map((length..length).into(), map_parser_input);
        let parser = $parser::<_, chumsky::extra::Err<chumsky::error::Rich<_, _>>>(&options);
        parser.parse(tokens).into_result().map_err(SqlError::parser)
    }};
}

macro_rules! parse_simple {
    ($input:ident, $parser:ident $(,)?) => {{
        let parser = $parser::<chumsky::extra::Err<chumsky::error::Rich<_, _>>>();
        parser.parse($input).into_result().map_err(SqlError::parser)
    }};
}

pub fn rewrite_positional_parameter_markers(s: &str) -> SqlResult<(String, usize)> {
    let tokens = tokenize(s, &ParserOptions::default())?;

    let mut output = String::with_capacity(s.len());
    let mut last = 0;
    let mut count = 0;
    for (token, span) in tokens {
        if matches!(token, Token::Punctuation(Punctuation::QuestionMark)) {
            count += 1;
            output.push_str(&s[last..span.start]);
            output.push('$');
            output.push_str(&count.to_string());
            last = span.end;
        }
    }
    output.push_str(&s[last..]);
    Ok((output, count))
}

pub fn parse_data_type(s: &str) -> SqlResult<DataType> {
    parse!(s, create_data_type_parser)
}

pub fn parse_expression(s: &str) -> SqlResult<Expr> {
    parse!(s, create_expression_parser)
}

pub fn parse_replace_on_expression(s: &str) -> SqlResult<Expr> {
    parse!(s, create_replace_on_expression_parser)
}

/// Ignores SQL comments and decodes string literals for native configuration settings.
pub fn parse_native_config_value(s: &str) -> SqlResult<String> {
    let tokens = tokenize(s, &ParserOptions::default())?;
    let mut value = String::with_capacity(s.len());
    let mut last = 0;
    for (token, span) in tokens {
        if matches!(
            token,
            Token::SingleLineComment { .. } | Token::MultiLineComment { .. }
        ) {
            value.push_str(&s[last..span.start]);
            last = span.end;
        }
    }
    value.push_str(&s[last..]);
    match parse_expression(&value).and_then(from_ast_expression) {
        Ok(spec::Expr::Literal(spec::Literal::Utf8 { value: Some(value) })) => Ok(value),
        _ => Ok(value.trim().to_string()),
    }
}

/// Parses a `char(N)` or `varchar(N)` type string and returns `(length, is_char_padded)`.
pub fn parse_char_varchar_type(s: &str) -> Option<(usize, bool)> {
    match crate::data_type::parse_data_type(s) {
        Ok(spec::DataType::ConfiguredUtf8 {
            utf8_type: spec::Utf8Type::Char { length },
        }) if (1..=255).contains(&length) => Some((length as usize, true)),
        Ok(spec::DataType::ConfiguredUtf8 {
            utf8_type: spec::Utf8Type::VarChar { length },
        }) if (1..=65_535).contains(&length) => Some((length as usize, false)),
        _ => None,
    }
}

/// Lightweight structural outline of a parsed SQL expression for schema dependency and predicate
/// inspection without exposing `sail_common::spec` types.
#[derive(Debug, Clone)]
pub enum SqlExprOutline {
    Attribute(Vec<String>),
    ExtractValue {
        child: Box<SqlExprOutline>,
        extraction: Box<SqlExprOutline>,
        string_key: Option<String>,
    },
    Lambda {
        param_roots: Vec<String>,
        body: Box<SqlExprOutline>,
    },
    Subquery,
    Compound(Vec<SqlExprOutline>),
}

fn spec_expr_to_outline(expr: &spec::Expr) -> SqlExprOutline {
    match expr {
        spec::Expr::UnresolvedAttribute { name, .. } => SqlExprOutline::Attribute(
            name.parts()
                .iter()
                .map(|part| part.as_ref().to_owned())
                .collect(),
        ),
        spec::Expr::UnresolvedExtractValue { child, extraction } => {
            let string_key = match extraction.as_ref() {
                spec::Expr::Literal(spec::Literal::Utf8 { value }) => value.clone(),
                _ => None,
            };
            SqlExprOutline::ExtractValue {
                child: Box::new(spec_expr_to_outline(child)),
                extraction: Box::new(spec_expr_to_outline(extraction)),
                string_key,
            }
        }
        spec::Expr::LambdaFunction {
            arguments,
            function,
        } => SqlExprOutline::Lambda {
            param_roots: arguments
                .iter()
                .filter_map(|arg| arg.name.parts().first().map(|p| p.as_ref().to_owned()))
                .collect(),
            body: Box::new(spec_expr_to_outline(function)),
        },
        spec::Expr::ScalarSubquery { .. }
        | spec::Expr::Exists { .. }
        | spec::Expr::InSubquery { .. } => SqlExprOutline::Subquery,
        other => {
            let mut children = Vec::new();
            match other {
                spec::Expr::UnresolvedFunction(func) => {
                    for a in &func.arguments {
                        children.push(spec_expr_to_outline(a));
                    }
                    for (_, a) in &func.named_arguments {
                        children.push(spec_expr_to_outline(a));
                    }
                    if let Some(filter) = &func.filter {
                        children.push(spec_expr_to_outline(filter));
                    }
                    if let Some(order_by) = &func.order_by {
                        for s in order_by {
                            children.push(spec_expr_to_outline(&s.child));
                        }
                    }
                }
                spec::Expr::Alias { expr: inner, .. }
                | spec::Expr::Cast { expr: inner, .. }
                | spec::Expr::NamedArgument { value: inner, .. }
                | spec::Expr::IdentifierClause { expr: inner }
                | spec::Expr::SortOrder(spec::SortOrder { child: inner, .. })
                | spec::Expr::IsNull(inner)
                | spec::Expr::IsNotNull(inner)
                | spec::Expr::IsTrue(inner)
                | spec::Expr::IsNotTrue(inner)
                | spec::Expr::IsFalse(inner)
                | spec::Expr::IsNotFalse(inner)
                | spec::Expr::IsUnknown(inner)
                | spec::Expr::IsNotUnknown(inner) => {
                    children.push(spec_expr_to_outline(inner));
                }
                spec::Expr::IsDistinctFrom { left, right }
                | spec::Expr::IsNotDistinctFrom { left, right } => {
                    children.push(spec_expr_to_outline(left));
                    children.push(spec_expr_to_outline(right));
                }
                spec::Expr::CallFunction { arguments, .. } => {
                    for a in arguments {
                        children.push(spec_expr_to_outline(a));
                    }
                }
                spec::Expr::InList { expr, list, .. } => {
                    children.push(spec_expr_to_outline(expr));
                    for item in list {
                        children.push(spec_expr_to_outline(item));
                    }
                }
                spec::Expr::Between {
                    expr, low, high, ..
                } => {
                    children.push(spec_expr_to_outline(expr));
                    children.push(spec_expr_to_outline(low));
                    children.push(spec_expr_to_outline(high));
                }
                spec::Expr::SimilarTo { expr, pattern, .. } => {
                    children.push(spec_expr_to_outline(expr));
                    children.push(spec_expr_to_outline(pattern));
                }
                spec::Expr::UpdateFields {
                    struct_expression,
                    value_expression,
                    ..
                } => {
                    children.push(spec_expr_to_outline(struct_expression));
                    if let Some(v) = value_expression {
                        children.push(spec_expr_to_outline(v));
                    }
                }
                spec::Expr::Window {
                    window_function,
                    window,
                } => {
                    children.push(spec_expr_to_outline(window_function));
                    if let spec::Window::Unnamed {
                        partition_by,
                        order_by,
                        ..
                    } = window
                    {
                        for p in partition_by {
                            children.push(spec_expr_to_outline(p));
                        }
                        for o in order_by {
                            children.push(spec_expr_to_outline(&o.child));
                        }
                    }
                }
                spec::Expr::Rollup(list) | spec::Expr::Cube(list) => {
                    for item in list {
                        children.push(spec_expr_to_outline(item));
                    }
                }
                spec::Expr::GroupingSets(sets) => {
                    for set in sets {
                        for item in set {
                            children.push(spec_expr_to_outline(item));
                        }
                    }
                }
                _ => {}
            }
            SqlExprOutline::Compound(children)
        }
    }
}

/// Parses a SQL expression string into a lightweight structural outline.
pub fn parse_sql_expr_outline(s: &str) -> SqlResult<SqlExprOutline> {
    let ast = parse_expression(s)?;
    let expr = from_ast_expression(ast)?;
    Ok(spec_expr_to_outline(&expr))
}

pub fn parse_statements(s: &str) -> SqlResult<Vec<Statement>> {
    parse!(s, create_parser)
}

/// Parses a SQL string containing exactly one statement into an AST.
pub fn parse_one_statement(s: &str) -> SqlResult<Statement> {
    let mut plan = parse_statements(s)?;
    match (plan.pop(), plan.is_empty()) {
        (Some(x), true) => Ok(x),
        _ => Err(SqlError::invalid("expected one statement")),
    }
}

pub fn parse_object_name(s: &str) -> SqlResult<ObjectName> {
    parse!(s, create_object_name_parser)
}

pub fn parse_qualified_wildcard(s: &str) -> SqlResult<QualifiedWildcard> {
    parse!(s, create_qualified_wildcard_parser)
}

fn contains_parenthesized_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Atom(AtomExpr::Nested(..) | AtomExpr::Tuple(..)) => true,
        Expr::Atom(AtomExpr::Function(function)) => {
            function.arguments.arguments.as_ref().is_some_and(|args| {
                args.items().any(|arg| match arg {
                    FunctionArgument::Named(_, _, expr) | FunctionArgument::Unnamed(expr) => {
                        contains_parenthesized_expr(expr)
                    }
                })
            })
        }
        Expr::Field(base, _, _) | Expr::UnaryOperator(_, base) => contains_parenthesized_expr(base),
        Expr::BinaryOperator(left, _, right) => {
            contains_parenthesized_expr(left) || contains_parenthesized_expr(right)
        }
        _ => false,
    }
}

pub fn parse_sort_order(s: &str) -> SqlResult<Vec<spec::SortOrder>> {
    let orders = parse!(s, create_sort_order_parser)?;
    if orders
        .iter()
        .any(|order| contains_parenthesized_expr(&order.expr))
    {
        return Err(SqlError::invalid(
            "unexpected parenthesized expression in sort order",
        ));
    }
    orders.into_iter().map(from_ast_order_by).collect()
}

pub fn parse_named_expression(s: &str) -> SqlResult<NamedExpr> {
    parse!(s, create_named_expression_parser)
}

pub(crate) fn parse_interval_literal(s: &str) -> SqlResult<IntervalLiteral> {
    parse!(s, create_interval_literal_parser)
}

pub fn parse_interval(s: &str) -> SqlResult<IntervalValue> {
    parse_unqualified_interval_string(s, false)
}

pub fn parse_date(s: &str) -> SqlResult<DateValue> {
    parse_simple!(s, create_date_parser)
}

pub fn parse_timestamp(s: &str) -> SqlResult<TimestampValue<'_>> {
    parse_simple!(s, create_timestamp_parser)
}

pub fn parse_time(s: &str) -> SqlResult<TimeValue> {
    parse_simple!(s, create_time_parser)
}

#[cfg(test)]
mod tests {
    use sail_sql_parser::ast::query::Query;
    use sail_sql_parser::ast::statement::{DescribeItem, Statement};
    use sail_sql_parser::tree::TreeText;

    use crate::error::SqlResult;
    use crate::parser::{parse_one_statement, parse_statements};

    #[test]
    fn test_parse() -> SqlResult<()> {
        let sql = "/* */ ; SELECT 1;;; SELECT 2";
        let tree = parse_statements(sql)?;
        assert!(matches!(
            tree.as_slice(),
            [
                Statement::Query(Query { .. }),
                Statement::Query(Query { .. }),
            ]
        ));
        Ok(())
    }

    #[test]
    fn test_hint_requires_parameters_inside_parentheses() {
        for hint in ["REPARTITION", "COALESCE", "UNKNOWN_HINT"] {
            let sql = format!("SELECT /*+ {hint}() */ 1");
            assert!(parse_one_statement(&sql).is_err(), "{sql}");
        }
        assert!(parse_one_statement("SELECT /*+ REPARTITION */ 1").is_ok());
    }

    #[test]
    fn test_unparse() -> SqlResult<()> {
        let hint_sql = "SELECT /*+ REPARTITION ( 3 , id ) , COALESCE ( 2 ) */ id FROM t ";
        assert_eq!(parse_one_statement(hint_sql)?.text(), hint_sql);
        assert_eq!(
            parse_one_statement("/* */ SELECT 1+1")?.text(),
            "SELECT 1 + 1 "
        );
        assert_eq!(
            parse_one_statement("Select  2*3 +(4*5)AS a, b '\\x01', $1,? -- comment")?.text(),
            "SELECT 2 * 3 + ( 4 * 5 ) AS a , b '\\x01' , $1 , ? "
        );
        assert_eq!(
            parse_one_statement("SELECT foo(0), cast(1L as decimal(10, -1)) FROM a.b")?.text(),
            "SELECT foo ( 0 ) , CAST ( 1L AS DECIMAL ( 10 , -1 ) ) FROM a . b "
        );
        assert_eq!(
            parse_one_statement("SELECT U&\"a#2014b#+002014c\"   UESCAPE '#'")?.text(),
            "SELECT U&\"a#2014b#+002014c\" UESCAPE '#' "
        );
        assert_eq!(
            parse_one_statement("SET k=` a;b``c `")?.text(),
            "SET k = ` a;b``c ` "
        );
        Ok(())
    }

    #[test]
    fn test_unparse_quoted_identifiers() -> SqlResult<()> {
        use crate::statement::from_ast_statement;

        for (sql, expected) in [
            (
                "select `source rows`.`a.b` as `out-put`, 'it\\'s a string' as `select` \
                 from `db name`.`table``name` as `source rows`",
                "SELECT `source rows` . `a.b` AS `out-put` , 'it\\'s a string' AS `select` \
                 FROM `db name` . `table``name` AS `source rows` ",
            ),
            (
                "SELECT `part-key`,`part``key`,`select`,`123`,`café name` FROM `weird table`",
                "SELECT `part-key` , `part``key` , `select` , `123` , `café name` FROM `weird table` ",
            ),
            (
                "CREATE VIEW `saved view` AS SELECT `part key` AS `out.name`, \
                 'it\\'s a string' AS `quoted``literal` FROM `source table` WHERE `part key`>0",
                "CREATE VIEW `saved view` AS SELECT `part key` AS `out.name` , \
                 'it\\'s a string' AS `quoted``literal` FROM `source table` WHERE `part key` > 0 ",
            ),
        ] {
            let statement = parse_one_statement(sql)?;
            let text = statement.text();
            assert_eq!(text, expected);
            assert_eq!(
                from_ast_statement(parse_one_statement(&text)?)?,
                from_ast_statement(statement)?,
                "{sql}"
            );
        }
        Ok(())
    }

    #[test]
    fn test_call_procedure() -> SqlResult<()> {
        let statement = parse_one_statement(
            "CALL sail.system.rollback_to_snapshot(table => 'events', snapshot_id => 42)",
        )?;
        assert!(matches!(statement, Statement::CallProcedure { .. }));
        assert_eq!(
            statement.text(),
            "CALL sail . system . rollback_to_snapshot ( table => 'events' , snapshot_id => 42 ) "
        );
        Ok(())
    }

    #[test]
    fn test_lakehouse_command_targets() -> SqlResult<()> {
        use sail_common::spec::{CommandNode, LakehouseCommandTarget, ObjectName, Plan};

        for command in ["DESCRIBE DETAIL", "DESCRIBE HISTORY", "OPTIMIZE", "VACUUM"] {
            for (target, expected) in [
                (
                    "'relative-table'",
                    LakehouseCommandTarget::Path("relative-table".to_string()),
                ),
                (
                    "'./relative-table'",
                    LakehouseCommandTarget::Path("./relative-table".to_string()),
                ),
                (
                    "delta.`relative-table`",
                    LakehouseCommandTarget::Table(ObjectName::from(["delta", "relative-table"])),
                ),
                (
                    "delta.`/absolute-table`",
                    LakehouseCommandTarget::Table(ObjectName::from(["delta", "/absolute-table"])),
                ),
            ] {
                let sql = format!("{command} {target}");
                let plan = crate::statement::from_ast_statement(parse_one_statement(&sql)?)?;
                assert!(matches!(
                    &plan,
                    Plan::Command(plan) if matches!(
                        &plan.node,
                        CommandNode::CallTableProcedure { target, .. } if target == &expected
                    )
                ));
            }
        }
        Ok(())
    }

    // SPDX-SnippetBegin
    // SPDX-License-Identifier: Apache-2.0
    // SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/b4199811353b4205e5ab1c6b095d086601bd74e8/spark/src/test/scala/io/delta/sql/parser/DeltaSqlParserSuite.scala#L243-L293
    #[test]
    fn test_reorg_purge() -> SqlResult<()> {
        use sail_common::spec::{
            CommandNode, CommandPlan, Expr, LakehouseCommandTarget, Literal, ObjectName, Plan,
        };

        use crate::statement::from_ast_statement;

        let predicate = "reorg = 1 AND apply = 2 AND purge = 3";
        for (target, name) in [
            (
                "delta.`/path/to/tbl`",
                ObjectName::from(["delta", "/path/to/tbl"]),
            ),
            ("apply", ObjectName::bare("apply")),
            ("purge", ObjectName::bare("purge")),
            ("reorg", ObjectName::bare("reorg")),
        ] {
            let sql = format!("REORG TABLE {target} WHERE {predicate} APPLY (PURGE)");
            assert_eq!(
                from_ast_statement(parse_one_statement(&sql)?)?,
                Plan::Command(CommandPlan::new(CommandNode::CallTableProcedure {
                    format: "delta".to_string(),
                    procedure: "reorg".to_string(),
                    target: LakehouseCommandTarget::Table(name),
                    arguments: vec![(
                        "predicate".into(),
                        Expr::Literal(Literal::Utf8 {
                            value: Some(predicate.into()),
                        })
                    )],
                })),
            );
        }
        for sql in [
            "REORG t APPLY (PURGE)",
            "REORG TABLE t",
            "REORG TABLE t APPLY PURGE",
            "REORG TABLE t APPLY (PURGE) WHERE id = 1",
            "REORG TABLE t APPLY (UPGRADE UNIFORM)",
        ] {
            assert!(parse_one_statement(sql).is_err(), "{sql}");
        }
        Ok(())
    }
    // SPDX-SnippetEnd

    #[test]
    fn test_generate() -> SqlResult<()> {
        use sail_common::spec::{
            CommandNode, CommandPlan, Expr, LakehouseCommandTarget, Literal, ObjectName, Plan,
        };

        use crate::statement::from_ast_statement;

        for (sql, mode, target) in [
            (
                "GENERATE symlink_format_manifest FOR TABLE t",
                "symlink_format_manifest",
                ObjectName::from(["t"]),
            ),
            (
                "GENERATE symlink_ForMat_Manifest FOR TABLE db.t",
                "symlink_ForMat_Manifest",
                ObjectName::from(["db", "t"]),
            ),
            (
                "GENERATE `symlink_format_manifest` FOR TABLE delta.`/tmp/my table`",
                "symlink_format_manifest",
                ObjectName::from(["delta", "/tmp/my table"]),
            ),
        ] {
            assert_eq!(
                from_ast_statement(parse_one_statement(sql)?)?,
                Plan::Command(CommandPlan::new(CommandNode::CallTableProcedure {
                    format: "delta".into(),
                    procedure: "generate".into(),
                    target: LakehouseCommandTarget::Table(target),
                    arguments: vec![(
                        "mode".into(),
                        Expr::Literal(Literal::Utf8 {
                            value: Some(mode.into()),
                        }),
                    )],
                })),
            );
        }
        for sql in [
            "GENERATE FOR TABLE t",
            "GENERATE symlink_format_manifest TABLE t",
            "GENERATE symlink_format_manifest FOR t",
            "GENERATE symlink_format_manifest FOR TABLE '/tmp/table'",
            "GENERATE symlink_format_manifest FOR TABLE t EXTRA",
        ] {
            assert!(parse_one_statement(sql).is_err(), "{sql}");
        }
        Ok(())
    }

    #[test]
    fn test_drop_feature() -> SqlResult<()> {
        use sail_common::spec::{
            CommandNode, CommandPlan, Expr, LakehouseCommandTarget, Literal, ObjectName, Plan,
        };

        use crate::statement::from_ast_statement;

        for (name, suffix) in [
            ("feature", ""),
            ("'feature'", " TRUNCATE HISTORY"),
            ("`feature`", ""),
        ] {
            let sql = format!("ALTER TABLE db.feature DROP FEATURE {name}{suffix}");
            assert_eq!(
                from_ast_statement(parse_one_statement(&sql)?)?,
                Plan::Command(CommandPlan::new(CommandNode::CallTableProcedure {
                    format: "delta".into(),
                    procedure: "drop_feature".into(),
                    target: LakehouseCommandTarget::Table(ObjectName::from(["db", "feature"])),
                    arguments: vec![
                        (
                            "feature".into(),
                            Expr::Literal(Literal::Utf8 {
                                value: Some("feature".into())
                            })
                        ),
                        (
                            "truncate_history".into(),
                            Expr::Literal(Literal::Boolean {
                                value: Some(!suffix.is_empty())
                            })
                        ),
                    ],
                })),
            );
        }
        for sql in [
            "ALTER TABLE t DROP FEATURE",
            "ALTER TABLE t DROP FEATURE deletionVectors TRUNCATE",
            "ALTER TABLE t DROP FEATURE deletionVectors HISTORY",
            "ALTER TABLE t DROP FEATURE a, b",
        ] {
            assert!(parse_one_statement(sql).is_err(), "{sql}");
        }
        Ok(())
    }

    #[test]
    fn test_sync_identity() -> SqlResult<()> {
        use sail_common::spec::{AlterTableOperation, CommandNode, CommandPlan, ObjectName, Plan};

        use crate::statement::from_ast_statement;

        for (sql, expected_table, expected_col) in [
            (
                "ALTER TABLE t ALTER COLUMN id SYNC IDENTITY",
                ObjectName::bare("t"),
                ObjectName::bare("id"),
            ),
            (
                "ALTER TABLE t ALTER id SYNC IDENTITY",
                ObjectName::bare("t"),
                ObjectName::bare("id"),
            ),
            (
                "ALTER TABLE db.t CHANGE COLUMN id SYNC IDENTITY",
                ObjectName::from(["db", "t"]),
                ObjectName::bare("id"),
            ),
            (
                "ALTER TABLE db.t CHANGE id SYNC IDENTITY",
                ObjectName::from(["db", "t"]),
                ObjectName::bare("id"),
            ),
            (
                "ALTER TABLE delta.`/tmp/tbl` ALTER COLUMN `My Id` sync identity",
                ObjectName::from(["delta", "/tmp/tbl"]),
                ObjectName::bare("My Id"),
            ),
            (
                "ALTER TABLE t ALTER COLUMN s.a SYNC IDENTITY",
                ObjectName::bare("t"),
                ObjectName::from(["s", "a"]),
            ),
            (
                "ALTER TABLE t ALTER `column` SYNC IDENTITY",
                ObjectName::bare("t"),
                ObjectName::bare("column"),
            ),
            (
                "ALTER TABLE t ALTER column SYNC IDENTITY",
                ObjectName::bare("t"),
                ObjectName::bare("column"),
            ),
            (
                "ALTER TABLE t CHANGE column SYNC IDENTITY",
                ObjectName::bare("t"),
                ObjectName::bare("column"),
            ),
            (
                "ALTER TABLE t ALTER COLUMN column SYNC IDENTITY",
                ObjectName::bare("t"),
                ObjectName::bare("column"),
            ),
            (
                "ALTER TABLE t ALTER column.a SYNC IDENTITY",
                ObjectName::bare("t"),
                ObjectName::from(["column", "a"]),
            ),
        ] {
            assert_eq!(
                from_ast_statement(parse_one_statement(sql)?)?,
                Plan::Command(CommandPlan::new(CommandNode::AlterTable {
                    table: expected_table,
                    if_exists: false,
                    operation: AlterTableOperation::SyncIdentity { name: expected_col },
                })),
                "{sql}"
            );
        }

        // Non-SYNC ALTER COLUMN operations also work on an unquoted column literally named `column`.
        for sql in [
            "ALTER TABLE t ALTER column COMMENT 'hi'",
            "ALTER TABLE t CHANGE column COMMENT 'hi'",
            "ALTER TABLE t ALTER COLUMN column COMMENT 'hi'",
        ] {
            assert_eq!(
                from_ast_statement(parse_one_statement(sql)?)?,
                Plan::Command(CommandPlan::new(CommandNode::AlterTable {
                    table: ObjectName::bare("t"),
                    if_exists: false,
                    operation: AlterTableOperation::AlterColumns {
                        changes: vec![sail_common::spec::ColumnChange::Comment {
                            path: vec!["column".to_string()],
                            comment: Some("hi".to_string()),
                        }],
                    },
                })),
                "{sql}"
            );
        }

        // SYNC remains a non-reserved identifier in ordinary queries.
        assert!(parse_one_statement("SELECT 1 AS sync").is_ok());
        assert!(parse_one_statement("SELECT sync FROM t").is_ok());

        for sql in [
            "ALTER TABLE t ALTER COLUMN id SYNC",
            "ALTER TABLE t ALTER COLUMN id IDENTITY",
            "ALTER TABLE t SYNC IDENTITY",
        ] {
            assert!(parse_one_statement(sql).is_err(), "{sql}");
        }
        Ok(())
    }

    #[test]
    fn test_restore_statement() -> SqlResult<()> {
        use sail_common::spec::{
            CommandNode, CommandPlan, Expr, LakehouseCommandTarget, Literal, ObjectName, Plan,
        };

        use crate::statement::from_ast_statement;

        for (sql, expected_target, expected_key, expected_value) in [
            (
                "RESTORE TABLE t TO VERSION AS OF 1",
                LakehouseCommandTarget::Table(ObjectName::bare("t")),
                "version",
                Expr::Literal(Literal::Int32 { value: Some(1) }),
            ),
            (
                "RESTORE t TO VERSION AS OF 0",
                LakehouseCommandTarget::Table(ObjectName::bare("t")),
                "version",
                Expr::Literal(Literal::Int32 { value: Some(0) }),
            ),
            (
                "RESTORE TABLE t VERSION AS OF 2",
                LakehouseCommandTarget::Table(ObjectName::bare("t")),
                "version",
                Expr::Literal(Literal::Int32 { value: Some(2) }),
            ),
            (
                "RESTORE db.t VERSION AS OF 3",
                LakehouseCommandTarget::Table(ObjectName::from(["db", "t"])),
                "version",
                Expr::Literal(Literal::Int32 { value: Some(3) }),
            ),
            (
                "RESTORE TABLE delta.`/tmp/delta_table` TO VERSION AS OF 0",
                LakehouseCommandTarget::Table(ObjectName::from(["delta", "/tmp/delta_table"])),
                "version",
                Expr::Literal(Literal::Int32 { value: Some(0) }),
            ),
            (
                "RESTORE '/tmp/delta_table' TO TIMESTAMP AS OF '2024-01-01 00:00:00'",
                LakehouseCommandTarget::Path("/tmp/delta_table".to_string()),
                "timestamp",
                Expr::Literal(Literal::Utf8 {
                    value: Some("2024-01-01 00:00:00".to_string()),
                }),
            ),
            (
                "RESTORE TABLE cat.db.t TO TIMESTAMP AS OF '2024-01-01'",
                LakehouseCommandTarget::Table(ObjectName::from(["cat", "db", "t"])),
                "timestamp",
                Expr::Literal(Literal::Utf8 {
                    value: Some("2024-01-01".to_string()),
                }),
            ),
        ] {
            let plan = from_ast_statement(parse_one_statement(sql)?)?;
            assert_eq!(
                plan,
                Plan::Command(CommandPlan::new(CommandNode::CallTableProcedure {
                    format: "delta".to_string(),
                    procedure: "restore".to_string(),
                    target: expected_target,
                    arguments: vec![(expected_key.into(), expected_value)],
                })),
                "{sql}"
            );
        }

        // Verify RESTORE remains a non-reserved keyword usable as an identifier.
        let select = from_ast_statement(parse_one_statement("SELECT restore FROM restore")?)?;
        assert!(matches!(select, Plan::Query(_)));

        // Verify timestamp expression (e.g. current_timestamp() - INTERVAL 1 DAY) parses.
        let expr_restore = from_ast_statement(parse_one_statement(
            "RESTORE TABLE t TO TIMESTAMP AS OF current_timestamp() - INTERVAL 1 DAY",
        )?)?;
        assert!(matches!(
            expr_restore,
            Plan::Command(CommandPlan {
                node: CommandNode::CallTableProcedure { ref procedure, ref arguments, .. },
                ..
            }) if procedure == "restore" && arguments.len() == 1 && arguments[0].0.as_ref() == "timestamp"
        ));

        Ok(())
    }

    #[test]
    fn test_optimize_predicate_preserves_semantics() -> SqlResult<()> {
        use sail_common::spec;

        use crate::expression::from_ast_expression;
        use crate::parser::parse_expression;
        use crate::statement::from_ast_statement;

        for (predicate_sql, expected_sql, column) in [
            ("`part key` = 1", "`part key` = 1", "part key"),
            ("`part.key` = 1", "`part.key` = 1", "part.key"),
            ("`part-key` = 1", "`part-key` = 1", "part-key"),
            ("`part``key` = 1", "`part``key` = 1", "part`key"),
            ("`select` = 1", "`select` = 1", "select"),
            ("`123` = 1", "`123` = 1", "123"),
            ("`café name` = 1", "`café name` = 1", "café name"),
            ("`part key`\t=\r\n  1", "`part key` = 1", "part key"),
            (
                "`part key` /* WHERE ZORDER BY (ignored) */ = 1",
                "`part key` = 1",
                "part key",
            ),
            (
                "`part key` -- WHERE ZORDER BY (ignored)\n = 1",
                "`part key` = 1",
                "part key",
            ),
            (
                "`part key` = 1 /* ZORDER BY (ignored) */",
                "`part key` = 1",
                "part key",
            ),
            (
                "`WHERE ZORDER BY` = 1",
                "`WHERE ZORDER BY` = 1",
                "WHERE ZORDER BY",
            ),
            ("zorder = 1", "zorder = 1", "zorder"),
        ] {
            for (suffix, zorder_sql) in [
                ("", None),
                (" ZORDER BY id", Some("ZORDER BY id ")),
                (" ZORDER BY (id)", Some("ZORDER BY ( id ) ")),
            ] {
                let sql = format!("OPTIMIZE t WHERE {predicate_sql}{suffix}");
                let statement = parse_one_statement(&sql)?;
                let Statement::Optimize {
                    predicate: Some(predicate),
                    zorder,
                    ..
                } = &statement
                else {
                    unreachable!("expected OPTIMIZE with a predicate: {sql}");
                };
                let predicate_text = predicate.condition.text();
                assert_eq!(predicate_text.trim(), expected_sql, "{sql}");
                assert_eq!(zorder.is_some(), zorder_sql.is_some(), "{sql}");

                for condition in [
                    from_ast_expression(predicate.condition.clone())?,
                    from_ast_expression(parse_expression(&predicate_text)?)?,
                ] {
                    let spec::Expr::UnresolvedFunction(function) = condition else {
                        unreachable!("expected equality: {sql}");
                    };
                    assert_eq!(function.function_name, spec::ObjectName::bare("=="));
                    assert_eq!(
                        function.arguments,
                        vec![
                            spec::Expr::UnresolvedAttribute {
                                name: spec::ObjectName::bare(column),
                                plan_id: None,
                                is_metadata_column: false,
                            },
                            spec::Expr::Literal(spec::Literal::Int32 { value: Some(1) }),
                        ],
                        "{sql}"
                    );
                }

                let mut arguments = vec![(
                    "predicate".into(),
                    spec::Expr::Literal(spec::Literal::Utf8 {
                        value: Some(expected_sql.to_string()),
                    }),
                )];
                if let Some(zorder_sql) = zorder_sql {
                    arguments.push((
                        "zorder".into(),
                        spec::Expr::Literal(spec::Literal::Utf8 {
                            value: Some(zorder_sql.to_string()),
                        }),
                    ));
                }
                assert_eq!(
                    from_ast_statement(statement)?,
                    spec::Plan::Command(spec::CommandPlan::new(
                        spec::CommandNode::CallTableProcedure {
                            format: "delta".to_string(),
                            procedure: "optimize".to_string(),
                            target: spec::LakehouseCommandTarget::Table(spec::ObjectName::bare(
                                "t",
                            )),
                            arguments,
                        }
                    )),
                    "{sql}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn test_optimize_predicate_boundaries() -> SqlResult<()> {
        use sail_common::spec;

        use crate::expression::from_ast_expression;

        let predicate_sql = "`part key` = 'WHERE ZORDER BY (ignored); it\\'s a string'";
        let sql = format!(
            "OPTIMIZE t WHERE /* before */ {predicate_sql} /* after */ ZORDER BY (id); SELECT 1"
        );
        let statements = parse_statements(&sql)?;
        let [
            Statement::Optimize {
                predicate: Some(predicate),
                zorder: Some(_),
                ..
            },
            Statement::Query(_),
        ] = statements.as_slice()
        else {
            unreachable!("expected OPTIMIZE followed by SELECT");
        };
        let predicate_text = predicate.condition.text();
        assert_eq!(predicate_text.trim(), predicate_sql);
        for condition in [
            from_ast_expression(predicate.condition.clone())?,
            from_ast_expression(crate::parser::parse_expression(&predicate_text)?)?,
        ] {
            let spec::Expr::UnresolvedFunction(function) = condition else {
                unreachable!("expected equality");
            };
            assert_eq!(function.function_name, spec::ObjectName::bare("=="));
            assert_eq!(
                function.arguments,
                vec![
                    spec::Expr::UnresolvedAttribute {
                        name: spec::ObjectName::bare("part key"),
                        plan_id: None,
                        is_metadata_column: false,
                    },
                    spec::Expr::Literal(spec::Literal::Utf8 {
                        value: Some("WHERE ZORDER BY (ignored); it's a string".to_string()),
                    }),
                ]
            );
        }

        for sql in [
            "OPTIMIZE t WHERE",
            "OPTIMIZE t WHERE `part key` =",
            "OPTIMIZE t WHERE `part key` = 1 AND ZORDER BY (id)",
            "OPTIMIZE t WHERE `part key` = 1 ZORDER BY",
            "OPTIMIZE t WHERE `part key` = 1 SELECT 1",
        ] {
            assert!(parse_one_statement(sql).is_err(), "{sql}");
        }
        Ok(())
    }

    #[test]
    fn test_describe_table_and_query_disambiguation() -> SqlResult<()> {
        for sql in [
            "DESCRIBE t",
            "DESC default.t",
            "DESCRIBE TABLE t",
            "DESCRIBE table",
            "DESCRIBE table.t",
            "DESCRIBE TABLE table",
            "DESCRIBE TABLE table.t",
            "DESCRIBE EXTENDED t",
            "DESCRIBE TABLE FORMATTED t",
            "DESCRIBE FORMATTED t PARTITION (p = 1) c",
            "DESCRIBE formatted",
            "DESCRIBE TABLE formatted",
            "DESCRIBE TABLE formatted.t",
            "DESCRIBE TABLE formatted PARTITION (p = 1)",
            "DESCRIBE TABLE extended",
            "DESCRIBE TABLE extended.t",
            "DESCRIBE TABLE extended PARTITION (p = 1)",
            "DESCRIBE SELECT a",
            "DESCRIBE SELECT 1m",
            "DESCRIBE SELECT `1`",
            "DESCRIBE VALUES x",
            "DESCRIBE QUERY t",
            "DESCRIBE `query`",
        ] {
            assert!(
                matches!(
                    parse_one_statement(sql)?,
                    Statement::Describe {
                        item: DescribeItem::Table { .. },
                        ..
                    }
                ),
                "{sql}"
            );
        }
        for sql in [
            "DESCRIBE SELECT 1",
            "DESCRIBE SELECT 1L",
            "DESCRIBE SELECT 1.2",
            "DESCRIBE SELECT a FROM t",
            "DESCRIBE TABLE t ORDER BY a",
            "DESCRIBE VALUES (1)",
            "DESCRIBE VALUES 1",
            "DESCRIBE (SELECT 1)",
            "DESCRIBE WITH s AS (SELECT 1) SELECT * FROM s",
            "DESCRIBE QUERY SELECT a",
            "DESCRIBE QUERY SELECT a FROM t",
            "DESCRIBE QUERY TABLE t",
            "DESCRIBE QUERY WITH s AS (SELECT 1) SELECT * FROM s",
        ] {
            assert!(
                matches!(
                    parse_one_statement(sql)?,
                    Statement::Describe {
                        item: DescribeItem::Query { .. },
                        ..
                    }
                ),
                "{sql}"
            );
        }
        for sql in [
            "DESCRIBE SELECT a FROM",
            "DESCRIBE t c unexpected",
            "DESCRIBE QUERY SELECT 1 unexpected trailing",
        ] {
            assert!(parse_one_statement(sql).is_err(), "{sql}");
        }
        Ok(())
    }

    #[test]
    fn test_describe_statement_boundaries() -> SqlResult<()> {
        let statements = parse_statements(
            "DESCRIBE SELECT a /* table and column */; \
             DESCRIBE SELECT a FROM t /* query */; \
             EXPLAIN DESCRIBE SELECT a FROM t; SELECT 1",
        )?;
        assert!(matches!(
            statements.as_slice(),
            [
                Statement::Describe {
                    item: DescribeItem::Table { .. },
                    ..
                },
                Statement::Describe {
                    item: DescribeItem::Query { .. },
                    ..
                },
                Statement::Explain { .. },
                Statement::Query(_),
            ]
        ));
        assert!(matches!(
            parse_one_statement("EXPLAIN DESCRIBE SELECT a FROM t")?,
            Statement::Explain { statement, .. }
                if matches!(statement.as_ref(), Statement::Describe {
                    item: DescribeItem::Query { .. },
                    ..
                })
        ));
        Ok(())
    }

    #[test]
    fn test_insert_with_ctes() -> SqlResult<()> {
        let statement = parse_one_statement(
            "WITH s AS (SELECT 1 AS x) INSERT INTO t \
             WITH s AS (SELECT 2 AS x) SELECT x FROM s",
        )?;
        assert!(matches!(
            statement,
            Statement::InsertInto {
                with: Some(_),
                query: Query { with: Some(_), .. },
                ..
            }
        ));
        for sql in [
            "WITH s AS (SELECT 1 AS x) INSERT OVERWRITE TABLE t (x) SELECT x FROM s",
            "WITH s AS (SELECT 1 AS x) INSERT INTO t BY NAME SELECT x FROM s",
            "WITH s AS (SELECT 1 AS x) INSERT INTO t PARTITION (p = 1) SELECT x FROM s",
        ] {
            assert!(
                matches!(
                    parse_one_statement(sql)?,
                    Statement::InsertInto { with: Some(_), .. }
                ),
                "{sql}"
            );
        }
        assert!(matches!(
            parse_one_statement(
                "WITH s AS (SELECT 1 AS x) INSERT INTO t REPLACE WHERE x = 1 SELECT x FROM s"
            )?,
            Statement::InsertIntoAndReplace { with: Some(_), .. }
        ));
        assert!(matches!(
            parse_one_statement(
                "WITH s AS (SELECT 1 AS x) INSERT OVERWRITE DIRECTORY '/tmp/t' USING parquet SELECT x FROM s"
            )?,
            Statement::InsertOverwriteDirectory { with: Some(_), .. }
        ));
        Ok(())
    }

    #[test]
    fn test_clone_table_syntax() -> SqlResult<()> {
        use sail_common::spec;

        use crate::statement::from_ast_statement;

        // Explicit SHALLOW CLONE with VERSION AS OF, TBLPROPERTIES, and LOCATION.
        let plan = from_ast_statement(parse_one_statement(
            "CREATE OR REPLACE TABLE dst SHALLOW CLONE src VERSION AS OF 2 TBLPROPERTIES ('k' = 'v') LOCATION '/tmp/dst'",
        )?)?;
        assert!(matches!(
            plan,
            spec::Plan::Command(spec::CommandPlan {
                node: spec::CommandNode::CloneTable {
                    temporal: Some(temporal),
                    definition: spec::TableDefinition {
                        mode: spec::CreateTableMode::CreateOrReplace,
                        location: Some(_),
                        ..
                    },
                    ..
                },
                ..
            }) if matches!(temporal.as_ref(), spec::TableTemporal::Version { .. })
        ));

        // Explicit SHALLOW CLONE with TIMESTAMP AS OF and IF NOT EXISTS.
        let plan = from_ast_statement(parse_one_statement(
            "CREATE TABLE IF NOT EXISTS dst SHALLOW CLONE delta.`/tmp/src` TIMESTAMP AS OF '2024-01-01 00:00:00'",
        )?)?;
        assert!(matches!(
            plan,
            spec::Plan::Command(spec::CommandPlan {
                node: spec::CommandNode::CloneTable {
                    temporal: Some(temporal),
                    definition: spec::TableDefinition {
                        mode: spec::CreateTableMode::CreateIfNotExists,
                        ..
                    },
                    ..
                },
                ..
            }) if matches!(temporal.as_ref(), spec::TableTemporal::Timestamp { .. })
        ));

        // REPLACE TABLE with SHALLOW CLONE.
        let plan = from_ast_statement(parse_one_statement(
            "REPLACE TABLE dst SHALLOW CLONE src VERSION AS OF 0",
        )?)?;
        assert!(matches!(
            plan,
            spec::Plan::Command(spec::CommandPlan {
                node: spec::CommandNode::CloneTable {
                    temporal: Some(temporal),
                    definition: spec::TableDefinition {
                        mode: spec::CreateTableMode::Replace,
                        ..
                    },
                    ..
                },
                ..
            }) if matches!(temporal.as_ref(), spec::TableTemporal::Version { .. })
        ));

        Ok(())
    }

    #[test]
    fn test_convert_to_delta() -> SqlResult<()> {
        use sail_common::spec;

        use crate::statement::from_ast_statement;

        let plan = from_ast_statement(parse_one_statement(
            "CONVERT TO DELTA parquet.`/tmp/my_table`",
        )?)?;
        assert_eq!(
            plan,
            spec::Plan::Command(spec::CommandPlan::new(spec::CommandNode::ConvertToDelta {
                table: spec::ObjectName::from(vec![
                    "parquet".to_string(),
                    "/tmp/my_table".to_string()
                ]),
                collect_stats: true,
                partition_by: vec![],
            }))
        );

        let plan = from_ast_statement(parse_one_statement(
            "CONVERT TO DELTA parquet.`/tmp/my_table` NO STATISTICS PARTITIONED BY (p INT, q STRING)",
        )?)?;
        assert_eq!(
            plan,
            spec::Plan::Command(spec::CommandPlan::new(spec::CommandNode::ConvertToDelta {
                table: spec::ObjectName::from(vec![
                    "parquet".to_string(),
                    "/tmp/my_table".to_string()
                ]),
                collect_stats: false,
                partition_by: vec![
                    spec::TableColumnDefinition {
                        name: "p".to_string(),
                        data_type: spec::DataType::Int32,
                        nullable: true,
                        comment: None,
                        default: None,
                        generated_always_as: None,
                        identity: None,
                    },
                    spec::TableColumnDefinition {
                        name: "q".to_string(),
                        data_type: spec::DataType::ConfiguredUtf8 {
                            utf8_type: spec::Utf8Type::Configured,
                        },
                        nullable: true,
                        comment: None,
                        default: None,
                        generated_always_as: None,
                        identity: None,
                    },
                ],
            }))
        );

        let plan = from_ast_statement(parse_one_statement("CONVERT TO DELTA db.my_table")?)?;
        assert_eq!(
            plan,
            spec::Plan::Command(spec::CommandPlan::new(spec::CommandNode::ConvertToDelta {
                table: spec::ObjectName::from(vec!["db".to_string(), "my_table".to_string()]),
                collect_stats: true,
                partition_by: vec![],
            }))
        );

        // Ensure `convert` and `delta` remain usable as non-reserved identifiers.
        assert!(parse_one_statement("SELECT convert, delta FROM delta").is_ok());
        Ok(())
    }

    #[test]
    fn test_ddl_parity_statements() -> SqlResult<()> {
        use sail_common::spec;

        use crate::statement::from_ast_statement;

        // 1. CREATE TABLE ... LIKE
        let plan = from_ast_statement(parse_one_statement(
            "CREATE TABLE IF NOT EXISTS db.t2 LIKE db.t1 USING delta LOCATION '/tmp/t2' TBLPROPERTIES ('k' = 'v')",
        )?)?;
        assert!(matches!(
            &plan,
            spec::Plan::Command(cmd) if matches!(
                &cmd.node,
                spec::CommandNode::CreateTableLike { table, source, definition }
                    if table == &spec::ObjectName::from(vec!["db".to_string(), "t2".to_string()])
                        && source == &spec::ObjectName::from(vec!["db".to_string(), "t1".to_string()])
                        && definition.mode == spec::CreateTableMode::CreateIfNotExists
                        && definition.location.as_deref() == Some("/tmp/t2")
                        && definition.properties == vec![("k".to_string(), "v".to_string())]
            )
        ));
        assert!(
            from_ast_statement(parse_one_statement("CREATE OR REPLACE TABLE t2 LIKE t1")?).is_err()
        );
        assert!(from_ast_statement(parse_one_statement("CREATE TEMP TABLE t2 LIKE t1")?).is_err());
        assert!(
            from_ast_statement(parse_one_statement("CREATE TABLE t2 (a INT) LIKE t1")?).is_err()
        );
        assert!(
            from_ast_statement(parse_one_statement("CREATE TABLE t2 LIKE t1 AS SELECT 1")?)
                .is_err()
        );

        // 2. SHOW CREATE TABLE [AS SERDE]
        let plan = from_ast_statement(parse_one_statement("SHOW CREATE TABLE db.t1")?)?;
        assert_eq!(
            plan,
            spec::Plan::Command(spec::CommandPlan::new(spec::CommandNode::ShowCreateTable {
                table: spec::ObjectName::from(vec!["db".to_string(), "t1".to_string()]),
                as_serde: false,
            }))
        );
        let plan = from_ast_statement(parse_one_statement("SHOW CREATE TABLE t1 AS SERDE")?)?;
        assert_eq!(
            plan,
            spec::Plan::Command(spec::CommandPlan::new(spec::CommandNode::ShowCreateTable {
                table: spec::ObjectName::from(vec!["t1".to_string()]),
                as_serde: true,
            }))
        );

        // 3. TRUNCATE TABLE ... PARTITION (...)
        let plan = from_ast_statement(parse_one_statement("TRUNCATE TABLE t1")?)?;
        assert!(matches!(
            &plan,
            spec::Plan::Command(cmd) if matches!(
                &cmd.node,
                spec::CommandNode::TruncateTable { partition, .. } if partition.is_empty()
            )
        ));
        let plan = from_ast_statement(parse_one_statement(
            "TRUNCATE TABLE db.t1 PARTITION (year = 2024, month = 1)",
        )?)?;
        assert!(matches!(
            &plan,
            spec::Plan::Command(cmd) if matches!(
                &cmd.node,
                spec::CommandNode::TruncateTable { table, partition }
                    if table == &spec::ObjectName::from(vec!["db".to_string(), "t1".to_string()])
                        && partition.len() == 2
                        && partition[0].0.as_ref() == "year"
                        && partition[0].1.is_some()
                        && partition[1].0.as_ref() == "month"
                        && partition[1].1.is_some()
            )
        ));
        assert!(
            from_ast_statement(parse_one_statement("TRUNCATE TABLE t1 PARTITION (year)")?).is_err()
        );

        // 4. DROP TABLE [IF EXISTS] ... PURGE
        let plan = from_ast_statement(parse_one_statement("DROP TABLE IF EXISTS db.t1 PURGE")?)?;
        assert_eq!(
            plan,
            spec::Plan::Command(spec::CommandPlan::new(spec::CommandNode::DropTable {
                table: spec::ObjectName::from(vec!["db".to_string(), "t1".to_string()]),
                if_exists: true,
                purge: true,
            }))
        );
        Ok(())
    }

    #[test]
    fn test_parse_sort_order_parentheses() -> SqlResult<()> {
        use crate::parser::parse_sort_order;

        assert_eq!(parse_sort_order("x DESC, y ASC")?.len(), 2);
        assert_eq!(
            parse_sort_order("(x DESC, y ASC)")?,
            parse_sort_order("x DESC, y ASC")?
        );
        assert_eq!(parse_sort_order("(x DESC)")?, parse_sort_order("x DESC")?);
        assert_eq!(parse_sort_order("(x, y)")?, parse_sort_order("x, y")?);
        assert_eq!(
            parse_sort_order("(zorder(x, y))")?,
            parse_sort_order("zorder(x, y)")?
        );

        for invalid in [
            "",
            "()",
            "((x))",
            "((x, y))",
            "(x), (y)",
            "(x), y",
            "x, (y)",
            "(x) DESC",
            "(x, y) DESC",
            "zorder((x), y)",
            "bucket(4, (x))",
            "bucket((4), x)",
            "(s).a",
        ] {
            assert!(parse_sort_order(invalid).is_err(), "{invalid}");
        }
        Ok(())
    }
}
