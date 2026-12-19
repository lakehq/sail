// SPDX-License-Identifier: Apache-2.0

use std::mem;
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::{Transformed, TreeNodeRewriter};
use datafusion::common::{Column, NullHandling, Result, UnnestOptions};
use datafusion::functions::core::expr_ext::FieldAccessor;
use datafusion::logical_expr::builder::unnest_with_options;
use datafusion::logical_expr::{Expr, ExprSchemable, LogicalPlan, Projection, ScalarUDF};
use datafusion_common::{ExprSchema, plan_err};
use datafusion_expr::expr::ScalarFunction;
use datafusion_expr::{ReturnFieldArgs, ident, lit};
use either::Either;
use sail_common::spec::{SAIL_MAP_KEY_FIELD_NAME, SAIL_MAP_VALUE_FIELD_NAME};
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::array::array_item_with_position::ArrayItemWithPosition;
use sail_function::scalar::explode::{Explode, ExplodeKind, MapExplodeEntry};
use sail_function::scalar::map::map_entries::MapEntries;
use sail_function::scalar::multi_expr::MultiExpr;
use sail_function::scalar::r#struct::array_struct_field::ArrayStructField;

use crate::resolver::state::PlanResolverState;
use crate::resolver::tree::{PlanRewriter, empty_logical_plan};

enum ExplodeDataType {
    List,
    Map,
}

impl ExplodeDataType {
    fn try_from_expr(expr: &Expr, schema: &dyn ExprSchema) -> Result<Self> {
        match expr.get_type(schema)? {
            DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _) => {
                Ok(ExplodeDataType::List)
            }
            DataType::Map(_, _) => Ok(ExplodeDataType::Map),
            _ => plan_err!("only list or map can be exploded"),
        }
    }
}

pub(crate) struct ExplodeRewriter<'s> {
    plan: LogicalPlan,
    state: &'s mut PlanResolverState,
}

impl<'s> PlanRewriter<'s> for ExplodeRewriter<'s> {
    fn new_from_plan(plan: LogicalPlan, state: &'s mut PlanResolverState) -> Self {
        Self { plan, state }
    }

    fn into_plan(self) -> Result<LogicalPlan> {
        Ok(self.plan)
    }
}

impl TreeNodeRewriter for ExplodeRewriter<'_> {
    type Node = Expr;

    fn f_up(&mut self, node: Expr) -> Result<Transformed<Expr>> {
        let (func, args) = match node {
            Expr::ScalarFunction(ScalarFunction { func, args }) => (func, args),
            _ => return Ok(Transformed::no(node)),
        };
        let inner = func.inner();
        let explode = match inner.downcast_ref::<Explode>() {
            Some(explode) => explode,
            None => {
                return Ok(Transformed::no(func.call(args)));
            }
        };
        let (with_position, null_handling, is_inline) = match explode.kind() {
            ExplodeKind::Explode => (false, NullHandling::Drop, false),
            ExplodeKind::ExplodeOuter => (false, NullHandling::PreserveAndExpandEmpty, false),
            ExplodeKind::PosExplode => (true, NullHandling::Drop, false),
            ExplodeKind::PosExplodeOuter => (true, NullHandling::PreserveAndExpandEmpty, false),
            ExplodeKind::Inline => (false, NullHandling::Drop, true),
            ExplodeKind::InlineOuter => (false, NullHandling::PreserveAndExpandEmpty, true),
        };
        let arg = args.one()?;
        let (_, arg_field) = arg.to_field(self.plan.schema())?;
        let return_field = func.return_field_from_args(ReturnFieldArgs {
            arg_fields: std::slice::from_ref(&arg_field),
            scalar_arguments: &[None],
        })?;
        let data_type = ExplodeDataType::try_from_expr(&arg, self.plan.schema())?;
        // The entries keep the field names and nullability of the map.
        let (key_name, value_name) = match arg_field.data_type() {
            DataType::Map(field, _) => match field.data_type() {
                DataType::Struct(fields) if fields.len() == 2 => {
                    (fields[0].name().clone(), fields[1].name().clone())
                }
                _ => return plan_err!("invalid map entries type: {field:?}"),
            },
            _ => (
                SAIL_MAP_KEY_FIELD_NAME.to_string(),
                SAIL_MAP_VALUE_FIELD_NAME.to_string(),
            ),
        };
        let arg = match data_type {
            ExplodeDataType::List => arg,
            ExplodeDataType::Map => ScalarUDF::from(MapEntries::new()).call(vec![arg]),
        };
        let arg = match with_position {
            true => ScalarUDF::from(ArrayItemWithPosition::new()).call(vec![arg]),
            false => arg,
        };

        let name = self.state.next_field_id();
        // DataFusion allows null padding in every unnested field. A single non-outer
        // struct generator (`posexplode` on lists, `explode`/`posexplode` on maps)
        // instead drops null/empty collections and emits only valid entry structs.
        // Refine the parent struct, not its children, retaining child nullability.
        let entry = if matches!(null_handling, NullHandling::Drop) {
            ScalarUDF::from(MapExplodeEntry::default()).call(vec![ident(&name)])
        } else {
            ident(&name)
        };
        let refine_non_null_list_struct = matches!(
            (&data_type, with_position, is_inline, null_handling),
            (ExplodeDataType::List, false, false, NullHandling::Drop)
        ) && !return_field.is_nullable()
            && matches!(return_field.data_type(), DataType::Struct(_));
        let mut inline_projections = vec![];
        let out = match (data_type, with_position, is_inline) {
            (ExplodeDataType::List, false, false) => vec![ident(&name).alias("col")],
            (ExplodeDataType::List, true, false) => {
                vec![
                    entry.clone().field("pos").alias("pos"),
                    entry.field("col").alias("col"),
                ]
            }
            (ExplodeDataType::List, _, true) => match return_field.data_type() {
                DataType::Struct(fields) => Ok(fields
                    .iter()
                    .map(|field| {
                        let field_name = field.name().to_string();
                        let field_column = self.state.next_field_id();
                        inline_projections.push((
                            ScalarUDF::from(ArrayStructField::new())
                                .call(vec![arg.clone(), lit(field_name.clone())])
                                .alias(&field_column),
                            Column::from_name(&field_column),
                        ));
                        // Keep an alias after multi-expression expansion extracts the field name.
                        ident(&field_column).alias(&field_column).alias(field_name)
                    })
                    .collect::<Vec<_>>()),
                wrong_type => plan_err!(
                    "inline/inline_outer expects List<Struct> as argument, got {wrong_type:?}"
                ),
            }?,
            (ExplodeDataType::Map, false, _) => {
                vec![
                    entry.clone().field(key_name.as_str()).alias("key"),
                    entry.field(value_name.as_str()).alias("value"),
                ]
            }
            (ExplodeDataType::Map, true, _) => vec![
                entry.clone().field("pos").alias("pos"),
                entry
                    .clone()
                    .field("col")
                    .field(key_name.as_str())
                    .alias("key"),
                entry.field("col").field(value_name.as_str()).alias("value"),
            ],
        };

        let mut projections = self
            .plan
            .schema()
            .columns()
            .into_iter()
            .map(Expr::Column)
            .collect::<Vec<_>>();
        let columns_to_unnest = if inline_projections.is_empty() {
            projections.push(arg.alias(&name));
            vec![Column::from_name(&name)]
        } else {
            let columns = inline_projections
                .iter()
                .map(|(_, column)| column.clone())
                .collect::<Vec<_>>();
            projections.extend(inline_projections.into_iter().map(|(expr, _)| expr));
            columns
        };

        let plan = mem::replace(&mut self.plan, empty_logical_plan());
        // TODO: If specific columns need to be unnested multiple times (e. g at different depth), declare them here.
        //  Any unnested columns not being mentioned inside this option will be unnested with depth = 1.
        self.plan = unnest_with_options(
            LogicalPlan::Projection(Projection::try_new(projections, Arc::new(plan))?),
            columns_to_unnest,
            UnnestOptions::new().with_null_handling(null_handling),
        )?;
        if refine_non_null_list_struct {
            // Refine `#name` inside `self.plan` right above `Unnest` so downstream callers
            // (including `expand_grouping_generators` on `GROUP BY window(...)`, which expects
            // `out` to remain `Expr::Alias(Expr::Column(#name), "col")`) see both `Expr::Column`
            // and `nullable = false` on the unnested struct column.
            let refine_projections = self
                .plan
                .schema()
                .columns()
                .into_iter()
                .map(|col| {
                    if col.relation.is_none() && col.name == name {
                        ScalarUDF::from(MapExplodeEntry::default())
                            .call(vec![Expr::Column(col)])
                            .alias(&name)
                    } else {
                        Expr::Column(col)
                    }
                })
                .collect::<Vec<_>>();
            let unnested = mem::replace(&mut self.plan, empty_logical_plan());
            self.plan = LogicalPlan::Projection(Projection::try_new(
                refine_projections,
                Arc::new(unnested),
            )?);
        }

        let out = match out.one_or_more()? {
            Either::Left(node) => node,
            Either::Right(nodes) => ScalarUDF::from(MultiExpr::new()).call(nodes),
        };
        Ok(Transformed::yes(out))
    }
}
