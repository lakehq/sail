// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::datasource::physical_plan::{
    FileScanConfig, FileScanConfigBuilder, FileSource, ParquetSource,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::functions::core::getfield::GetFieldFunc;
use datafusion::functions_nested::extract::ArrayElement;
use datafusion::physical_expr::expressions::{
    CaseExpr, CastExpr, Column, LambdaExpr, LambdaVariable, Literal,
};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_expr_adapter::PhysicalExprAdapterFactory;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::projection_pushdown::ProjectionPushdown;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::{FilterExec, FilterExecBuilder};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, Partitioning, replace_children_if_necessary};
use datafusion_common::ScalarValue;
use datafusion_expr::{ReturnFieldArgs, ScalarUDF, ScalarUDFImpl};
use datafusion_physical_expr::aggregate::AggregateFunctionExpr;
use sail_cache::scope::{PageIndexCacheMode, PageIndexParquetReaderFactory};
use sail_common_datafusion::input_file::InputFileMetadataSource;
use sail_common_datafusion::metadata::TYPE_METADATA_KEYS;
use sail_common_datafusion::schema_evolution::{
    SchemaEvolutionCastColumnExpr, SchemaEvolutionPhysicalExprAdapterFactory,
};
use sail_function::scalar::collection::element::CollectionElement;
use sail_function::scalar::misc::raise_error::RaiseError;
use sail_function::scalar::r#struct::array_struct_field::ArrayStructField;

use crate::error::PlanBackendResult;

/// Decides whether to cache Parquet page indexes once scan predicates are final.
pub fn configure_plan(plan: Arc<dyn ExecutionPlan>) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    Ok(plan
        .transform_up(|node| {
            let Some(scan) = node.downcast_ref::<DataSourceExec>() else {
                return Ok(Transformed::no(node));
            };
            match configure_scan(scan)? {
                Some(updated) => Ok(Transformed::yes(Arc::new(updated))),
                None => Ok(Transformed::no(node)),
            }
        })
        .data()?)
}

/// Rewrites indexed struct field accesses on array columns (`get_field(arr[i], 'f')` ->
/// `array_struct_field(arr, 'f')[i]`), pushes `ArrayStructField` and `get_field` projections down
/// through `FilterExec`, `CooperativeExec`, `RepartitionExec`, `UnionExec`, and column-only
/// `ProjectionExec` nodes until they sit directly over a `ParquetSource` `DataSourceExec`,
/// applies `SchemaEvolutionPhysicalExprAdapterFactory` so DataFusion builds a Parquet leaf mask,
/// and pushes the narrowed projection into `ParquetSource` via `ProjectionPushdown`.
pub fn project_array_fields_plan(
    plan: Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let rewritten_indexed = plan
        .transform_up(|node| {
            if let Some(projection) = node.downcast_ref::<ProjectionExec>() {
                let input_schema = projection.input().schema();
                let mut exprs = projection.expr().to_vec();
                let mut changed = false;
                for expr in &mut exprs {
                    let rewritten = rewrite_indexed_fields_in_expr(
                        Arc::clone(&expr.expr),
                        input_schema.as_ref(),
                    )?;
                    if rewritten.transformed {
                        expr.expr = rewritten.data;
                        changed = true;
                    }
                }
                if changed {
                    return Ok(Transformed::yes(Arc::new(
                        ProjectionExec::try_new_with_schema_metadata(
                            exprs,
                            Arc::clone(projection.input()),
                            projection.schema().as_ref(),
                        )?,
                    )));
                }
            } else if let Some(filter) = node.downcast_ref::<FilterExec>() {
                let input_schema = filter.input().schema();
                let rewritten = rewrite_indexed_fields_in_expr(
                    Arc::clone(filter.predicate()),
                    input_schema.as_ref(),
                )?;
                if rewritten.transformed {
                    let mut builder =
                        FilterExecBuilder::new(rewritten.data, Arc::clone(filter.input()))
                            .with_batch_size(filter.batch_size())
                            .with_default_selectivity(filter.default_selectivity());
                    if let Some(projection) = filter.projection() {
                        builder = builder.apply_projection(Some(projection.to_vec()))?;
                    }
                    return Ok(Transformed::yes(Arc::new(builder.build()?)));
                }
            } else if let Some(aggregate) = node.downcast_ref::<AggregateExec>()
                && let Some(rewritten) = extract_aggregate_array_fields(aggregate)?
            {
                return Ok(Transformed::yes(rewritten));
            }
            Ok(Transformed::no(node))
        })
        .data()?;

    let mut any_adapted = false;
    let adapted = rewritten_indexed
        .transform_down(|mut node| {
            let mut transformed = false;
            while let Some(projection) = node.downcast_ref::<ProjectionExec>() {
                if let Some(swapped) = swap_projection_below_cooperative(projection)? {
                    node = swapped;
                    transformed = true;
                    break;
                }
                if let Some(pushed) = push_down_array_field_access(projection)? {
                    node = pushed;
                    transformed = true;
                    continue;
                }
                if let Some(projected) = project_array_fields(projection)? {
                    node = projected;
                    transformed = true;
                    any_adapted = true;
                }
                break;
            }
            Ok(if transformed {
                Transformed::yes(node)
            } else {
                Transformed::no(node)
            })
        })
        .data()?;

    if any_adapted {
        Ok(ProjectionPushdown::new().optimize(adapted, config)?)
    } else {
        Ok(adapted)
    }
}

fn rewrite_indexed_fields_in_expr(
    expr: Arc<dyn PhysicalExpr>,
    schema: &Schema,
) -> datafusion_common::Result<Transformed<Arc<dyn PhysicalExpr>>> {
    expr.transform_up(|node| {
        let Some(func) = node.downcast_ref::<ScalarFunctionExpr>() else {
            return Ok(Transformed::no(node));
        };
        if func.name() != "get_field" {
            return Ok(Transformed::no(node));
        }
        let [child, key] = func.args() else {
            return Ok(Transformed::no(node));
        };
        let Some(field_name) = key
            .downcast_ref::<Literal>()
            .and_then(|l| l.value().try_as_str().flatten())
        else {
            return Ok(Transformed::no(node));
        };
        let return_field = node.return_field(schema)?;
        if let Some(projected) =
            try_project_indexed_field(child, field_name, &return_field, schema)?
        {
            return Ok(Transformed::yes(projected));
        }
        Ok(Transformed::no(node))
    })
}

fn is_leaf_array_expr(expr: &Arc<dyn PhysicalExpr>) -> bool {
    if expr.downcast_ref::<Column>().is_some() {
        return true;
    }
    if let Some(func) = expr.downcast_ref::<ScalarFunctionExpr>() {
        let is_field_extract = func.name() == "get_field"
            || ScalarFunctionExpr::try_downcast_func::<ArrayStructField>(func).is_some();
        if is_field_extract
            && let [child, key] = func.args()
            && key.downcast_ref::<Literal>().is_some()
        {
            return is_leaf_array_expr(child);
        }
    }
    false
}

fn is_generated_array_bounds_error(expr: &Arc<dyn PhysicalExpr>) -> bool {
    expr.downcast_ref::<ScalarFunctionExpr>()
        .is_some_and(|f| ScalarFunctionExpr::try_downcast_func::<RaiseError>(f).is_some())
}

/// Moves a struct field selection through an array subscript so the Parquet scan can prune
/// unreferenced sibling leaves independently of the index operation.
fn try_project_indexed_field(
    child: &Arc<dyn PhysicalExpr>,
    field_name: &str,
    return_field: &Arc<Field>,
    schema: &Schema,
) -> datafusion_common::Result<Option<Arc<dyn PhysicalExpr>>> {
    if TYPE_METADATA_KEYS
        .iter()
        .any(|key| return_field.metadata().contains_key(key))
    {
        return Ok(None);
    }
    let (lookup, bounds) = match child.downcast_ref::<CaseExpr>() {
        Some(case) if case.expr().is_none() => {
            let ([(condition, error)], Some(lookup)) = (case.when_then_expr(), case.else_expr())
            else {
                return Ok(None);
            };
            let Some(cast_err) = error.downcast_ref::<CastExpr>() else {
                return Ok(None);
            };
            if !is_generated_array_bounds_error(cast_err.expr()) {
                return Ok(None);
            }
            (lookup, Some((condition, cast_err.expr())))
        }
        _ => (child, None),
    };
    let Some(func) = lookup.downcast_ref::<ScalarFunctionExpr>() else {
        return Ok(None);
    };
    let is_array_lookup = ScalarFunctionExpr::try_downcast_func::<ArrayElement>(func).is_some()
        || func
            .fun()
            .inner()
            .downcast_ref::<CollectionElement>()
            .is_some_and(|f| !f.is_map());
    if !is_array_lookup {
        return Ok(None);
    }
    let [array, index] = func.args() else {
        return Ok(None);
    };
    if !is_leaf_array_expr(array) {
        return Ok(None);
    }
    let array_field = array.return_field(schema)?;
    if !matches!(
        array_field.data_type(),
        DataType::List(_)
            | DataType::LargeList(_)
            | DataType::ListView(_)
            | DataType::LargeListView(_)
            | DataType::FixedSizeList(_, _)
    ) {
        return Ok(None);
    }
    let udf_impl = ArrayStructField::new();
    let field_scalar = ScalarValue::Utf8(Some(field_name.to_string()));
    let field_lit_field = Arc::new(Field::new("field", DataType::Utf8, false));
    let Ok(projected_field) = udf_impl.return_field_from_args(ReturnFieldArgs {
        arg_fields: &[Arc::clone(&array_field), field_lit_field],
        scalar_arguments: &[None, Some(&field_scalar)],
    }) else {
        return Ok(None);
    };
    let field_lit: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(field_scalar));
    let projected: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
        "array_struct_field",
        Arc::new(ScalarUDF::from(udf_impl)),
        vec![Arc::clone(array), field_lit],
        projected_field,
        Arc::new(ConfigOptions::default()),
    ));
    let element: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
        func.name(),
        Arc::new(func.fun().clone()),
        vec![Arc::clone(&projected), Arc::clone(index)],
        Arc::clone(return_field),
        Arc::new(ConfigOptions::default()),
    ));
    let Some((condition, error_inner)) = bounds else {
        return Ok(Some(element));
    };
    let replace =
        |expr: &Arc<dyn PhysicalExpr>| -> datafusion_common::Result<Arc<dyn PhysicalExpr>> {
            Arc::clone(expr)
                .transform_down(|e| {
                    if e.as_ref() == array.as_ref() {
                        Ok(Transformed::new(
                            Arc::clone(&projected),
                            true,
                            TreeNodeRecursion::Jump,
                        ))
                    } else {
                        Ok(Transformed::no(e))
                    }
                })
                .data()
        };
    let new_condition = replace(condition)?;
    let new_error_inner = replace(error_inner)?;
    let new_error: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new(
        new_error_inner,
        return_field.data_type().clone(),
        None,
    ));
    Ok(Some(Arc::new(CaseExpr::try_new(
        None,
        vec![(new_condition, new_error)],
        Some(element),
    )?)))
}

fn extract_aggregate_array_fields(
    aggregate: &AggregateExec,
) -> datafusion_common::Result<Option<Arc<dyn ExecutionPlan>>> {
    if !matches!(
        aggregate.mode(),
        AggregateMode::Single | AggregateMode::SinglePartitioned | AggregateMode::Partial
    ) {
        return Ok(None);
    }
    if !aggregate.group_expr().is_single() || aggregate.limit_options().is_some() {
        return Ok(None);
    }
    let input = aggregate.input();
    let input_schema = input.schema();

    let mut rewritten_group: Vec<(Arc<dyn PhysicalExpr>, String)> =
        Vec::with_capacity(aggregate.group_expr().expr().len());
    let mut any_array_struct = false;
    for (expr, name) in aggregate.group_expr().expr() {
        let rw = rewrite_indexed_fields_in_expr(Arc::clone(expr), input_schema.as_ref())?.data;
        if contains_lambda(&rw)? {
            return Ok(None);
        }
        if expr_has_array_struct_field(&rw)? {
            any_array_struct = true;
        }
        rewritten_group.push((rw, name.clone()));
    }

    let mut rewritten_aggr_args: Vec<Vec<Arc<dyn PhysicalExpr>>> =
        Vec::with_capacity(aggregate.aggr_expr().len());
    let mut rewritten_aggr_orders: Vec<Vec<Arc<dyn PhysicalExpr>>> =
        Vec::with_capacity(aggregate.aggr_expr().len());
    for aggr in aggregate.aggr_expr() {
        let mut args = Vec::with_capacity(aggr.expressions().len());
        for arg in aggr.expressions() {
            let rw = rewrite_indexed_fields_in_expr(Arc::clone(&arg), input_schema.as_ref())?.data;
            if contains_lambda(&rw)? {
                return Ok(None);
            }
            if expr_has_array_struct_field(&rw)? {
                any_array_struct = true;
            }
            args.push(rw);
        }
        let mut orders = Vec::with_capacity(aggr.order_bys().len());
        for ord in aggr.order_bys() {
            let rw =
                rewrite_indexed_fields_in_expr(Arc::clone(&ord.expr), input_schema.as_ref())?.data;
            if contains_lambda(&rw)? {
                return Ok(None);
            }
            if expr_has_array_struct_field(&rw)? {
                any_array_struct = true;
            }
            orders.push(rw);
        }
        rewritten_aggr_args.push(args);
        rewritten_aggr_orders.push(orders);
    }

    let mut rewritten_filters: Vec<Option<Arc<dyn PhysicalExpr>>> =
        Vec::with_capacity(aggregate.filter_expr().len());
    for f in aggregate.filter_expr() {
        match f {
            Some(expr) => {
                let rw =
                    rewrite_indexed_fields_in_expr(Arc::clone(expr), input_schema.as_ref())?.data;
                if contains_lambda(&rw)? {
                    return Ok(None);
                }
                if expr_has_array_struct_field(&rw)? {
                    any_array_struct = true;
                }
                rewritten_filters.push(Some(rw));
            }
            None => rewritten_filters.push(None),
        }
    }

    if !any_array_struct {
        return Ok(None);
    }

    let mut extraction = Extraction::new(input_schema.as_ref());
    let new_group_exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = rewritten_group
        .into_iter()
        .map(|(expr, name)| Ok((extraction.extract(&expr, None)?, name)))
        .collect::<datafusion_common::Result<Vec<_>>>()?;

    let mut new_aggr_args: Vec<Vec<Arc<dyn PhysicalExpr>>> =
        Vec::with_capacity(rewritten_aggr_args.len());
    for args in rewritten_aggr_args {
        let extracted = args
            .iter()
            .map(|e| extraction.extract(e, None))
            .collect::<datafusion_common::Result<Vec<_>>>()?;
        new_aggr_args.push(extracted);
    }

    let mut new_aggr_orders: Vec<Vec<Arc<dyn PhysicalExpr>>> =
        Vec::with_capacity(rewritten_aggr_orders.len());
    for orders in rewritten_aggr_orders {
        let extracted = orders
            .iter()
            .map(|e| extraction.extract(e, None))
            .collect::<datafusion_common::Result<Vec<_>>>()?;
        new_aggr_orders.push(extracted);
    }

    let new_filters: Vec<Option<Arc<dyn PhysicalExpr>>> = rewritten_filters
        .into_iter()
        .map(|f| match f {
            Some(expr) => Ok(Some(extraction.extract(&expr, None)?)),
            None => Ok(None),
        })
        .collect::<datafusion_common::Result<Vec<_>>>()?;

    if !extraction.is_beneficial()? {
        return Ok(None);
    }

    let proj: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        extraction.exprs,
        Arc::clone(input),
    )?);
    let proj_schema = proj.schema();
    let new_aggr_exprs: Vec<Arc<AggregateFunctionExpr>> = aggregate
        .aggr_expr()
        .iter()
        .zip(new_aggr_args)
        .zip(new_aggr_orders)
        .map(|((aggr, args), orders)| aggr.with_new_expressions(args, orders).map(Arc::new))
        .collect::<Option<Vec<_>>>()
        .unwrap_or_default();
    if new_aggr_exprs.len() != aggregate.aggr_expr().len() {
        return Ok(None);
    }
    let new_group_by = PhysicalGroupBy::new_single(new_group_exprs);
    let new_agg: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
        *aggregate.mode(),
        new_group_by,
        new_aggr_exprs,
        new_filters,
        proj,
        proj_schema,
    )?);
    if new_agg.schema() != aggregate.schema() {
        return Ok(None);
    }
    Ok(Some(new_agg))
}

fn expr_has_array_struct_field(expr: &Arc<dyn PhysicalExpr>) -> datafusion_common::Result<bool> {
    expr.exists(|e| {
        Ok(ScalarFunctionExpr::try_downcast_func::<ArrayStructField>(e.as_ref()).is_some())
    })
}

fn projection_has_array_struct_field(
    projection: &ProjectionExec,
) -> datafusion_common::Result<bool> {
    for expr in projection.expr() {
        if expr.expr.exists(|e| {
            Ok(ScalarFunctionExpr::try_downcast_func::<ArrayStructField>(e.as_ref()).is_some())
        })? && !contains_lambda(&expr.expr)?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn swap_projection_below_cooperative(
    projection: &ProjectionExec,
) -> datafusion_common::Result<Option<Arc<dyn ExecutionPlan>>> {
    let Some(coop) = projection.input().downcast_ref::<CooperativeExec>() else {
        return Ok(None);
    };
    if !projection_has_array_struct_field(projection)? {
        return Ok(None);
    }
    let pushed: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new_with_schema_metadata(
        projection.expr().to_vec(),
        Arc::clone(coop.input()),
        projection.schema().as_ref(),
    )?);
    Ok(Some(Arc::new(CooperativeExec::new(pushed))))
}

fn push_down_array_field_access(
    projection: &ProjectionExec,
) -> datafusion_common::Result<Option<Arc<dyn ExecutionPlan>>> {
    if !projection_has_array_struct_field(projection)? {
        return Ok(None);
    }
    if projection
        .expr()
        .iter()
        .any(|e| contains_lambda(&e.expr).unwrap_or(true))
    {
        return Ok(None);
    }
    let input = projection.input();
    let filter = input.downcast_ref::<FilterExec>();
    let inner = input.downcast_ref::<ProjectionExec>();
    let below_children = input.is::<UnionExec>()
        || input
            .downcast_ref::<RepartitionExec>()
            .is_some_and(|r| matches!(r.partitioning(), Partitioning::RoundRobinBatch(_)));
    if filter.is_none() && inner.is_none() && !below_children {
        return Ok(None);
    }
    let rewritten = if let Some(filter) = filter {
        push_below_filter(projection, filter)?
    } else if let Some(inner) = inner {
        push_below_projection(projection, inner)?
    } else {
        push_below_children(projection, input)?
    };
    let Some((exprs, input)) = rewritten else {
        return Ok(None);
    };
    Ok(Some(Arc::new(
        ProjectionExec::try_new_with_schema_metadata(exprs, input, projection.schema().as_ref())?,
    )))
}

fn field_access_root(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
) -> datafusion_common::Result<Option<usize>> {
    if let Some(function) = ScalarFunctionExpr::try_downcast_func::<ArrayStructField>(expr.as_ref())
        && let [base, name] = function.args()
        && name.is::<Literal>()
    {
        return match base.downcast_ref::<Column>() {
            Some(column) => Ok(Some(column.index())),
            None => field_access_root(base, schema),
        };
    }
    let Some(function) = ScalarFunctionExpr::try_downcast_func::<GetFieldFunc>(expr.as_ref())
    else {
        return Ok(None);
    };
    let Some((base, names)) = function.args().split_first() else {
        return Ok(None);
    };
    if names.is_empty() {
        return Ok(None);
    }
    let mut data_type = base.data_type(schema)?;
    for name in names {
        let Some(Some(name)) = name
            .downcast_ref::<Literal>()
            .and_then(|name| name.value().try_as_str())
        else {
            return Ok(None);
        };
        let DataType::Struct(fields) = &data_type else {
            return Ok(None);
        };
        let Some(field) = fields.iter().find(|field| field.name() == name) else {
            return Ok(None);
        };
        data_type = field.data_type().clone();
    }
    match base.downcast_ref::<Column>() {
        Some(column) => Ok(Some(column.index())),
        None => field_access_root(base, schema),
    }
}

struct Extraction<'a> {
    schema: &'a Schema,
    exprs: Vec<ProjectionExpr>,
    indices: HashMap<Arc<dyn PhysicalExpr>, usize>,
    names: HashSet<String>,
}

impl<'a> Extraction<'a> {
    fn new(schema: &'a Schema) -> Self {
        Self {
            schema,
            exprs: vec![],
            indices: HashMap::new(),
            names: HashSet::new(),
        }
    }

    fn extract(
        &mut self,
        expr: &Arc<dyn PhysicalExpr>,
        alias: Option<&str>,
    ) -> datafusion_common::Result<Arc<dyn PhysicalExpr>> {
        if self.is_extracted(expr)? {
            return Ok(self.add(expr, alias));
        }
        Arc::clone(expr)
            .transform_down(|expr| {
                if self.is_extracted(&expr)? {
                    Ok(Transformed::new(
                        self.add(&expr, None),
                        true,
                        TreeNodeRecursion::Jump,
                    ))
                } else {
                    Ok(Transformed::no(expr))
                }
            })
            .data()
    }

    fn is_extracted(&self, expr: &Arc<dyn PhysicalExpr>) -> datafusion_common::Result<bool> {
        Ok(expr.is::<Column>() || field_access_root(expr, self.schema)?.is_some())
    }

    fn extract_all(
        &mut self,
        exprs: &[ProjectionExpr],
    ) -> datafusion_common::Result<Vec<ProjectionExpr>> {
        exprs
            .iter()
            .map(|e| {
                let expr = self.extract(&e.expr, Some(&e.alias))?;
                Ok(ProjectionExpr::new(expr, e.alias.clone()))
            })
            .collect()
    }

    fn add(&mut self, expr: &Arc<dyn PhysicalExpr>, alias: Option<&str>) -> Arc<dyn PhysicalExpr> {
        let index = match self.indices.get(expr) {
            Some(index) => *index,
            None => {
                let base = match (alias, expr.downcast_ref::<Column>()) {
                    (Some(alias), _) => alias.to_string(),
                    (None, Some(column)) => column.name().to_string(),
                    (None, None) => format!("__sail_field_{}", self.exprs.len()),
                };
                let mut name = base.clone();
                let mut suffix = 0;
                while !self.names.insert(name.clone()) {
                    suffix += 1;
                    name = format!("{base}_{suffix}");
                }
                self.exprs.push(ProjectionExpr::new(Arc::clone(expr), name));
                self.indices.insert(Arc::clone(expr), self.exprs.len() - 1);
                self.exprs.len() - 1
            }
        };
        Arc::new(Column::new(&self.exprs[index].alias, index))
    }

    fn is_beneficial(&self) -> datafusion_common::Result<bool> {
        let columns = self
            .exprs
            .iter()
            .filter_map(|e| e.expr.downcast_ref::<Column>().map(Column::index))
            .collect::<HashSet<_>>();
        for e in &self.exprs {
            if field_access_root(&e.expr, self.schema)?.is_some_and(|root| !columns.contains(&root))
            {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

type Rewrite = Option<(Vec<ProjectionExpr>, Arc<dyn ExecutionPlan>)>;

fn replace_columns(
    exprs: &[ProjectionExpr],
    f: impl Fn(&Column) -> Arc<dyn PhysicalExpr>,
) -> datafusion_common::Result<Vec<ProjectionExpr>> {
    exprs
        .iter()
        .map(|e| {
            let expr = Arc::clone(&e.expr)
                .transform(|expr| match expr.downcast_ref::<Column>() {
                    Some(column) => Ok(Transformed::yes(f(column))),
                    None => Ok(Transformed::no(expr)),
                })
                .data()?;
            Ok(ProjectionExpr::new(expr, e.alias.clone()))
        })
        .collect()
}

fn push_below_filter(
    projection: &ProjectionExec,
    filter: &FilterExec,
) -> datafusion_common::Result<Rewrite> {
    if contains_lambda(filter.predicate())? {
        return Ok(None);
    }
    let input = filter.input();
    let schema = input.schema();
    let exprs = match filter.projection() {
        Some(indices) => replace_columns(projection.expr(), |column| {
            let index = indices[column.index()];
            Arc::new(Column::new(schema.field(index).name(), index))
        })?,
        None => projection.expr().to_vec(),
    };
    let mut extraction = Extraction::new(&schema);
    let exprs = extraction.extract_all(&exprs)?;
    let predicate = extraction.extract(filter.predicate(), None)?;
    if !extraction.is_beneficial()? {
        return Ok(None);
    }
    let input = Arc::new(ProjectionExec::try_new(
        extraction.exprs,
        Arc::clone(input),
    )?);
    let filter = FilterExecBuilder::from(filter)
        .with_input(input)
        .with_predicate(predicate)
        .apply_projection(None)?
        .build()?;
    Ok(Some((exprs, Arc::new(filter))))
}

fn push_below_projection(
    projection: &ProjectionExec,
    inner: &ProjectionExec,
) -> datafusion_common::Result<Rewrite> {
    if !inner
        .expr()
        .iter()
        .all(|e| e.expr.is::<Column>() || e.expr.is::<SchemaEvolutionCastColumnExpr>())
    {
        return Ok(None);
    }
    let exprs = replace_columns(projection.expr(), |column| {
        Arc::clone(&inner.expr()[column.index()].expr)
    })?;
    Ok(Some((exprs, Arc::clone(inner.input()))))
}

fn push_below_children(
    projection: &ProjectionExec,
    input: &Arc<dyn ExecutionPlan>,
) -> datafusion_common::Result<Rewrite> {
    let schema = input.schema();
    let mut extraction = Extraction::new(&schema);
    let exprs = extraction.extract_all(projection.expr())?;
    if !extraction.is_beneficial()? {
        return Ok(None);
    }
    let children = input
        .children()
        .into_iter()
        .map(|child| {
            let child_schema = child.schema();
            let pushed = replace_columns(&extraction.exprs, |column| {
                Arc::new(Column::new(
                    child_schema.field(column.index()).name(),
                    column.index(),
                ))
            })?;
            Ok(Arc::new(ProjectionExec::try_new(pushed, Arc::clone(child))?) as _)
        })
        .collect::<datafusion_common::Result<Vec<Arc<dyn ExecutionPlan>>>>()?;
    let input = replace_children_if_necessary(Arc::clone(input), children)?;
    Ok(Some((exprs, input)))
}

fn project_array_fields(
    projection: &ProjectionExec,
) -> datafusion_common::Result<Option<Arc<dyn ExecutionPlan>>> {
    let input = projection.input();
    let Some(scan) = input.downcast_ref::<DataSourceExec>() else {
        return Ok(None);
    };
    if scan.downcast_to_file_source::<ParquetSource>().is_none() {
        return Ok(None);
    }
    let mut indices = Vec::new();
    for (index, expr) in projection.expr().iter().enumerate() {
        if expr.expr.exists(|e| {
            Ok(ScalarFunctionExpr::try_downcast_func::<ArrayStructField>(e.as_ref()).is_some())
        })? && !contains_lambda(&expr.expr)?
        {
            indices.push(index);
        }
    }
    if indices.is_empty() {
        return Ok(None);
    }
    let adapter =
        SchemaEvolutionPhysicalExprAdapterFactory {}.create(input.schema(), input.schema())?;
    let mut exprs = projection.expr().to_vec();
    for index in indices {
        let expr = &mut exprs[index];
        expr.expr = adapter.rewrite(Arc::clone(&expr.expr))?;
    }
    Ok(Some(Arc::new(
        ProjectionExec::try_new_with_schema_metadata(
            exprs,
            Arc::clone(input),
            projection.schema().as_ref(),
        )?,
    )))
}

fn contains_lambda(expr: &Arc<dyn PhysicalExpr>) -> datafusion_common::Result<bool> {
    expr.exists(|e| Ok(e.is::<LambdaExpr>() || e.is::<LambdaVariable>()))
}

fn configure_scan(scan: &DataSourceExec) -> datafusion_common::Result<Option<DataSourceExec>> {
    let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>() else {
        return Ok(None);
    };
    let Some(updated_source) = configure_file_source(&config.file_source)? else {
        return Ok(None);
    };
    let config = FileScanConfigBuilder::from(config.clone())
        .with_source(updated_source)
        .build();
    Ok(Some(scan.clone().with_data_source(Arc::new(config))))
}

fn configure_file_source(
    file_source: &Arc<dyn FileSource>,
) -> datafusion_common::Result<Option<Arc<dyn FileSource>>> {
    if let Some(parquet) = file_source.downcast_ref::<ParquetSource>() {
        return Ok(configure_parquet_source(parquet).map(|source| Arc::new(source) as _));
    }
    if let Some(metadata_source) = file_source.downcast_ref::<InputFileMetadataSource>()
        && let Some(parquet) = metadata_source
            .file_source()
            .downcast_ref::<ParquetSource>()
        && let Some(updated) = configure_parquet_source(parquet)
    {
        let wrapped = InputFileMetadataSource::try_new_with_projection(
            Arc::new(updated),
            metadata_source.metadata_projection().clone(),
        )?;
        return Ok(Some(Arc::new(wrapped)));
    }
    Ok(None)
}

fn configure_parquet_source(parquet: &ParquetSource) -> Option<ParquetSource> {
    let factory = parquet.parquet_file_reader_factory()?;
    let mode = PageIndexCacheMode::for_scan(
        parquet.table_parquet_options().global.enable_page_index,
        parquet.filter().is_some(),
    );
    if mode == PageIndexCacheMode::RespectRequest {
        return None;
    }
    let wrapped = Arc::new(PageIndexParquetReaderFactory::new(
        Arc::clone(factory),
        mode,
    ));
    Some(parquet.clone().with_parquet_file_reader_factory(wrapped))
}
