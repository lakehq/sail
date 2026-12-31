// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Schema, SchemaBuilder};
use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::ParquetSource;
use datafusion::datasource::source::DataSourceExec;
use datafusion::functions::core::getfield::GetFieldFunc;
use datafusion::physical_expr::expressions::{Column, LambdaExpr, LambdaVariable, Literal};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_expr_adapter::PhysicalExprAdapterFactory;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::filter::{FilterExec, FilterExecBuilder};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, Partitioning, replace_children_if_necessary};
use sail_common_datafusion::schema_evolution::SchemaEvolutionPhysicalExprAdapterFactory;
use sail_function::scalar::r#struct::array_struct_field::ArrayStructField;

/// Moves struct and array-of-struct field accesses below filters, unions,
/// round-robin repartitions and column-only projections.
///
/// DataFusion only pushes a projection through these operators when it narrows the
/// schema, so `get_field(s, 'a')` above a filter or a union of scans never reaches
/// the Parquet scan, and the whole struct is decoded. Once the field access sits
/// directly above the scan, projection pushdown hands it to the Parquet reader, which
/// reads only the accessed leaves. The field access is only relocated: it is still
/// evaluated on the same struct values, so null parents and the output schema are unchanged.
#[derive(Debug, Default)]
pub struct PushDownStructFieldAccess;

impl PhysicalOptimizerRule for PushDownStructFieldAccess {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_down(|plan| {
            let mut plan = plan;
            let mut transformed = false;
            while let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
                let Some(rewritten) = push_down_field_access(projection)? else {
                    if let Some(projected) = project_array_fields(projection)? {
                        plan = projected;
                        transformed = true;
                    }
                    break;
                };
                plan = rewritten;
                transformed = true;
            }
            Ok(Transformed::new_transformed(plan, transformed))
        })
        .data()
    }

    fn name(&self) -> &str {
        "PushDownStructFieldAccess"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// DataFusion skips the per-file expression adapter when the schemas
/// match and there is no predicate. Put the narrowing cast in the scan
/// projection itself so the reader can build a leaf mask in that case too.
fn project_array_fields(projection: &ProjectionExec) -> Result<Option<Arc<dyn ExecutionPlan>>> {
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
        })? && !contains_lambda(&expr.expr)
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

fn push_down_field_access(projection: &ProjectionExec) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if projection
        .expr()
        .iter()
        .any(|expr| contains_lambda(&expr.expr))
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
    // The extraction below only pays off when some struct field is accessed.
    if !accesses_struct_field(projection, filter)? {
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

/// The root column of a chain of struct and array-of-struct field accesses.
fn field_access_root(expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> Result<Option<usize>> {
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
    // Every step must name a field of a struct, so that map lookups stay where they are.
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

fn contains_field_access(expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> Result<bool> {
    expr.exists(|expr| Ok(field_access_root(expr, schema)?.is_some()))
}

/// Whether the projection, or the predicate of the filter below it, accesses a struct field.
fn accesses_struct_field(projection: &ProjectionExec, filter: Option<&FilterExec>) -> Result<bool> {
    let schema = projection.input().schema();
    for expr in projection.expr() {
        if contains_field_access(&expr.expr, &schema)? {
            return Ok(true);
        }
    }
    match filter {
        Some(filter) => contains_field_access(filter.predicate(), &filter.input().schema()),
        None => Ok(false),
    }
}

fn contains_lambda(expr: &Arc<dyn PhysicalExpr>) -> bool {
    expr.exists(|expr| Ok(expr.is::<LambdaVariable>() || expr.is::<LambdaExpr>()))
        .unwrap_or(true)
}

/// The columns and field accesses to evaluate below the operator, deduplicated.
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

    /// Replaces columns and maximal field accesses in `expr` with references to the
    /// extracted expressions. The alias names an expression extracted as a whole.
    fn extract(
        &mut self,
        expr: &Arc<dyn PhysicalExpr>,
        alias: Option<&str>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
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

    fn is_extracted(&self, expr: &Arc<dyn PhysicalExpr>) -> Result<bool> {
        Ok(expr.is::<Column>() || field_access_root(expr, self.schema)?.is_some())
    }

    fn extract_all(&mut self, exprs: &[ProjectionExpr]) -> Result<Vec<ProjectionExpr>> {
        exprs
            .iter()
            .map(|e| {
                let expr = self.extract(&e.expr, Some(&e.alias))?;
                Ok(ProjectionExpr::new(expr, e.alias.clone()))
            })
            .collect()
    }

    /// Adds an expression once and returns a column for it. A field access taken from the
    /// middle of a larger expression gets a `__sail_field_N` name, like the
    /// `__datafusion_extracted_N` names of the logical leaf extraction in DataFusion.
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

    /// Only worth it if some struct is read through field accesses alone.
    fn is_beneficial(&self) -> Result<bool> {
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
) -> Result<Vec<ProjectionExpr>> {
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

fn push_below_filter(projection: &ProjectionExec, filter: &FilterExec) -> Result<Rewrite> {
    if contains_lambda(filter.predicate()) {
        return Ok(None);
    }
    let input = filter.input();
    let schema = input.schema();
    // Resolve the projection against the filter input, undoing the filter's own projection.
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

/// Operators without expressions whose children share their schema.
fn push_below_children(
    projection: &ProjectionExec,
    input: &Arc<dyn ExecutionPlan>,
) -> Result<Rewrite> {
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
            // Children may name their columns differently from the operator output.
            let child_schema = child.schema();
            let pushed = replace_columns(&extraction.exprs, |column| {
                Arc::new(Column::new(
                    child_schema.field(column.index()).name(),
                    column.index(),
                ))
            })?;
            Ok(Arc::new(ProjectionExec::try_new(pushed, Arc::clone(child))?) as _)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Some((
        exprs,
        replace_children_if_necessary(Arc::clone(input), children)?,
    )))
}

/// Column-only projections, such as the renames above Iceberg partition scans.
fn push_below_projection(projection: &ProjectionExec, inner: &ProjectionExec) -> Result<Rewrite> {
    if !inner.expr().iter().all(|e| e.expr.is::<Column>()) {
        return Ok(None);
    }
    let inner_schema = inner.schema();
    let mut extraction = Extraction::new(&inner_schema);
    let exprs = extraction.extract_all(projection.expr())?;
    if !extraction.is_beneficial()? {
        return Ok(None);
    }
    let pushed = replace_columns(&extraction.exprs, |column| {
        Arc::clone(&inner.expr()[column.index()].expr)
    })?;
    let pushed = Arc::new(ProjectionExec::try_new(pushed, Arc::clone(inner.input()))?);
    // The inner projection may replace field metadata, so the columns passing
    // through keep the metadata it assigned.
    let mut builder = SchemaBuilder::new();
    let mut identity = vec![];
    for (index, (e, field)) in extraction
        .exprs
        .iter()
        .zip(pushed.schema().fields())
        .enumerate()
    {
        match e.expr.downcast_ref::<Column>() {
            Some(column) => builder.push(
                inner_schema
                    .field(column.index())
                    .clone()
                    .with_name(&e.alias),
            ),
            None => builder.push(Arc::clone(field)),
        }
        identity.push(ProjectionExpr::new(
            Arc::new(Column::new(&e.alias, index)),
            e.alias.clone(),
        ));
    }
    let schema = builder
        .finish()
        .with_metadata(inner_schema.metadata().clone());
    let restored = ProjectionExec::try_new_with_schema_metadata(identity, pushed, &schema)?;
    Ok(Some((exprs, Arc::new(restored))))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use datafusion::arrow::datatypes::{Field, Fields};
    use datafusion::common::{DFSchema, internal_err};
    use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::functions::core::expr_fn::get_field;
    use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
    use datafusion::logical_expr::{Expr, col, lit};
    use datafusion::physical_expr::execution_props::ExecutionProps;
    use datafusion::physical_plan::displayable;
    use datafusion_physical_expr::create_physical_exprs;

    use super::*;
    use crate::projection_pushdown::ContextSafeProjectionPushdown;

    fn scan() -> Arc<dyn ExecutionPlan> {
        let fields = Fields::from(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("big", DataType::Utf8, true),
        ]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("g", DataType::Struct(fields), true),
        ]));
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(schema)),
        )
        .build();
        DataSourceExec::from_data_source(config)
    }

    fn physical(
        input: &Arc<dyn ExecutionPlan>,
        expr: &[Expr],
    ) -> Result<Vec<Arc<dyn PhysicalExpr>>> {
        create_physical_exprs(
            expr,
            &DFSchema::try_from(input.schema())?,
            &ExecutionProps::default(),
            &PhysicalPlanningContext::default(),
        )
    }

    fn project(
        input: Arc<dyn ExecutionPlan>,
        exprs: &[(Expr, &str)],
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let (exprs, names): (Vec<_>, Vec<_>) = exprs.iter().cloned().unzip();
        let exprs = physical(&input, &exprs)?
            .into_iter()
            .zip(names)
            .map(|(expr, name)| ProjectionExpr::new(expr, name));
        Ok(Arc::new(ProjectionExec::try_new(exprs, input)?))
    }

    fn filter(input: Arc<dyn ExecutionPlan>, predicate: Expr) -> Result<Arc<dyn ExecutionPlan>> {
        let predicate = physical(&input, &[predicate])?.remove(0);
        Ok(Arc::new(FilterExec::try_new(predicate, input)?))
    }

    fn optimize(plan: &Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let config = ConfigOptions::default();
        let optimized = PushDownStructFieldAccess.optimize(Arc::clone(plan), &config)?;
        let optimized = ContextSafeProjectionPushdown::new().optimize(optimized, &config)?;
        assert_eq!(optimized.schema(), plan.schema());
        Ok(optimized)
    }

    fn scans(plan: &Arc<dyn ExecutionPlan>) -> Vec<String> {
        displayable(plan.as_ref())
            .indent(true)
            .to_string()
            .lines()
            .filter(|line| line.contains("DataSourceExec"))
            .map(|line| line.trim().to_string())
            .collect()
    }

    #[test]
    fn field_access_reaches_scan_below_filter() -> Result<()> {
        let input = filter(scan(), col("id").gt(lit(100_i64)))?;
        let plan = project(input, &[(get_field(col("g"), "k"), "k")])?;
        assert_eq!(
            scans(&optimize(&plan)?),
            [
                "DataSourceExec: file_groups={0 groups: []}, projection=[get_field(g@1, k) as k, id], file_type=parquet"
            ]
        );
        Ok(())
    }

    #[test]
    fn filter_field_access_reaches_scan() -> Result<()> {
        let input = filter(scan(), get_field(col("g"), "k").gt(lit(100_i64)))?;
        let plan = project(input, &[(col("id"), "id")])?;
        assert_eq!(
            scans(&optimize(&plan)?),
            [
                "DataSourceExec: file_groups={0 groups: []}, projection=[id, get_field(g@1, k) as __sail_field_1], file_type=parquet"
            ]
        );
        Ok(())
    }

    #[test]
    fn field_access_reaches_scan_below_round_robin_repartition() -> Result<()> {
        let input: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
            scan(),
            Partitioning::RoundRobinBatch(4),
        )?);
        let plan = project(input, &[(get_field(col("g"), "k"), "k")])?;
        let scans = scans(&optimize(&plan)?);
        assert_eq!(scans.len(), 1);
        assert!(scans[0].contains("projection=[get_field(g@1, k) as k]"));
        Ok(())
    }

    #[test]
    fn field_access_reaches_scan_below_filter_with_projection() -> Result<()> {
        let input = scan();
        let predicate = physical(&input, &[col("id").gt(lit(100_i64))])?.remove(0);
        let input: Arc<dyn ExecutionPlan> = Arc::new(
            FilterExecBuilder::new(predicate, input)
                .apply_projection(Some(vec![1]))?
                .build()?,
        );
        let plan = project(input, &[(get_field(col("g"), "k"), "k")])?;
        let scans = scans(&optimize(&plan)?);
        assert_eq!(scans.len(), 1);
        assert!(scans[0].contains("get_field(g@1, k) as k"));
        // The struct itself must not be read, whether bare or renamed.
        let projection = scans[0]
            .split_once("projection=[")
            .and_then(|(_, rest)| rest.split_once(']'))
            .map(|(projection, _)| projection)
            .unwrap_or_default();
        assert!(
            !projection
                .split(", ")
                .any(|item| item == "g" || item.starts_with("g@") || item.starts_with("g as")),
            "{projection}"
        );
        Ok(())
    }

    fn metadata() -> HashMap<String, String> {
        HashMap::from([("key".to_string(), "value".to_string())])
    }

    /// A rename that replaces field metadata, like the projection above each Iceberg partition scan.
    fn renamed_scan() -> Result<Arc<dyn ExecutionPlan>> {
        let scan = scan();
        let schema = Schema::new(
            scan.schema()
                .fields()
                .iter()
                .map(|field| field.as_ref().clone().with_metadata(metadata()))
                .collect::<Vec<_>>(),
        );
        let exprs = physical(&scan, &[col("id"), col("g")])?
            .into_iter()
            .zip(["id", "g"])
            .map(|(expr, name)| ProjectionExpr::new(expr, name));
        Ok(Arc::new(ProjectionExec::try_new_with_schema_metadata(
            exprs, scan, &schema,
        )?))
    }

    #[test]
    fn field_access_reaches_scans_below_union_of_renames() -> Result<()> {
        let union = UnionExec::try_new(vec![renamed_scan()?, renamed_scan()?])?;
        let plan = project(union, &[(get_field(col("g"), "k"), "k"), (col("id"), "id")])?;
        assert_eq!(plan.schema().field(1).metadata(), &metadata());
        assert_eq!(
            scans(&optimize(&plan)?),
            ["DataSourceExec: file_groups={0 groups: []}, projection=[get_field(g@1, k) as k, id], file_type=parquet";
                2]
        );
        Ok(())
    }

    #[test]
    fn renamed_columns_keep_their_metadata() -> Result<()> {
        let plan = project(
            renamed_scan()?,
            &[
                (get_field(col("g"), "k"), "k"),
                (col("id") + lit(1_i64), "next"),
            ],
        )?;
        let optimized = optimize(&plan)?;
        // Expressions left above the moved field access may read field metadata.
        let Some(projection) = optimized.downcast_ref::<ProjectionExec>() else {
            return internal_err!("expected a projection, got {}", optimized.name());
        };
        assert_eq!(
            projection
                .input()
                .schema()
                .field_with_name("id")?
                .metadata(),
            &metadata()
        );
        assert_eq!(
            scans(&optimized),
            [
                "DataSourceExec: file_groups={0 groups: []}, projection=[get_field(g@1, k) as k, id], file_type=parquet"
            ]
        );
        Ok(())
    }

    #[test]
    fn struct_read_as_a_whole_stays_in_place() -> Result<()> {
        let input = filter(scan(), col("g").is_not_null())?;
        let plan = project(input, &[(get_field(col("g"), "k"), "k")])?;
        let optimized =
            PushDownStructFieldAccess.optimize(Arc::clone(&plan), &ConfigOptions::default())?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }
}
