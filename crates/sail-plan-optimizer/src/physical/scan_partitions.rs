// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    Deferred, PlanGraph, Relation, RelationId, RelationKind, RepartitionKind, Scan, ScanRead,
};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_macro::rule;

use crate::logical::helpers::remap_relation_children;
use crate::physical::helpers::{known_partition_count, max_u32};

/// Adjusts automatic parallelism for Parquet row groups and removes redundant optimizer
/// round-robin repartitions directly above file scans.
#[rule(
    method = run,
    requires(
        Desugared,
        ColumnsResolved,
        FunctionsResolved,
        WellTyped,
        Decorrelated,
        SourcesPrepared,
        EffectsPlanned,
        DomainsConsistent,
        PhysicalStrategiesSelected,
        PhysicalRequirementsMet,
    ),
    ensures(
        Desugared,
        ColumnsResolved,
        FunctionsResolved,
        WellTyped,
        Decorrelated,
        SourcesPrepared,
        EffectsPlanned,
        DomainsConsistent,
        PhysicalStrategiesSelected,
        PhysicalRequirementsMet,
    ),
    preserves(),
)]
pub struct OptimizeScanPartitions;

impl OptimizeScanPartitions {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let limited_flags = compute_limited_relations(&graph);
        let mut rewriter = OptimizeScanPartitionsRewriter {
            repartition_file_scans: graph.context().planning.enable_repartition_file_scans,
            limited_flags,
        };
        rewrite_relations(graph, &mut rewriter)
    }
}

struct OptimizeScanPartitionsRewriter {
    repartition_file_scans: bool,
    limited_flags: alloc::vec::Vec<bool>,
}

fn is_blocking_relation(kind: &RelationKind) -> bool {
    matches!(
        kind,
        RelationKind::Aggregate(_)
            | RelationKind::Sort(_)
            | RelationKind::Window(_)
            | RelationKind::Join(_)
            | RelationKind::Distinct(_)
    )
}

fn is_limiting_relation(kind: &RelationKind) -> bool {
    match kind {
        RelationKind::Limit(l) => l.resolved_fetch.is_some(),
        RelationKind::LocalLimit(_) => true,
        RelationKind::Repartition(r) => matches!(
            r.kind,
            RepartitionKind::Single { fetch: Some(_) }
                | RepartitionKind::SortPreservingMerge { fetch: Some(_), .. }
        ),
        _ => false,
    }
}

fn compute_limited_relations(graph: &PlanGraph) -> alloc::vec::Vec<bool> {
    let n = graph.relations().len();
    let mut limited = alloc::vec![false; n];
    let sail_plan_core::graph::PlanRoot::Relation(root) = graph.root() else {
        return limited;
    };
    let mut stack = alloc::vec::Vec::new();
    stack.push((root, false));
    let mut steps = 0usize;
    let bound = n.saturating_mul(4).saturating_add(4);
    while let Some((rel_id, parent_limited)) = stack.pop() {
        steps += 1;
        if steps > bound {
            break;
        }
        let idx = rel_id.0 as usize;
        if idx >= n {
            continue;
        }
        let Some(rel) = graph.relation(rel_id) else {
            continue;
        };
        let limiting = is_limiting_relation(&rel.kind);
        let blocking = is_blocking_relation(&rel.kind);
        let here_limited = (parent_limited | limiting) & !blocking;
        #[expect(clippy::assign_op_pattern)]
        {
            limited[idx] = limited[idx] | here_limited;
        }
        let mut children = alloc::vec::Vec::new();
        rel.kind.push_inputs(&mut children);
        let mut ci = 0usize;
        while ci < children.len() {
            let child = children[ci];
            let cidx = child.0 as usize;
            if cidx < n {
                let should_push = (!limited[cidx]) | (!here_limited);
                if should_push {
                    stack.push((child, here_limited));
                }
            }
            ci += 1;
        }
    }
    limited
}

impl RelationRewriter for OptimizeScanPartitionsRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        match &relation.kind {
            RelationKind::Scan(scan) => {
                if self.repartition_file_scans
                    && let Deferred::Ready(read) = &scan.read
                    && read.is_file_scan
                    && !read.optimize_row_group_partitions
                    && read.partition_count > 1
                    && read.output_ordering.is_empty()
                    && read.limit.is_none()
                    && !read.wrap_input_file_metadata
                {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Scan(Scan {
                            site: scan.site,
                            source: scan.source.clone(),
                            snapshot: scan.snapshot.clone(),
                            read: Deferred::Ready(ScanRead {
                                projection: read.projection.clone(),
                                pushed_filters: read.pushed_filters.clone(),
                                partition_count: read.partition_count,
                                limit: read.limit,
                                statistics: read.statistics.clone(),
                                is_file_scan: read.is_file_scan,
                                wrap_input_file_metadata: read.wrap_input_file_metadata,
                                optimize_row_group_partitions: true,
                                supports_limit_pushdown: read.supports_limit_pushdown,
                                output_ordering: read.output_ordering.clone(),
                            }),
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
            }
            RelationKind::Repartition(rep)
                if matches!(rep.kind, RepartitionKind::OptimizerRoundRobin) =>
            {
                let mapped_input = require_mapped_relation(mapped, rep.input, origin)?;
                let default_p = max_u32(graph.context().planning.target_partitions, 1);
                let target = rep.num_partitions.unwrap_or(default_p);
                let rel_idx = id.0 as usize;
                let is_limited = rel_idx < self.limited_flags.len() && self.limited_flags[rel_idx];
                if (feeds_from_row_group_file_scan(graph, mapped_input)
                    || (is_limited && feeds_from_csv_file_scan(graph, mapped_input)))
                    && let Some(input_parts) = known_partition_count(graph, mapped_input)
                    && input_parts <= target
                {
                    return Ok(mapped_input);
                }
            }
            _ => {}
        }
        remap_relation_children(graph, id, relation, mapped)
    }
}

fn feeds_from_csv_file_scan(graph: &PlanGraph, id: RelationId) -> bool {
    let mut current = id;
    let mut steps = 0usize;
    let limit = graph.relations().len();
    while steps < limit {
        steps += 1;
        let Some(rel) = graph.relation(current) else {
            return false;
        };
        match &rel.kind {
            RelationKind::Scan(scan) => {
                if let Deferred::Ready(source_id) = scan.source
                    && let Some(source) = graph.resources().source(source_id)
                    && let Some(fmt) = graph.symbols().get(source.key.format)
                {
                    return fmt.eq_ignore_ascii_case("csv");
                }
                return false;
            }
            RelationKind::Filter(f) => current = f.input,
            RelationKind::Project(p) => current = p.input,
            RelationKind::Cooperative(c) => current = c.input,
            RelationKind::SubqueryAlias(a) => current = a.input,
            _ => return false,
        }
    }
    false
}

fn feeds_from_row_group_file_scan(graph: &PlanGraph, id: RelationId) -> bool {
    let mut current = id;
    let mut steps = 0usize;
    let limit = graph.relations().len();
    while steps < limit {
        steps += 1;
        let Some(rel) = graph.relation(current) else {
            return false;
        };
        match &rel.kind {
            RelationKind::Scan(scan) => {
                return match &scan.read {
                    Deferred::Ready(read) => {
                        read.is_file_scan && read.optimize_row_group_partitions
                    }
                    Deferred::Pending(_) => false,
                };
            }
            RelationKind::Filter(f) => current = f.input,
            RelationKind::Project(p) => current = p.input,
            RelationKind::Cooperative(c) => current = c.input,
            RelationKind::SubqueryAlias(a) => current = a.input,
            _ => return false,
        }
    }
    false
}
