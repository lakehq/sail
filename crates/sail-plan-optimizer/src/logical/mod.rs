// SPDX-License-Identifier: Apache-2.0

mod aggregate_rewrites;
mod common_subexpr_eliminate;
mod eliminate_cross_join;
mod eliminate_duplicated_expr;
mod eliminate_filter;
mod eliminate_join;
mod eliminate_limit;
mod eliminate_outer_join;
mod eliminate_sorts;
mod extract_equijoin_predicate;
mod filter_null_join_keys;
pub(crate) mod helpers;
mod optimize_projections;
mod optimize_unions;
mod partition_sensitive_subquery;
mod propagate_empty_relation;
mod push_down_filter;
mod push_down_limit;
mod refresh_lambda_variables;
mod replace_distinct;
mod rewrite_subqueries;
mod shared_cte;
mod simplify_predicates;
mod stage_seeded_random;

pub use crate::logical::aggregate_rewrites::{OptimizeAggregates, RewriteBinaryGrouping};
pub use crate::logical::common_subexpr_eliminate::CommonSubexprEliminate;
pub use crate::logical::eliminate_cross_join::EliminateCrossJoin;
pub use crate::logical::eliminate_duplicated_expr::EliminateDuplicatedExpr;
pub use crate::logical::eliminate_filter::EliminateFilter;
pub use crate::logical::eliminate_join::EliminateJoin;
pub use crate::logical::eliminate_limit::EliminateLimit;
pub use crate::logical::eliminate_outer_join::EliminateOuterJoin;
pub use crate::logical::eliminate_sorts::EliminateSorts;
pub use crate::logical::extract_equijoin_predicate::ExtractEquijoinPredicate;
pub use crate::logical::filter_null_join_keys::FilterNullJoinKeys;
pub use crate::logical::optimize_projections::OptimizeProjections;
pub use crate::logical::optimize_unions::OptimizeUnions;
pub use crate::logical::partition_sensitive_subquery::PullUpCorrelatedFiltersAbovePartitionSensitiveNodes;
pub use crate::logical::propagate_empty_relation::PropagateEmptyRelation;
pub use crate::logical::push_down_filter::PushDownFilter;
pub use crate::logical::push_down_limit::PushDownLimit;
pub use crate::logical::refresh_lambda_variables::RefreshLambdaVariables;
pub use crate::logical::replace_distinct::ReplaceDistinctWithAggregate;
pub use crate::logical::rewrite_subqueries::{
    PreparedSubqueryBinding, PreparedSubqueryFunctions, PreparedSystemCallSpec, RewriteSubqueries,
    SubqueryPreparedCallKind, prepare_subquery_rewrite_calls,
};
pub use crate::logical::shared_cte::{OptimizeSharedCtes, SplitSharedCteProjections};
pub use crate::logical::simplify_predicates::SimplifyPredicates;
pub use crate::logical::stage_seeded_random::StageSeededRandom;
