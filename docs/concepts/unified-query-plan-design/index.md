---
title: Unified Query Plan Design
rank: 3
---

# Unified Query Plan Design

**Design proposal.** The compatibility baseline is Sail `v0.8.0` (`2880211d67f8e95eba23636080d06e23dcc3efb7`) with DataFusion 56. The types, rules, and proof targets below describe the proposed architecture. Verification of the Rust implementation remains a delivery requirement.

| Start Here                                             | Continue With                                                                                                                                                             |
| ------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [Worked Query](#a-query-through-the-compiler)          | [Ownership and Crate Layout](#_2-ownership-and-crate-layout) · [Graph and Rule Contracts](#_3-graph-identity-and-rule-contracts) · [Plan Language](#_4-the-plan-language) |
| [Analysis](#_5-analysis-and-external-work)             | [Logical Optimization and Preparation](#_6-logical-optimization-and-preparation) · [Physical Planning](#_7-physical-planning-and-execution)                               |
| [Semantics and Proofs](#_8-semantics-and-verification) | [Public APIs](#_9-public-apis-and-diagnostics) · [Coverage Gates](#_10-coverage-and-verification-gates) · [Migration](#_11-migration-and-acceptance)                      |

## 1. One Representation from Syntax to Tasks

Sail currently translates [the query specification](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-common/src/spec/plan.rs) into DataFusion logical plans, rewrites them across multiple crates, builds physical plans in [the session planner](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-session/src/planner.rs), and rewrites them again in [the job planner](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-execution/src/job_graph/planner.rs). Each translation boundary risks losing semantic context, such as duplicate display names, user-requested writer sort order, or whether a distributed join can safely replay its build side.

This design replaces those intermediate representations with **one immutable `Plan<C>`** backed by a `PlanGraph`:

- **Independent type-level evidence (`C`).** Instead of a rigid linear phase hierarchy, `C` tracks independent facts established or carried by rules. A consumer requests only the facts it needs. A plan enters at ingress as `Plan<Initial>` (storage-checked only), and each rule application `plan.apply(&rule)` returns `Plan<After<R, C>>`. Rules declare their contracts once, and combinators (`Then`, `Optional`, `FixedPoint`) propagate only facts guaranteed on every path.
- **Resumable schedules.** The engine composes [typed computations](#typed-computations) around synchronous rules. Their waiting states retain exactly where to resume after external work. [CTE feedback](#shared-cte-feedback) uses the same loop and branch operations as other planning decisions.
- **Portable descriptions vs. live resources.** `PlanGraph` stores immutable, portable definitions (sources, functions, snapshots) in [`PlanResources`](#portable-resources-and-their-uses) so rules run synchronously without live providers. The backend holds live objects, leases, and snapshot pins in a statement-scoped [`ResourceRegistry`](#statement-resource-registry).
- **Task-local DataFusion execution.** Planning, explain, catalog view storage, job scheduling, and the worker protocol use Sail types exclusively. Physical rules optimize [explicit exchanges](#exchanges-in-the-physical-plan) in one connected graph, `sail-execution` extracts [`PlanFragment`](#from-exchanges-to-jobgraph) stages into `JobGraph`, and each worker builds a DataFusion `ExecutionPlan` only inside task execution. No downstream rule inspects a DataFusion tree to rediscover a sort, join, projection, or commit.

```text
SQL, Spark Connect, Flight SQL
  ↓  decode syntax and check input boundaries
Analyze        resolve names and functions, desugar and coerce
  ↓
Lower          eliminate correlation and bind subquery results
  ↓
Optimize       run optional rewrites, revisit shared CTEs
  ↓
Prepare        import sources, writes and stream operators
  ↓
Plan execution select algorithms, enforce requirements, optimize exchanges, bind slots
  ↓
Dispatch       validate the statement and extract fragments for JobGraph
  ↓
Execute        bind task inputs and construct worker-local DataFusion plans
  ↓
Arrow batch streams and command results
```

Analysis, optimization, and preparation name schedule stages only. They confer no evidence by themselves. Each successful rule publishes a snapshot in the same graph language, preserving user intent separately from execution strategies, identifying columns independently of names and positions, and making execution dependencies explicit before task dispatch.

| Decision                            | Owner                                   | Result                                                                  |
| ----------------------------------- | --------------------------------------- | ----------------------------------------------------------------------- |
| How is a statement represented?     | `sail-plan-core`                        | Graph, canonical predicates, contracts and combinators                  |
| What does a request mean?           | `sail-plan-analyzer`                    | Resolved fields, functions, scopes, errors and effects                  |
| Who defines function primitives?    | `sail-plan-function`                    | [Contracts and kernel factories](#function-resolution-and-contracts)    |
| Which rewrites are legal?           | `sail-plan-optimizer`                   | Rules with explicit guards and proof obligations                        |
| Which legal alternative is cheaper? | `sail-plan-optimizer` (`search`)        | Untrusted search proposals for checked validation and replay            |
| What runs where?                    | `sail-plan-optimizer`                   | Algorithms, layout, bindings, exchanges and placement                   |
| Which rules run and when?           | `sail-plan-engine`                      | Typed plans and resumable schedules for requests, branches and feedback |
| Who fulfills external requests?     | `sail-plan-service`                     | Async APIs, external calls, caching and the engine loop                 |
| What stays live?                    | `sail-plan-backend`                     | Execution interfaces, leases, resource bindings and prepared kernels    |
| How does a task run?                | `sail-execution` and registered kernels | Streams, transport, resource management and metrics                     |

### A Query through the Compiler

```sql
SELECT l.k AS k, r.k AS k
FROM t AS l JOIN t AS r ON l.k = r.k
WHERE l.v > 0
ORDER BY l.k
LIMIT 2 OFFSET 1
```

1. **Ingestion** preserves two source occurrences, qualified paths, aliases, global ordering, skip, and fetch. Duplicate output names are legal.
2. **Analysis** pins one table version through planning services. Both scans share one `SourceId` and `SnapshotId` but introduce fresh bindings: left `[k#1, v#2]`, right `[k#3, v#4]`. The join compares `#1` and `#3`, the projection emits `[k#5 ← #1, k#6 ← #3]`, and the sort reads `#5`.
3. **Logical optimization** pushes `l.v > 0` toward the left scan and drops unused `#4` while preserving multiplicity (a self-join does not imply uniqueness).
4. **Preparation** derives separate read projections from the shared base schema. If row-group pruning on the left scan is inexact, the scan reads `#2`, evaluates the residual, and only then drops `#2`. The right scan reads only its first column.
5. **Physical planning** selects a partitioned hash join on `Join.strategy`. Property enforcement inserts exchanges where routing is incompatible. A local top-3 followed by an ordered merge and a single global slice is valid, whereas pushing `OFFSET 1` into each partition is rejected.
6. **Binding** maps both key expressions to index 0 on distinct input ports and preserves both public `k` names. `ExchangeWrite` and `ExchangeRead` pairs capture both hash shuffles and the gather, and each worker receives only its extracted fragment and task bindings.

For left keys `[1, 1, 2]` with positive values and identical right keys, the sorted join yields four `(1, 1)` rows and one `(2, 2)`, so the final slice returns two `(1, 1)` rows.

## 2. Ownership and Crate Layout

Split planning across seven crates plus a compile-time proc-macro crate, keeping the legacy `sail-plan` crate unchanged during coexistence. Arrows point from consumer to dependencies:

```text
sail-spark-connect / sail-flight  → sail-session, sail-plan-service
sail-session                      → sail-plan-service, sail-plan-function, sail-plan-backend, sail-execution, formats
sail-plan-service                 → sail-plan-engine, sail-plan-optimizer (search), sail-plan-backend,
                                    sail-plan-core, sail-sql-analyzer, sail-catalog, formats
sail-plan-engine                  → sail-plan-core, sail-plan-analyzer, sail-plan-optimizer
sail-plan-analyzer                → sail-plan-core, sail-plan-macros (compile time)
sail-plan-optimizer               → sail-plan-core, sail-plan-macros (compile time)
sail-execution                    → sail-plan-backend, sail-plan-core
formats / sail-physical-plan      → sail-plan-backend, sail-common-datafusion, sail-plan-core
sail-plan-backend                 → sail-plan-core, sail-common-datafusion, Arrow, kernel APIs
sail-plan-function                → sail-plan-core, sail-plan-backend, sail-function, sail-python-udf, Arrow, DataFusion
sail-catalog / sail-sql-analyzer  → sail-plan-core
sail-plan-core                    → Rust core and alloc
sail-plan-macros                  → proc-macro parsing and quoting libraries
```

Key architectural boundaries and rationale:

- **Analyzer and optimizer are independent.** Both depend on `sail-plan-core` and declare contracts beside their own implementations, avoiding cross-crate coupling between semantic elaboration and rewrites.
- **Engine and backend are independent.** `sail-plan-engine` is pure and synchronous (`core`, `analyzer`, `optimizer` only), so it can be formally extracted and tested deterministically without async runtimes or I/O. `sail-plan-service` bridges them by driving the async request loop and handing completed graphs to `sail-plan-backend`.
- **One binary, two roles.** The [Sail CLI](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-cli/src/runner.rs) selects the server or worker at runtime. `sail-session` initializes the same immutable `FunctionPrimitiveRegistry` once per process. Local workers can share it with the server. Remote workers admit and execute fragments without running the analyzer, optimizer, or engine.
- **Per-family vertical split.** Each operator and its strategy types live together in `sail-plan-core` (for example `graph/operator/join.rs` and `constraint/strategies.rs`), its selector lives in `sail-plan-optimizer` (`physical/join_strategy.rs`), property enforcement lives in `physical/enforce.rs`, and kernel instantiation lives in `sail-plan-backend` (`kernel/join.rs`).
- **Incremental crate retirement.** Keep `sail-physical-plan` under its current name during migration until only kernels remain. Move shared `Range` and `ShowStringFormat` definitions out of `sail-logical-plan` first. Keep low-level access leases and snapshot pins in `sail-common-datafusion`.

### Crate Responsibilities and Module Structure

Every directory uses `mod.rs` for its public surface and orchestration. Constructors, validation, and interpretation stay separate.

| Crate                 | Core Modules and Responsibilities                                                                                                                                                                                                                                                                              |
| --------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `sail-plan-macros`    | `#[rule]` proc-macro parser (`parse.rs`) and emitter (`expand.rs`) generating `Rule`, `PrimitiveRule`, `Applicable`, `Provides`, and `Carries`, with positive/negative compilation tests.                                                                                                                      |
| `sail-plan-core`      | `graph/` (arenas, identities, symbols, types, values, schemas, expressions, operators, commands, `resources/`, `fragment.rs`, construction, import, compaction), `rule/` (traits, evidence, `combinator/`), `constraint/`, `boundary/`, `properties/`, `rewrite/`, `evaluation/` (pure reference interpreter). |
| `sail-plan-analyzer`  | `analyze/`: parameters, relations, views, scope, missing inputs, `FunctionResolverRegistry`, coercion, projection, grouping, joins, set operations, subqueries, windows, generators, CTEs, metadata, DataFrame ops, commands, UDFs.                                                                            |
| `sail-plan-function`  | `registry/` (`FunctionPrimitiveRegistry`), `scalar/`, `aggregate/`, `window/`, and other families. Each primitive defines its planning contract and kernel factory together.                                                                                                                                   |
| `sail-plan-optimizer` | `optimize/` (lowering, simplification, decorrelation, relational/CTE rules), `prepare/` (metadata, scan, write, fragment, streaming), `physical/` (selection, strategies, enforcement, exchange, cluster, binding, `proposals.rs`), and untrusted `search/` (join order, cardinality, cost, scan groups).      |
| `sail-plan-engine`    | Pure `start`/`resume` API and opaque `Continuation`. Private `computation/` owns composition and suspension, `runtime/` owns batches, IDs and budgets, and `schedule/` owns `Plan<C>`, rule adapters, worklists, feedback and dispatch.                                                                        |
| `sail-plan-service`   | Public async API (`compile.rs`, `execute.rs`, `explain.rs`, `configuration.rs`, `diagnostics.rs`), `services/` (catalog, source, function, format, python, auxiliary, checkpoint, cache, search), and temporary `migration/` adapters.                                                                         |
| `sail-plan-backend`   | `job.rs` (`JobRunner`, `JobService`), `admission/` (`CompiledStatement`, range/worker admission), `datafusion.rs` (task-local `ExecutionPlan` builder), `registry/` (`ResourceRegistry`, `StatementLease`, `SnapshotAcquisitionKey`), `arrow/`, and `kernel/`.                                                 |
| `sail-execution`      | `job_graph/` (fragment-based `JobGraph` assembly, scheduling, exchange, range) and `proto/` (wire fragment and payload codecs).                                                                                                                                                                                |

### Naming and API Discipline

- Use **plan** for a statement and **graph** for its arena storage. Avoid the term "IR" in paths, types, comments, and diagnostics.
- Spell out domain terms (`Specification`, `Expression`, `Attribute`, `Reference`, `FunctionDefinition`, `SnapshotDescription`). Use `Id` for identity types (`RelationId`, `AttributeId`) and `Identifier` for SQL names. Retain exact spellings for external wire or legacy symbols (such as Connect `plan_id` or legacy `Expr` in migration adapters).
- Name operators after the operation (`Join`), strategies after the algorithm (`JoinStrategy::Hash`), rule methods after the transformation (`select_join_strategy`), and predicates after facts (`can_share`).
- Keep extractable planning code first-order: closed enums, checked indices, explicit state, and finite loops. Isolate async runtimes, dynamic dispatch, live handles, floating-point cost arithmetic, serialization, and display formatting in adapters.

## 3. Graph, Identity, and Rule Contracts

### Snapshots and Construction

```rust
// sail-plan-core (re-exported by sail-plan-engine)
pub struct Initial;

// sail-plan-engine/src/schedule/mod.rs
pub struct Plan<C = Initial> {
    graph: PlanGraph,
    evidence: PhantomData<fn(C) -> C>,
}

impl Plan<Initial> {
    fn from_graph(graph: PlanGraph) -> PlanResult<Self> {
        check_storage(&graph)?;
        let graph = graph.compact()?;
        Ok(Self { graph, evidence: PhantomData })
    }
}

// sail-plan-core/src/graph/
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct RelationId(pub(super) u32);

pub enum PlanRoot {
    Relation(RelationId),
    Command(CommandId),
}

pub struct PlanGraph {
    root: PlanRoot,
    context: StatementContext,
    symbols: SymbolTable,
    types: Vec<DataType>,
    literals: ValueStore,
    expressions: Vec<Expression>,
    relations: Vec<Relation>,
    commands: Vec<Command>,
    resources: PlanResources,
}

pub struct Relation {
    operator: Operator,
    output: Resolvable<OutputSchema>,
    origin: Origin,
}

pub enum Resolvable<T, U = ()> {
    Pending(U),
    Known(T),
}

pub enum ColumnReference {
    Name(UnresolvedColumn),
    Attribute(AttributeId),
    Bound { attribute: AttributeId, slot: InputSlot },
}

pub struct InputSlot {
    port: InputPort,
    index: u32,
}
```

- **Evidence isolation.** Only the private `sail-plan-engine::schedule` module can construct `Plan<C>` or call `Plan::apply`. Invariant `PhantomData<fn(C) -> C>` blocks subtyping casts and avoids inheriting `Send`/`Sync` constraints from `C`. `Plan<Initial>` asserts storage invariants only, never semantic facts. `into_graph()` discards all evidence, and evidence is never deserialized from wire or storage formats.
- **Operator-owned decisions.** `Resolvable<T, U>` records a pending decision (and its prior syntax `U` when needed) directly on the owning operator. `Join` holds separate `condition` and `strategy` fields, while `Filter` has no strategy slot. This prevents invalid cross-family assignments at compile time and allows later rules to change a strategy without rebuilding predicates.
- **Representation safety.** Untrusted ingress checks root kind, arena lengths, and all indices before indexing. A checked topological traversal enforces strictly decreasing rank across all structural edges: relation inputs, `Explain` commands, expression subqueries, windows, defaults, pushed filters, extension inputs, range samples, portable resource definitions, type/value children, and `ExchangeRead.exchange -> ExchangeWrite -> producer`. Fragment `Input` nodes are leaves checked against their ports. Lexical references (CTE, work table, lambda, scalar result, outer row) are binder uses rather than structural back edges, with ordinary binding cycles rejected.

### Building an Owned Graph

Start every graph with a valid leaf constructor (`PlanGraph::from_scan`, `Values`, or a leaf command) to avoid empty graphs or sentinel IDs. Each operator method takes explicit `RelationId` inputs in port order, validates edges and limits via `prepare_relation`, reserves capacity before pushing, updates `root` to the new `RelationId`, and returns `PlanResult<RelationId>`.

```rust
impl PlanGraph {
    pub(crate) fn append(&mut self, operator: Operator) -> PlanResult<RelationId> {
        let relation = self.prepare_relation(operator)?;
        let id = RelationId(u32::try_from(self.relations.len())?);
        self.relations.try_reserve(1)?;
        self.relations.push(relation);
        self.root = PlanRoot::Relation(id);
        Ok(id)
    }

    pub fn select_relation_root(&mut self, id: RelationId) -> PlanResult<()> {
        self.check_relation(id)?;
        self.root = PlanRoot::Relation(id);
        Ok(())
    }
}
```

Because every arena prefix stays intact throughout construction (and across suspension), building a second branch temporarily moves `root` without invalidating saved identifiers for the first branch. Adding expressions, types, values, or resources leaves `root` unchanged. On error, all fallible work finishes before `push`, so the old root and relation sequence remain intact. Use `select_relation_root` (or checked command selection) to reuse an existing node or restore an enclosing root after constructing a nested subquery. Compaction runs only at publication, renumbering reachable entries and remapping all retained references.

### Portable Resources and Their Uses

`PlanResources` stores immutable external descriptions in separate typed arenas (`SourceId`, `FunctionId`, `SnapshotId`) so rules can inspect schemas, capabilities, function declarations, and effects without live providers.

```rust
pub struct PlanResources {
    sources: Vec<SourceDefinition>,
    functions: Vec<FunctionDefinition>,
    snapshots: Vec<SnapshotDescription>,
}

pub struct SourceDefinition {
    pub key: SourceKey,
    pub base_schema: SourceSchema,
    pub capabilities: SourceCapabilities,
}

pub struct FunctionDefinition {
    pub key: FunctionKey,
    pub primitive: FunctionPrimitiveKey,
    pub options: FunctionOptions,
}

pub struct SnapshotDescription {
    pub source: SourceId,
    pub key: SnapshotKey,
    pub metadata: SnapshotMetadata,
}
```

- **Checked lookups.** `snapshot_for(source, id)` verifies that the snapshot belongs to the referenced `SourceId`. Failed lookups fail closed in predicates and emit boundary diagnostics.
- **Stable keys vs. local indices.** `SourceKey`, `FunctionKey`, and `SnapshotKey` identify external objects, versions, overloads, and behavior-changing options across graphs and authorize runtime lookups, without granting access. Arena indices are meaningful only within their owning graph or through explicit remapping. Never intern conflicting schemas or capabilities under one key.
- **Site-specific payloads.** `Scan` stores `site: SiteId`, `source: Resolvable<SourceId, SourceSyntax>`, `snapshot: Resolvable<Option<SnapshotId>, SnapshotSelector>`, and `read: Resolvable<ScanRead>` (base-schema projection, pushdown decisions, residual expressions, layout). `Known(None)` is valid only for sources that require no snapshot, and a pending selector never means "read latest at execution." Each [function call](#types-values-and-calls) owns its arguments and evaluation site. Calls sharing a definition may have different result fields.

### Independent Constraints

Every constraint has one canonical type in `sail-plan-core` and one pure, total, fail-closed `Constraint::holds(&PlanGraph) -> bool` implementation that reads only the graph and its frozen context. The [semantic invariant](#function-validity-in-the-semantic-world) relates resolved calls to their primitive contracts separately.

```rust
// sail-plan-core
pub trait Constraint {
    fn holds(graph: &PlanGraph) -> bool;
}

pub trait Satisfies<K: Constraint> {}

pub trait Rule {
    fn apply(&self, graph: PlanGraph) -> PlanResult<PlanGraph>;
    fn then<B: Rule>(self, next: B) -> Then<Self, B> where Self: Sized {
        Then::new(self, next)
    }
}

pub trait PrimitiveRule: Rule {
    fn requires(graph: &PlanGraph) -> bool;
    fn ensures(graph: &PlanGraph) -> bool;
    fn preserves(before: &PlanGraph, after: &PlanGraph) -> bool;
    fn carries(before: &PlanGraph, after: &PlanGraph) -> bool;
}

pub trait Applicable<C>: Rule {}
pub trait Provides<C, K: Constraint>: Rule {}
pub trait Carries<K: Constraint>: Rule {}
pub trait Skippable: Rule {}

pub struct After<R, C>(PhantomData<fn() -> (R, C)>);

impl<R, C, K: Constraint> Satisfies<K> for After<R, C>
where
    R: Provides<C, K>,
{
}

// sail-plan-engine/src/schedule/mod.rs
impl<C> Plan<C> {
    fn apply<R: Applicable<C>>(self, rule: &R) -> PlanResult<Plan<After<R, C>>> {
        let graph = <R as Rule>::apply(rule, self.graph)?;
        Ok(Plan { graph, evidence: PhantomData })
    }
}
```

- **Why `Provides` sits behind one blanket `Satisfies` impl.** `sail-plan-core` owns `Satisfies<K>` and `After<R, C>`. If downstream crates implemented `Satisfies<K>` directly for `After<LocalRule, C>`, Rust orphan rules would reject it. Instead, the core provides one blanket impl delegating to `R: Provides<C, K>`, which analyzer and optimizer crates implement on their local rule types.
- **Evidence authority.** External crates can implement `Rule` and `Provides` for their own types, but calling them directly returns only a raw `PlanGraph`. Only private `Plan::apply` inside `sail-plan-engine::schedule` attaches `After<R, C>`. Public engine entry points select fixed schedules and never accept caller-supplied rules, evidence types, or callbacks.

| Canonical Constraint      | Meaning of `holds`                                                                                                                                 |
| ------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- |
| `InputSyntaxValid`        | Frontend roles, flags, literals, and input resources are legal. No injected catalog answers, exchanges, free fragment inputs, or task state exist. |
| `Desugared`               | No surface-only expression, relation, or command syntax remains (including placeholders and unlowered `HAVING`).                                   |
| `ColumnsResolved`         | Every column denotes a visible input or lexical binding. Physically bound columns retain that binding identity.                                    |
| `FunctionsResolved`       | Each surviving call has a known `FunctionId` referencing a definition, with canonical arguments and explicit coercions.                            |
| `WellTyped`               | Expression and operator fields, schemas, nullability, collation, and metadata are internally consistent.                                           |
| `SourcesPrepared`         | Every scan has a resolved source, valid snapshot policy/binding, site-specific read decisions, and typed ports.                                    |
| `EffectsPlanned`          | Commands, writes, checkpoints, and barriers declare explicit dependencies and execution policies.                                                  |
| `DomainsConsistent`       | Input domains (`Batch` vs. `Flow`) match their consumers, with explicit adapters for conversions.                                                  |
| `Decorrelated`            | No outer references or unresolved subquery evaluations remain. Scalar reads have a dominating producer.                                            |
| `ImplementationsSelected` | Each required operator strategy, call strategy, and layout is resolved and locally legal. Input properties may still be outstanding.               |
| `RequirementsMet`         | Distribution, ordering, alignment, writer choices, and root requirements are discharged, and temporary planning guards are removed.                |
| `ExchangesValid`          | Every `ExchangeRead` names a compatible `ExchangeWrite`, and routing, placement, sharing, blocking, and range parameters match deployment limits.  |
| `ColumnsBound`            | Every physical column reference binds to the exact port, index, and field of its evaluation environment.                                           |

These constraints form an unordered vocabulary, not a fixed sequence. Two additional predicates—`FragmentClosed` (on `PlanFragment`) and `ParametersBound` (on a worker task)—are checked outside the full-statement `Constraint::holds` trait.

### One Declaration per Rule (`#[rule]`)

Every primitive rule attaches one `#[rule]` attribute to a non-generic unit or named-field struct and implements the named inherent method `(&self, PlanGraph) -> PlanResult<PlanGraph>`:

```rust
#[rule(
    method = simplify,
    requires(WellTyped),
    ensures(WellTyped),
    preserves(ColumnsResolved, FunctionsResolved, SourcesPrepared, Decorrelated),
)]
pub struct SimplifyPredicates;

impl SimplifyPredicates {
    fn simplify(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        simplify_predicates(graph)
    }
}
```

| Clause              | Generated Rust                                                                                               | Proof Obligation                                                                                          |
| ------------------- | ------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------- |
| `requires(K, ...)`  | `Applicable<C>` with `C: Satisfies<K> + ...`, and conjunction in `requires(g)`                               | Assume each predicate on entry.                                                                           |
| `ensures(K, ...)`   | Unconditional `Provides<C, K>` and conjunction in `ensures(g)`                                               | Prove each predicate on every successful output.                                                          |
| `preserves(K, ...)` | Conditional `Provides<C, K> where C: Satisfies<K>`, and pointwise implications in `preserves(before, after)` | Prove `H(K, before) → H(K, after)` on every admitted input (even when the caller lacks evidence for `K`). |

- **Carrying and forgetting.** The macro also generates `Carries<K>` and pointwise implications in `carries(before, after)` over `ensures ∪ preserves` (pointwise rather than whole-conjunction so losing one of two ensured facts on a partial input is caught). Any key omitted from both `ensures` and `preserves` becomes statically unknown after the rule and cannot be recovered by looking through `After`.
- **Macro guardrails.** Resolve all generated traits and constraint keys through `::sail_plan_core` to resist local shadowing. Reject duplicate keys, overlap between `ensures` and `preserves`, required keys listed in `preserves` (use `ensures` to retain them unconditionally), generic structs, missing/duplicate clauses, and handwritten primitive trait impls in `sail-plan-analyzer` and `sail-plan-optimizer`. Deny unconditional recursion so a missing inherent `apply` method cannot recurse into `Rule::apply`.
- **No production re-scans.** `PrimitiveRule` predicates exist for Lean extraction and contract tests. Production `Plan::apply` runs only the transformation itself, keeping user-facing diagnostics inside the rule and validating untrusted inputs once at system boundaries.
- **Configuration uniformity.** `PrimitiveRule` predicates take no `&self`. All instances of a rule type share one contract across all valid configurations. Any behavior-changing setting must live in the frozen `StatementContext`.

### Identity, Scope, and Sharing

| Identifier Family                                                              | Scope and Semantics                                                                                                                                     |
| ------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `RelationId`, `CommandId`, `ExpressionId`, `DataTypeId`, `ValueId`, `SymbolId` | Checked `u32` arena indices local to one owner. Compare decoded content across graphs, never raw indices.                                               |
| `AttributeId`                                                                  | Fresh binding per introduced output. Forwarded only when unambiguous. Self-join inputs, aliases, and CTE references always introduce distinct bindings. |
| `CommonTableExpressionId`, `SubqueryId`, `LambdaId`, `SiteId`                  | Statement-scoped IDs. `SiteId` tracks a syntactic occurrence through rebuilds. Duplicated computations get fresh sites unless explicitly materialized.  |
| `SourceId`, `FunctionId`, `SnapshotId`                                         | Indices into the owning `PlanResources`.                                                                                                                |
| `SourceKey`, `FunctionKey`, `SnapshotKey`                                      | Portable external identities used for cross-graph comparison and runtime authorization.                                                                 |
| `FunctionPrimitiveKey`                                                         | Versioned identity of a primitive shared by compatible function definitions. Independent of SQL spelling.                                               |
| Connect `plan_id`                                                              | Foreign DataFrame reference ID. `WithRelations` uses scoped last-entry semantics.                                                                       |
| `SourceMap`                                                                    | External spans and protocol locations. Semantic text (defaults, view bodies, procedure predicates) also lives in typed payloads.                        |

`OutputSchema` holds ordered attributes whose `AttributeId` values are unique while display names may duplicate. Outer joins widen nullability while keeping referenced bindings. Reusing an arena index shares storage only. Single evaluation at runtime requires an explicit materialization node with its reader set. Identifier matching uses session case/quoting policy and string comparison uses data collation, independent of symbol allocation order.

### Traversal, Rebuilding, Import, and Compaction

1. **Exhaustive edge enumeration.** Each arena family exposes a single role-labeled edge enumeration consumed by traversal, import, liveness, serialization, and validation. Include resource edges (scans, calls, commands -> `PlanResources` -> snapshots -> sources -> symbols/types/values).
2. **Explicit-stack traversal.** Walk frozen inputs with an explicit stack and lexical frame tracking, recursing only on lower-ranked children. Schedule newly synthesized work for a later bounded pass.
3. **Bottom-up rebuilding.** Freeze original arena lengths, traverse only that prefix, append replacements via `PlanGraph` methods, recompute output schemas and expressions, and rebase or reset affected `Resolvable` strategy payloads. Memoize by `(id, lexical frame, port layout, demand, site)` so rewriting one parent never mutates another.
4. **Unified import and compaction.** View expansion, format fragments, and execution fragments share one checked import operation: import dependencies first, deduplicate equivalent decoded definitions by content, remap all local arena and resource indices via distinct per-arena maps, freshen local binders, and check free port mappings. Publication compacts from all roots (including exchanges and contract expressions), discarding old snapshot caches. Budget graph growth and contextual visits separately.

### Binding Is the Last Structural Rule

`bind_columns` specializes expressions to `ColumnReference::Bound { attribute, slot }` as the final structural step. A slot is valid only when the selected port and index match the expected `AttributeId`, type, nullability, and storage layout.

| Expression Site                               | Input Environment                                                                                                                                        |
| --------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Projection, filter, sort, exchange, writer    | Respective child output schema                                                                                                                           |
| Join keys and residual                        | Each key reads its own side. The residual sees both ports before output reordering and outer null extension.                                             |
| Scan filters and output                       | Filters read the unprojected base schema. Read projection keeps residual and hidden fields. Output projection maps to returned positions.                |
| Aggregate and window                          | Inputs, grouping keys, per-call filters, and orders read input fields. Final aggregates read the declared state schema. Window results follow the child. |
| Scalar result, CTE reader, lambda             | Dedicated typed lexical slots. An empty scalar result produces a nullable field.                                                                         |
| Fragment input, format fragment, range sample | Declared port schema (including hidden fields), validated after import                                                                                   |

## 4. The Plan Language

### Types, Values, and Calls

Map [query specification data types](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-common/src/spec/data_type.rs) and Arrow fields through a `(logical type, storage layout)` pair, preserving configured defaults vs. explicit choices until analysis and round-tripping nested metadata through catalogs, views, and worker codecs.

| Family         | Required Information                                                                                                                           |
| -------------- | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| Primitive      | Null, Boolean, signed/unsigned integers, raw IEEE 16/32/64 bits, Decimal128/256 (signed scale, precision, checked coefficient)                 |
| Text and bytes | `CHAR`/`VARCHAR`/unbounded string constraints, collation ID and strength, binary/fixed width, 32/64-bit offsets or view layout                 |
| Temporal       | Date32/64, Time32/64, timestamp unit + local/no-TZ + exact Arrow label, duration, interval unit and start/end fields                           |
| Nested         | List/large/fixed/view, positional struct, map entries (key, value, sorted flag), dense/sparse union with tag map, dictionary, run-end encoding |
| Extended       | UUID, Variant, geometry/geography (SRID, interpolation), JVM/Python UDT (serialized identity + underlying SQL type)                            |

- **Values.** `TypedValue { data_type: DataTypeId, value: Option<ValueId> }` separates typed nulls from omitted arguments. `ValueStore` stores raw bits/bytes and composite children in topological order, normalizing only where comparison semantics require it. Zero-column relations still preserve row counts.
- **Expressions.** Separate four layers:
  - _Syntax_: unresolved attributes (with metadata flag), aliases/multi-aliases, wildcards (`*`, `ILIKE`, `EXCEPT`, `REPLACE`), field updates, lambdas, inline UDFs, `COLLATE`, dynamic identifiers, placeholders, `DEFAULT`, table arguments, generators, and Connect `plan_id` references. Preserve cast naming and `is_try` independently of session ANSI mode.
  - _Slots_: `SelectItem`, `CallArgument`, `SortOrder`, `GroupingItem`, `WindowSpecification`, `InsertValue`, and `PartitionItem` (preserving named arguments, `ROLLUP`/`CUBE`/grouping sets, frames, null order, and static vs. dynamic partitions).
  - _Analyzed forms_: literals, columns, outer references, 3-valued Boolean ops, comparisons, null-safe equality, `BETWEEN`, pattern matching, casts, `CASE`, `IN` lists, calls, lambdas, subqueries, `ScalarResult(SubqueryId)`, and input-file metadata. Model negation explicitly (`IS DISTINCT FROM` negates null-safe equality).
  - _Calls_: use one expression variant through resolution. Keep distinctness, filter, order, window, null treatment, and normalized call options such as seeds and keyword bindings at the site.

```rust
pub struct FunctionCall {
    pub site: SiteId,
    pub function: Resolvable<FunctionId, FunctionSyntax>,
    pub arguments: Vec<CallArgument>,
    // Family-specific clauses and call options omitted.
}
```

`Pending(FunctionSyntax)` preserves the original invocation. [Resolution](#function-resolution-and-contracts) can replace the entire expression or produce `Known(FunctionId)` for a primitive call. The enclosing `Expression` carries the result `Field` and inferred properties. Read parameter types from the coerced child expressions. Preserve the original spelling and argument display names for output naming and diagnostics.

### Operator Families

Put algorithm choices on the operator that executes them using `Resolvable` fields. Introduce a distinct operator node whenever execution introduces a separate operation, port, state transition, or result (so exchanges, partial aggregates, and ordered merges stay explicit).

| Family                 | Operators and Decisions                                                                                                                                                                                                   |
| ---------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Sources                | `Scan` (catalog, temporal, dynamic, path/format, local, cached, checkpoint, table functions), `Range`, `Values`, `Empty`, and one-row empty tuple.                                                                        |
| Relational             | `Project`, `Filter`, `SubqueryAlias`, `Union`, `Interleave`, `Distinct`, `Sample`, `Tail`, `Generate`, `Unnest`, `SchemaPivot`, `MapPartitions`, `AsynchronousFunction`.                                                  |
| Join                   | `Join` (inner, outer, semi, anti, mark, cross) with ordered key pairs, comparison modes, optional residual, null-aware flag, and strategy (`Hash`, `SortMerge`, `NestedLoop`, `PiecewiseMerge`, `Cross`).                 |
| Grouping               | `Aggregate` with grouping sets, grouping ID, calls, state/result schemas, modes (`Single`, `SinglePartitioned`, `Partial`, `PartialReduce`, `Final`, `FinalPartitioned`), and strategies (`Hash`, `Ordered`).             |
| Window and order       | `Window` (bounded or general), `PartitionedTopK` (rank kind, tie policy, optional rank column), `Sort` (`Global`/`WithinPartitions`, `Full`/`Partial`), `SortPreservingMerge`, `Limit` (skip, fetch, local/global scope). |
| Binding                | `WithCommonTableExpressions`, `CommonTableExpressionReference`, `LateralJoin`, `ScalarSubqueryEvaluation`, `ScalarResult`. Reserve `RecursiveRelation` and `WorkTableReference` for future fixpoint support.              |
| Exchanges              | `ExchangeWrite`, `ExchangeRead`, and fragment leaf `Input(FragmentInputId)`.                                                                                                                                              |
| Partition and metadata | `Repartition` (explicit vs. optimizer origin), `Coalesce`, `CoalescePartitions`, `KeyDistribution`, `Buffer`, `MonotonicId`, `SparkPartitionId`, `SeededRandom`, file metadata production.                                |
| Control and effects    | `OutputRequirement`, `WriterInput`, `IdentityGenerate`, `CheckConstraints`, `MergeCardinalityCheck`, `Barrier` (ordered preconditions, skip-on-empty), typed format extensions.                                           |
| Streaming              | Source wrapper, batch adapter, flow projection/filter/limit, collector, and supported sinks. Watermark and incremental state contracts are reserved separately.                                                           |

### Operator-Owned Decisions: Join, Aggregate, Sort, and Filter

```rust
pub struct Join {
    pub left: RelationId,
    pub right: RelationId,
    pub kind: JoinKind,
    pub condition: Resolvable<JoinPredicate, JoinSyntax>,
    pub strategy: Resolvable<JoinStrategy>,
}

pub enum JoinStrategy {
    Hash(HashJoin),
    SortMerge { ordering: Vec<SortOptions> },
    NestedLoop { build_side: BuildSide },
    PiecewiseMerge { inequality: ExpressionId },
    Cross,
}

pub struct Aggregate {
    pub input: RelationId,
    pub grouping: Vec<GroupingItem>,
    pub calls: Vec<ExpressionId>,
    pub mode: AggregateMode,
    pub strategy: Resolvable<AggregateStrategy>,
    pub state_layout: Resolvable<AggregateStateLayout>,
}

pub struct Sort {
    pub input: RelationId,
    pub ordering: Vec<SortOrder>,
    pub scope: SortScope,
    pub strategy: Resolvable<SortStrategy>,
}

pub struct Filter {
    pub input: RelationId,
    pub predicate: ExpressionId,
}
```

- **Join lifecycle.** Validate [join syntax](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-plan/src/resolver/query/join.rs) (keeping `JoinDataType` struct flags and resolving `ON` against both sides even for semi joins) into `JoinPredicate { keys, residual, null_aware }`. Extract keys only when operands belong to their respective sides and evaluation can safely move. Express user-visible coalesced `USING` keys, struct wrapping, and restored post-swap order via `Project` above the join (or an equivalent fused mapping). Null awareness is a join-level flag distinct from per-key null-safe equality. `PiecewiseMerge.inequality` references an existing condition expression without duplicating evaluation.
- **Invalidation on rewrite.** If a rewrite removes the last equality key, swaps join inputs, alters a state-producing aggregate call, or shortens a sort prefix, it must either reestablish a legal strategy/layout or reset it to `Pending(())` and omit `ImplementationsSelected` from its contract.
- **Aggregate, sort, and filter.** Decomposing an aggregate creates partial and final `Aggregate` nodes with derived `state_layout`. `Sort` keeps user intent (`Global` vs. `WithinPartitions`) separately from `SortStrategy` (`Full` or `Partial { prefix_length }`), with local sort plus `SortPreservingMerge` modeled as two nodes. `Filter` has no strategy slot. Selection only validates that the filter kernel supports the predicate and schema.

### Statement Roots

`PlanRoot::Relation(RelationId)` produces query rows. `PlanRoot::Command(CommandId)` models every group in [`CommandNode`](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-common/src/spec/plan.rs) with its own result schema, typed arguments, relation inputs, nested statement edges, and effect contract (so commands can never be eliminated as pure projections):

| Command Group             | Coverage                                                                                                                                                              |
| ------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Inspection and session    | `ShowString` (vertical/HTML), `Explain` (relation or command root), describe query, `SET`/`RESET`, namespace selection, function registration/refresh                 |
| Catalog                   | Get, list, show, exists, describe, create, alter, drop, truncate, comment, analyze for catalogs, databases, tables, views, functions, columns, partitions             |
| Views and cache           | Persistent, temporary, and global temporary views, cache/uncache, clear, refresh, recover partitions, remote checkpoint, storage metadata                             |
| Writes                    | `Write`, `WriteTo`, `WriteStream`, insert, overwrite directory, load data, CTAS (preserving layered options, assignment policy, partitioning, bucketing, sort, modes) |
| Row-level and maintenance | Update, delete, merge (ordered matched/unmatched clauses, schema evolution), clone, convert, and format-owned procedures                                              |

`WithRelations` scopes both root kinds. Representing a syntax variant does not enable execution. Unsupported variants preserve their baseline diagnostics.

## 5. Analysis and External Work

### A Resumable Compiler

`sail-plan-service` captures effective session settings once per statement (after any preceding `SET`/`RESET`), opens a backend `ResourceRegistry`, and passes a frozen `StatementContext` into `PlanGraph`. `StatementContext` holds the statement ID, registry versions, `SemanticOptions` (covering [PlanConfig](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-plan/src/config.rs), time zone, locale, ANSI/legacy flags, identifier/collation policy, user, statement time, namespace), and `PlanningOptions` (batch/partition sizes, join/search limits, shared CTEs, memory, spill, writer, transport, deployment capabilities). Sensitive values are redacted in the service and credentials stay in backend bindings.

### Typed Computations

A **rule** transforms one graph synchronously. A **computation** can coordinate several rules, retain an earlier input, and suspend for external answers. A **schedule** is a computation assembled by the engine for a particular public operation. The same execution loop drives every schedule. The analyzer and optimizer supply domain logic, and the schedule decides when to invoke it.

```rust
// sail-plan-engine/src/computation/mod.rs
enum Progress<O, W> {
    Complete(O),
    Await(W),
}

trait Computation<I> {
    type Output;
    type Waiting;

    fn start(
        &self,
        input: I,
        runtime: &mut Runtime,
    ) -> PlanResult<Progress<Self::Output, Self::Waiting>>;

    fn resume(
        &self,
        waiting: Self::Waiting,
        replies: &ReplyBatch,
        runtime: &mut Runtime,
    ) -> PlanResult<Progress<Self::Output, Self::Waiting>>;
}

enum Either<L, R> {
    Left(L),
    Right(R),
}

enum Control<S, O> {
    Continue(S),
    Break(O),
}
```

The computation describes the algorithm. Its `Waiting` value owns everything specific to one suspended invocation. Both methods run synchronously until completion, suspension, or a diagnostic. A resumed computation may suspend again. Only owned data survives the call, including any answers needed in a later round.

#### Composing Schedules

Write `A: I → M` for `A: Computation<I, Output = M>` and `WA` for its waiting type. The combinators below implement the same trait as their children.

| Computation      | Input → Output                                | Waiting state                | Behavior                                                                                              |
| ---------------- | --------------------------------------------- | ---------------------------- | ----------------------------------------------------------------------------------------------------- |
| `Pure<T>`        | `I → O`                                       | Uninhabited `Never`          | Run a synchronous transform once.                                                                     |
| External lookup  | `I → O`                                       | Saved input and request slot | Queue a request, then check and interpret its answer.                                                 |
| `Then<A, B>`     | `I → O` for `A: I → M`, `B: M → O`            | `Either<WA, WB>`             | Start `B` as soon as `A` completes, including on resume.                                              |
| `Branch<A, B>`   | `Either<I, J> → O` for `A: I → O`, `B: J → O` | `Either<WA, WB>`             | A preceding decision selects one arm. Resume only that arm.                                           |
| `WithContext<A>` | `(T, I) → (T, M)`                             | `(T, WA)`                    | Carry an owned value past a child that has no access to it.                                           |
| `Traverse<A>`    | `Vec<I> → Vec<M>`                             | `Vec<Progress<M, WA>>`       | Advance independent children in input order. Save completed outputs and resume only waiting children. |
| `Loop<A>`        | `S → O` for `A: S → Control<S, O>`            | `LoopWaiting<WA>`            | Feed `Continue(s)` back into the body and return on `Break(o)`.                                       |

`Then` and `Branch` both remember one active child. When the left child completes, `Then` starts the right child and `Branch` returns the left result directly. In either case, a child that suspends again remains active.

For example, a metadata lookup can return `Left(exact_answer)` or `Right(scan_input)`. The following schedule imports the shortcut or prepares a scan. Both arms produce the same output type and either can suspend. A decline is an ordinary value. Authorization failures and invalid response envelopes propagate as diagnostics.

```rust
let prepare_read = Then(
    inspect_metadata,
    Branch(import_shortcut, prepare_scan),
);
let prepare_reads = Then(
    collect_read_inputs,
    Then(WithContext(Traverse(prepare_read)), import_reads),
);
```

Here `collect_read_inputs` returns a plan and a vector of independent inputs. `WithContext` holds the plan while `Traverse` prepares the reads. Only `import_reads` receives the plan together with the ordered descriptions.

The schedule determines the shape of its continuation at compile time. Use explicit worklists for runtime nesting (views, subqueries, scopes) and `Traverse` for independent items. For a pair of different child types, `Both<A, B>` retains a pair of `Progress` values and returns both outputs. Children return descriptions or owned fragments for deterministic import by the parent. Only one operation owns the graph under construction at a time.

#### Bounded Iteration

The loop checks its own iteration limit and the statement budget on every entry to the body.

```rust
struct Loop<A> {
    body: A,
    max_iterations: usize,
}

struct LoopWaiting<W> {
    remaining: usize,
    child: W,
}
```

`Loop::start` initializes `remaining` once. The first iteration and every `Continue`, including one returned by `body.resume`, use the same entry path. Before calling `body.start`, subtract one from `remaining` with an underflow check and deduct one work unit from the shared statement budget. If either charge fails, return `ResourceLimit` without entering the body. A zero limit therefore rejects the first entry. Use an iterative Rust loop for synchronous retries.

On `Await`, save the remaining allowance alongside the child. Resuming that child continues the current iteration without charging another entry or resetting either counter. The local limit bounds entries only. Requests, imports, and other work still pay their own costs. Optional search can return `Break` with a valid candidate before requesting another iteration.

#### Runtime and Suspension

```rust
struct Runtime {
    statement: StatementId,
    next_request: u64,
    next_scope: u64,
    budget: Budget,
    batch: Vec<Request>,
    retired_scopes: Vec<ScopeId>,
}

struct Execution<I, C: Computation<I>> {
    computation: C,
    waiting: C::Waiting,
    runtime: Runtime,
    pending: Vec<PendingRequest>,
}
```

A leaf calls `runtime.request(...)` to charge the budget, allocate a fresh statement-wide request ID, append to the current batch, and receive a checked `RequestSlot`. It returns `Await` with that slot and the local inputs needed to validate the answer. Parent computations compose waiting values without copying requests or renumbering slots.

At the root, move the batch out of `Runtime` and retain its ordered expectations in `Execution`. Reject a root suspension with an empty batch and a successful completion with outstanding requests. Only the runtime constructs a `ReplyBatch`, after checking every envelope against the pending batch. Its contents stay immutable while new requests accumulate in a fresh batch.

```rust
// Private fields in the runtime module. No Clone or Copy on RequestSlot.
pub(crate) struct RequestSlot {
    index: usize,
    id: RequestId,
}

pub(crate) struct ReplyBatch(Vec<Response>);

impl ReplyBatch {
    pub(crate) fn take(&self, slot: RequestSlot) -> PlanResult<&Response> {
        match self.0.get(slot.index) {
            Some(reply) if reply.id == slot.id => Ok(reply),
            _ => Err(Diagnostic::InvalidResponse),
        }
    }
}
```

Only `runtime.request` issues slots. A leaf receives no indexing or iteration API and must surrender its slot to borrow the answer. A request ID includes the statement identity and a checked sequence number that never repeats across rounds or retries. This catches an old slot even when its index is valid again. A leaf that suspends again must obtain fresh slots. A canonical content key can share external work across requests, but each waiter still receives an answer under its own ID.

Keep large saved values such as the analyzed checkpoint behind indirection at the point where they enter a waiting state. A `Vec` already stores its elements out of line. A nested enum still needs space for its largest arm. Measure the concrete waiting types and stack use across start and resume, including intermediate values created before boxing the public continuation.

### Driving External Work

`sail-plan-engine` exposes a pure synchronous state machine. Public entry points select fixed root computations. The opaque `Continuation` wraps their concrete `Execution` values and is single-use, non-`Clone`, and non-serializable.

```rust
pub enum Step {
    Complete(Output),
    Await {
        continuation: Continuation,
        requests: Vec<Request>,
        retired_scopes: Vec<ScopeId>,
    },
    Failed(Diagnostic),
}

pub fn start(operation: Operation, input: PlanGraph) -> Step;
pub fn resume(state: Continuation, responses: Vec<Response>) -> Step;
```

The async driver in `sail-plan-service` owns the statement guard. It can run independent requests concurrently with a bound on in-flight work. It restores request order before resuming the engine.

```rust
let mut step = engine::start(operation, input);
loop {
    match step {
        Step::Await { continuation, requests, retired_scopes } => {
            statement.release_scopes(retired_scopes).await?;
            let replies = statement.fulfill(requests).await?;
            step = engine::resume(continuation, replies);
        }
        Step::Complete(output) => return statement.finish(output).await,
        Step::Failed(error) => return Err(error),
    }
}
```

The schedule allocates a fresh resource scope for each speculative attempt, passes its ID to the working computation, and retires it on rejection. Each request carries its scope ID. Shared acquisitions remain live while referenced by another scope, and observed snapshot pins survive all retries.

- **Await.** Release retired scopes before issuing the next batch.
- **Complete.** `statement.finish` sweeps **all** provisional scopes, including any retired since the last suspension. For execution, transfer only bindings reachable from the accepted `DispatchPlan` into its statement lease. For `Analyze`, ordinary `EXPLAIN`, `InputFiles`, and other results without an execution manifest, materialize the portable output and release every provisional lease. This covers a rejection followed immediately by completion without another `Await`.
- **Failure or cancellation.** The statement guard releases outstanding acquisitions even if the driver drops the continuation or fails during fulfillment or handoff.

### Collecting and Importing Answers

Each layer retains only the state it needs across a suspension.

| Owner                      | State and Lifetime                                                                                                                |
| -------------------------- | --------------------------------------------------------------------------------------------------------------------------------- |
| Engine `Continuation`      | Owned graph, saved inputs, pending requests, waiting sites, scope, and budget until `resume`                                      |
| `sail-plan-service`        | In-flight lookups and transient positive/negative caches (invalidated when inputs change)                                         |
| Optimizer `search`         | Candidate plans and rejected proposals for one snapshot (discarded when input changes)                                            |
| Backend `ResourceRegistry` | Live providers, executable functions, snapshot pins, and access leases for the statement                                          |
| `PlanGraph`                | Frozen shared descriptions in `PlanResources`, operator decisions, and expression fields needed to interpret the current snapshot |

Requests cover six immutable, canonical groups: **names and metadata** (catalog, database, function, format, view origin, checkpoint), **SQL and types** (stored SQL parsing, schema/lake metadata inference), **functions** (external declarations, collation metadata, Python UDTF analysis), **auxiliary read-only evaluation** (pivot values, crosstab, temporal args under inherited pins), **preparation** (metadata rewrites, scans, writers, procedures, row-level ops), and **search** (bounded region + prepaid work allowance).

1. **Suspend.** Run ready worklist items in dependency order and emit a nonempty `Request` batch. (A blocked worklist with no requests is a dependency error.)
2. **Collect.** The service parallelizes independent requests, deduplicates shareable reads by canonical content key (never arena indices), coordinates [snapshot acquisition](#snapshot-acquisition), stages live objects under temporary leases, and returns portable responses.
3. **Validate.** Match the count and every envelope (statement, scope generation, request ID and kind) against the pending batch. Reject missing, duplicate, reordered, stale, or unsolicited replies. Each leaf checks arguments, schema, version, snapshot, and capabilities against saved inputs, including on cache hits. Select diagnostics in schedule order.
4. **Import.** Intern validated definitions into `PlanResources`, rebuild waiting sites and parents, and either suspend again or compact and publish the result through the scheduled rule. Changing a dependency invalidates the affected decision. For example, a different projection can require new scan preparation under the same snapshot pin.
5. **Finish or unwind.** Keep needed leases on success and release all provisional acquisitions on rejection, failure, or cancellation (including successful siblings in a failed batch).

**Termination.** One shared, non-replenishing budget meters all work items, imports, restarts, requests, nested compilations, and rule rounds. The engine deducts prepaid allowances before suspending for auxiliary queries or search so nested work cannot mint fresh budget. A view expansion stack detects cycles while permitting sibling references. Budget exhaustion returns `ResourceLimit` on mandatory work or retains the last valid plan on optional search.

### Front Ends and Scopes

[SQL analysis](https://github.com/lakehq/sail/tree/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-sql-analyzer/src), [Connect conversion](https://github.com/lakehq/sail/tree/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-spark-connect/src/proto), and Flight SQL construct `PlanGraph` directly. Embedded SQL/DDL/expression strings are parsed at the boundary, `SET TIME ZONE LOCAL` stays symbolic until service resolution, and `Project(None)` decodes over the one-row empty tuple.

Analysis runs on a worklist so expanded views, table arguments, and parameters can re-enter resolution before publication:

1. **Bind parameters and relations.** Bind positional/named parameters, `IDENTIFIER`, temporal options, `table_changes`, limits, samples, CTEs in declaration order, named windows, aliases, catalog/format/checkpoint/table-function sources, and `WithRelations` (scoped last-entry semantics, captured inside created views).
2. **Resolve attributes.** Follow [attribute resolution](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-plan/src/resolver/expression/attribute.rs) precedence: lambda parameters (unless explicit `plan_id`), `HAVING` aliases, verified DataFrame roots, most-qualified local match, left-to-right lateral aliases, grouping aliases, hidden fields, literal functions, recoverable missing inputs, and outer scopes. Distinguish missing roots from invalid nested struct paths (a nearer struct with a bad path shadows an older one).
3. **Recover missing inputs.** Track candidate descendant bindings, discard tentative bindings atomically on policy failure, respect view/aggregation boundaries, restore needed columns through projections, and trim them afterward while keeping wildcards, regex, and ordinals on the original local schema.
4. **Elaborate expressions.** Resolve overloads, named arguments, date parts, higher-order lambdas, `COUNT(DISTINCT *)`, parameterless count policy, table arguments, UDFs, cast naming, single-evaluation volatile lateral aliases, separate assignment vs. comparison coercions, and collation strength (`implicit`/`explicit`/`indeterminate`, rejecting unresolved conflicts).
5. **Elaborate relations.** Resolve `GROUP BY ALL`, ordinals, grouping sets, `HAVING`, `ORDER BY ALL`, hidden sort aggregates, `USING`/`NATURAL` hidden keys and coalescing, Cartesian/Python-UDF join checks, positional/recursive-by-name union alignment, and multiplicity-preserving `INTERSECT ALL`/`EXCEPT ALL`.
6. **Lift computations at evaluation sites.** Match [projection lifting](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-plan/src/resolver/query/project.rs) and [filter lifting](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-plan/src/resolver/query/filter.rs): lift aggregate inputs, materialize partition/monotonic/seeded calls before generator expansion, materialize file metadata before window shuffles, deduplicate compatible windows, lift seeded filter conjuncts in evaluation order, and preserve correlated/predicate-subquery order.
7. **Finish analysis.** Apply function rewrites, resolve lambdas and grouping functions, normalize subquery aliases, apply remaining operator coercions and session timestamp conversions, extract scalar iterator UDFs, validate `input_file_*` (rejecting raw calls in join conditions or ambiguous multi-source expressions), propagate CTE/output types, trim hidden fields, and validate command assignments.

DataFrame operations (`ToDf`, `ToSchema`, `WithColumns`, drop/rename, hints, repartition, deduplication, sample, pivot/unpivot, lateral view, NA ops, summary/describe/crosstab/stats, grouped maps, cogroup) lower through the same steps. Unimplemented paths (such as recursive CTE evaluation, cached local lookup, `CollectMetrics`, `Parse`, `WithWatermark`, `ApplyInPandasWithState`) preserve diagnostics from [query](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-plan/src/resolver/query/mod.rs) and [command](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-plan/src/resolver/command/mod.rs) dispatch.

### Function Resolution and Contracts

Sail resolves SQL and Connect invocations into the plan language. A **function primitive** is a computation that may survive analysis as a call. Its contract defines the meaning of that call independently of the physical kernel selected to execute it.

| Registry                                            | Lookup                              | Responsibility                                                                            |
| --------------------------------------------------- | ----------------------------------- | ----------------------------------------------------------------------------------------- |
| `FunctionResolverRegistry` in `sail-plan-analyzer`  | Surface name and invocation context | Bind named arguments and defaults, select overloads, and construct Sail expressions.      |
| `FunctionPrimitiveRegistry` in `sail-plan-function` | Exact `FunctionPrimitiveKey`        | Resolve primitive contracts and provide compatible [kernel factories](#function-kernels). |

The namespaces are independent. Resolve user names under the session and catalog precedence rules. Register each built-in name explicitly as a direct mapping or a custom resolver. Internal primitives need no surface name. Resolvers and optimizer rules introduce primitive calls by key, bypassing name lookup. For example, registering a UDF named `coalesce` cannot redirect the built-in expansion of `nvl`.

| Surface invocation            | Result of elaboration                                                                                    |
| ----------------------------- | -------------------------------------------------------------------------------------------------------- |
| `length(x)`, `char_length(x)` | The same length primitive, with a Spark-compatible conversion if required.                               |
| `nvl(a, b)`                   | A call to the coalesce primitive with exactly two arguments.                                             |
| `nvl2(x, a, b)`               | `CASE WHEN x IS NOT NULL THEN a ELSE b END`. The ordinary expression rules derive its field and effects. |

An expansion may introduce several calls. It must preserve evaluation order, multiplicity, and errors. Retain a primitive when expansion would duplicate a volatile argument or evaluate an unused branch. The analyzer owns scopes and recursive argument resolution. Higher-order contracts can first supply lambda parameter fields, then finish resolution once the analyzer has typed the bodies. Other families supply their own facts, such as aggregate state and merge requirements, window frame restrictions, or a table output schema.

#### Atomic Primitive Calls

Register each primitive once. The concrete registry may use `HashMap` and `Arc<dyn ScalarFunctionPrimitive>`. Expose a synchronous, opaque `FunctionContracts` interface in `sail-plan-core` and a `FunctionKernels` interface in `sail-plan-backend`. `sail-session` supplies the contract view to planning and validation and the factory view to execution. Only portable Sail values cross the planning interface.

```rust
// sail-plan-function
pub trait ScalarFunctionPrimitive: Send + Sync {
    fn resolve(
        &self,
        definition: &FunctionDefinition,
        context: &FunctionContext,
        arguments: &[ArgumentFacts],
    ) -> PlanResult<ScalarFunctionResolution>;

    fn create_kernel(
        &self,
        definition: &FunctionDefinition,
        context: &ScalarKernelContext,
    ) -> BackendResult<ScalarKernel>;
}

// sail-plan-core
pub struct ScalarFunctionResolution {
    pub coercions: Vec<ArgumentCoercion>,
    pub result: Field,
    pub properties: FunctionProperties,
}
```

A single `resolve` checks arity and supported inputs, chooses coercions, and derives the complete result field and properties **after coercion**. Common cases can use declarative helpers. Complex cases can compute nested nullability, collation, or metadata directly. Keep inputs narrow. Each `ArgumentFacts` contains a complete field and an optional known `TypedValue` (including a known null). Pass only relevant semantic options and any additional facts required by the family. Built-in typing needs no service request or DataFusion callback.

Use one checked constructor for analysis and rewrites. Validate the decision for each argument, build explicit conversions, and publish the resolved call, field, and properties together. On failure publish none of them. Discard the transient resolution after construction.

For example, `coalesce(nullable_int, 0L)` widens the first argument to `BIGINT`, returns a non-nullable `BIGINT`, and evaluates arguments from left to right until the first non-null value. Keep demand, strictness, volatility, possible errors, and partition or order dependence distinct. Immutability alone never licenses folding a failing argument in a dead branch.

#### Catalog and Inline Functions

Pin a named UDF declaration and its payload through the catalog service. Decode an inline Python declaration directly from Connect. Both paths intern a portable `FunctionDefinition` in `PlanResources` and use the same checked constructor. Registering or replacing a UDF changes the session or catalog namespace only. Running statements retain their pinned definitions.

For example, two Python scalar UDFs have distinct `FunctionKey` values but may share one `FunctionPrimitiveKey`. Definition options carry the Python version, evaluation mode, declared output type, determinism, and a reference to the serialized command. Two calls to the same UDF can share that command while passing different input fields and keyword names. Preserve unknown effects conservatively. A native UDF needs a Sail contract and an available kernel factory before it can be invoked.

### Views, Equality, and Reuse

- **Views.** Persistent SQL views store SQL text plus captured resolution context. Temporary views store a validated, non-executable `StoredView` graph template with closed symbols, durable local data/UDF refs, provider origins, captured bindings, and explicit refresh slots—never live handles, credentials, or mutable state. On use, live catalog/lake scans refresh under the current statement pins and enforce [view compatibility checks](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-plan/src/resolver/query/temp_view.rs) (allowing new top-level fields, validating unused captured fields, restoring exact names/metadata, keeping explicit time travel distinct from live reads, and renewing CTE/subquery sites).
- **Three equivalence relations.**
  - `same_semantics` and `semantic_hash`: compare canonical analyzed graphs after deterministic binder renaming (ignoring diagnostic spans, generated aliases, and execution strategies, while encoding decoded names, values, types, resource keys, snapshots, and semantic options). Always verify full key equality after a hash hit.
  - `can_share`: stricter than `same_semantics`. Additionally checks repeatability, free bindings, snapshots, evaluation sites, error demand, field metadata, and exact observable values (preserving signed-zero and NaN bits, following [scalar subquery keys](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-plan/src/scalar_subquery_key.rs)).
  - **Refinement**: relates distinct graphs by allowed observable behavior, justifying rewrites whose canonical forms differ.

## 6. Logical Optimization and Preparation

### Ordered Rule Groups

After analysis, run mandatory `LowerSubqueries` once (including on every CTE restart), then run skippable logical rules in `FixedPoint::new(round, maximum_iterations)`. This preserves rule ordering across [the logical optimizer](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-logical-optimizer/src/lib.rs), [session overrides](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-session/src/optimizer.rs), and DataFusion defaults:

| Order                   | Rules and Constraints                                                                                                                                                                                                                                              |
| ----------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| 1. Normalize            | `DecorrelateLateralProjection` before general lateral decorrelation. Then `RewriteSetComparison`, `OptimizeUnions`, `UnionsToFilter`, Sail `SimplifyExpressions`, `SimplifyDeduplicate` (`ReplaceDistinctWithAggregate`), `EliminateJoin`, and limit cast folding. |
| 2. Predicate subqueries | `PullUpCorrelatedFiltersAbovePartitionSensitiveNodes`, `EliminateSorts`, `RemoveExistsLimit`, `DecorrelateLimit`, `RestorePredicateSubqueryCastKeys`, `DecorrelatePredicateSubquery`.                                                                              |
| 3. Scalar and lateral   | `NormalizeScalarSubqueryDomain`, grouped scalar handling, `NormalizeScalarSubqueryKeys` (including floats), `ScalarSubqueryToJoin`, `DecorrelateLateralJoin`.                                                                                                      |
| 4. Relational           | `ExtractEquijoinPredicate`, `EliminateDuplicatedExpr`, `EliminateFilter`, `EliminateCrossJoin`, `EliminateLimit`, `PropagateEmptyRelation`, `FilterNullJoinKeys`, `EliminateOuterJoin`.                                                                            |
| 5. Pushdown             | Second `EliminateSorts` immediately before Sail `PushDownLimit`, then `PushDownFilter` (protecting file metadata, offsets, and order-sensitive semi/anti/aggregate uses).                                                                                          |
| 6. Reduce work          | `EliminateAggregateDistinct`, `SingleDistinctToGroupBy`, `EliminateGroupByConstant`, `CommonSubexprEliminate`, `ExtractLeafExpressions`, `OptimizeProjections`, `PruneSeededRandomColumns` (`PushDownLeafProjections` stays disabled).                             |
| 7. Finalize             | `RewriteBinaryGrouping`, refresh lambda fields after simplification, recheck schema, effects, and demands.                                                                                                                                                         |

- **Mandatory lowering.** `LowerSubqueries` requires and ensures `Desugared`, `ColumnsResolved`, `FunctionsResolved`, and `WellTyped`, and ensures `Decorrelated`. It has no `Skippable` implementation, so even when `maximum_iterations = 0`, all subqueries (including nested CTE and command inputs) are lowered via a worklist and uncorrelated scalars become `ScalarResult` reads dominated by `ScalarSubqueryEvaluation`. Each optional optimization round must carry `Decorrelated` so both zero-iteration and executed paths preserve it.
- **Scalar and predicate semantics.** Correlated scalar projections preserve [cardinality checks](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-plan/src/resolver/expression/subquery.rs) (missing match -> typed null, multiple matches -> error only for demanded keys, empty global aggregates like `COUNT(*)` -> defined default, hidden sort keys carried through `LIMIT 1`/offsets). `IN`/`NOT IN` preserve 3-valued truth (`true`/`false`/`unknown`) so a filter-only null-aware anti join never replaces a projected mark.

### Composition, Loops, and Branches

Within one synchronous transformation, `Plan::apply` accepts individual rules and rule groups built with three structural combinators.

```rust
// sail-plan-core/src/rule/combinator/
pub struct Then<A, B> { first: A, second: B }
pub struct Optional<R> { rule: R, enabled: bool }
pub struct FixedPoint<R> { rule: R, maximum_iterations: usize }

impl<A, B, C> Applicable<C> for Then<A, B>
where A: Applicable<C>, B: Applicable<After<A, C>> {}

impl<A: Rule, B: Rule, C, K: Constraint> Provides<C, K> for Then<A, B>
where After<B, After<A, C>>: Satisfies<K> {}

struct Assume<K: Constraint>(PhantomData<K>);
impl<K: Constraint> Satisfies<K> for Assume<K> {}

impl<A: Rule, B: Rule, K: Constraint> Carries<K> for Then<A, B>
where After<B, After<A, Assume<K>>>: Satisfies<K> {}

impl<R: Skippable + Applicable<C>, C> Applicable<C> for Optional<R> {}
impl<R: Skippable + Applicable<C> + Applicable<After<R, C>>, C> Applicable<C> for FixedPoint<R> {}

impl<R: Skippable + Carries<K>, C: Satisfies<K>, K: Constraint> Provides<C, K> for Optional<R> {}
impl<R: Skippable + Carries<K>, C: Satisfies<K>, K: Constraint> Provides<C, K> for FixedPoint<R> {}
```

- **Sequential transfer (`Then`).** Evaluates each rule at its own boundary so `second` can rely on facts established by `first`. Private `Assume<K>` computes `Carries<K>` hypothetically (handling sequences where `first` drops `K` and `second` restores it) without ever admitting a plan.
- **Unchanged paths (`Optional` and `FixedPoint`).** Both require `R: Skippable` (a reviewed semantic permission that identity is a valid refinement, excluding mandatory rules like `TypeCoercion` and `LowerSubqueries`). Both wrappers expose a key `K` only when both the unchanged and executed paths guarantee it: `Known(C, K) ∧ Carries(R, K)`. `FixedPoint` checks applicability both at entry (`C`) and on reentry (`After<R, C>`). Under the closed evidence algebra in [Section 8](#structural-evidence-laws), all subsequent iterations expose the same keys as the first.
- **Early termination and budgets.** `FixedPoint` stops early when `stability_key(&graph)` (a bounded canonical representation retaining effects and sites, verified by exact equality after any hash match) is unchanged. Exhausting `maximum_iterations` returns the last valid graph without claiming convergence.
- **Compile-time discipline.** Because each `Plan::apply` adds one zero-sized `After` layer and `Then` nests rule types, keep generic orchestration over `C` thin, specialize combinator control flow only on the rule type, and keep rule logic inside non-generic methods.

```rust
// Example schedule in sail-plan-engine/src/schedule/logical.rs
fn optimized_schema<C>(
    plan: Plan<C>,
    remove_projections: bool,
    maximum_iterations: usize,
) -> PlanResult<OutputSchema>
where
    C: Satisfies<ColumnsResolved> + Satisfies<FunctionsResolved> + Satisfies<Desugared>,
{
    let plan = plan.apply(&TypeCoercion)?;
    let round = SimplifyPredicates
        .then(Optional::new(EliminateRedundantProjections, remove_projections))
        .then(SimplifyPredicates);
    let plan = plan.apply(&FixedPoint::new(round, maximum_iterations))?;
    Ok(schema(&plan))
}
```

#### From Rules to Schedules

The private schedule module lifts a rule with `Pure(Apply(rule))`. For `R: Applicable<C>`, the adapter accepts `Plan<C>`, calls `plan.apply(&rule)` once, and returns `Plan<After<R, C>>`. Parameterizing `Computation<I>` by the input lets the same adapter work for every admissible `C`. Only the schedule can construct it. Reserve a bounded allowance before entering a synchronous group and cap its rounds accordingly. A cache hit, a completed worklist, or a validated response alone establishes no graph evidence.

Use `rule::Then` inside a synchronous group and `computation::Then` across operations that can suspend. Keep the types of intermediate results precise. For example, a lookup can return a validated description, which the schedule pairs with a saved plan to construct an import rule. Neither the service nor the generic runtime can attach evidence.

For a common successor of two plan-producing arms, weaken each result to the facts guaranteed by both. The private adapters consume the plan and retain its graph unchanged.

```rust
struct Intersection<A, B>(PhantomData<fn() -> (A, B)>);

impl<A, B, K: Constraint> Satisfies<K> for Intersection<A, B>
where
    A: Satisfies<K>,
    B: Satisfies<K>,
{
}
```

The two conversions into this intersection are `Plan<A> → Plan<Intersection<A, B>>` and `Plan<B> → Plan<Intersection<A, B>>`. If only one arm binds columns, bind them after convergence or finish the consumer separately in each arm. A common output type also requires both arms to refine the same input semantics. For a no-op path, justify skipping the transformation just as for `Optional`.

**Bounding evidence depth.** If profiling a long schedule shows excessive trait solving or extraction cost, summarize evidence at a few stable boundaries such as the analyzed checkpoint and the prepared candidate. A type alias still expands to the full `After` and `Intersection` chain. Instead, generate a private marker and a graph-preserving conversion from one list of retained keys. For every `Satisfies<K>` implementation on the marker, require `C: Satisfies<K>` at the conversion from `Plan<C>`. Omitted facts are forgotten. A stage name alone supplies no evidence.

### Shared CTE Feedback

The [CTE coordinator](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-plan/src/shared_cte.rs) can reconsider sharing during logical optimization and again after [physical planning](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-session/src/planner.rs). Express both decisions through one `Loop`. A restart is a new input to the same body. The generic runtime has no CTE state or restart instruction.

```rust
struct CteState<C> {
    analyzed: Box<Plan<C>>,
    excluded: BTreeSet<SiteId>,
    narrowed: BTreeSet<(CommonTableExpressionId, FieldPosition)>,
}

enum Feedback<P> {
    Inline(Vec<SiteId>),
    InlineAllOptional,
    Narrow(Vec<(CommonTableExpressionId, FieldPosition)>),
    Accept(Plan<P>),
}
```

The body has type `CteState<C> → Control<CteState<C>, Plan<P>>`. Here `C` and `P` stand for concrete evidence types at the checkpoint and the accepted physical candidate. The schedule has the following shape, using computation combinators.

```rust
let candidate = Then(
    optimize_readers_and_bodies,
    Branch(return_logical_feedback, prepare_and_plan_physical),
);
let attempts = Loop {
    body: Then(begin_attempt, Then(WithContext(candidate), decide)),
    max_iterations: attempt_limit,
};
let plan_execution = Then(attempts, Then(try_restriction_once, finalize));
let compile = Then(analyze, Then(checkpoint, Then(plan_execution, dispatch)));
```

1. **Begin.** Analyze definitions once in dependency order with a fresh binding map per reader. Save the analyzed plan. For each attempt, keep the checkpoint, decisions, and fresh resource scope in the context. Fork an owned working graph, apply exclusions and internal refinements through checked rules, and run mandatory `LowerSubqueries` even with zero optional rounds.
2. **Collect reader demand.** Move eligible deterministic projections to readers and keep volatile computations in the body. Optimize readers like scans, recording projections, pushed filters, residuals, and limits. Group compatible deterministic readers by equal row demand and union their required columns, including hidden operands. Inline isolated or incompatible optional sites via feedback. Evaluate must-share bodies once, retaining per-reader residuals and limits. A combined filter must cover the union of demands and preserve evaluation effects.
3. **Choose an arm.** If reader analysis requests inlining or discovers a stronger internal field guarantee, return logical feedback immediately. Validate narrowing against the definition independently of reader-specific filters. Preserve the public analyzed schema. Otherwise prepare sources and plan bodies before readers. Inspect memory, spill, retention, and repeated nested-loop builds across the candidate and its bodies. Return exclusions for declined optional sharing or accept the candidate. Neither arm may duplicate mandatory evaluations.
4. **Decide.** On `Inline`, `InlineAllOptional`, or `Narrow`, require at least one new exclusion or justified refinement of the checkpoint. Retire the attempt scope, discard candidate evidence and pending decisions, and return `Continue(updated_state)`. Reject repeated feedback that makes no progress. On `Accept`, return `Break(plan)`. The statement budget, request ID allocator, and observed pins survive every iteration.
5. **Restrict once and finalize.** Retain the accepted candidate while trying one optional restriction round. Require safe early dimension-key restrictions from every reader, union the keys, keep the original joins, and skip must-share bodies. Recheck reader mappings and partition properties. On a permitted decline, restore the saved candidate and release speculative acquisitions. Run final requirement repair, exchange checks, and column binding on the selected path.

#### Recovering from Speculative Sharing

An [empty CTE can make optimization fail until its references are inlined](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/python/pysail/tests/_dev/spark/dataframe/test_shared_cte.py#L461). The schedule adapter `optimize_readers_and_bodies` handles this at the synchronous call that optimizes the query or a shared body. Both calls distinguish an unsupported speculative representation from a fatal diagnostic using a typed optimizer result. Never classify errors by message text.

- When an optional sharing choice caused the failure, the adapter returns `Ok(Progress::Complete(Either::Left(Feedback::InlineAllOptional)))`. This skips preparation and physical planning. The same conversion applies if the adapter reaches the optimizer after resuming.
- `decide` excludes every remaining optional site, preserves mandatory sharing, and takes the normal retry path. The conservative attempt runs mandatory lowering again. It cannot request this fallback twice. If there is no optional choice to remove, propagate the optimizer diagnostic.
- Every other error propagates immediately, including authorization failure, cancellation, invalid responses, and resource exhaustion. `Loop` never catches an `Err`. Failure of the conservative optimization reports its own diagnostic.

For a fixed checkpoint, a checked upper bound on attempts is one initial entry plus the number of optional reader sites and the number of fields that can narrow once. Count sites by their stable origin in the checkpoint. The bulk fallback consumes at least one of those exclusions. Charge synthesized work separately to the statement budget.

#### Example Across Three Request Batches

Suppose two independent reads use `Traverse(Branch(direct, inspect_then_prepare))`. The second read requires an extra lookup while sharing is enabled. A physical decline changes its path on the next attempt.

| Batch | Requests in issue order             | State after replies                                                                  |
| ----- | ----------------------------------- | ------------------------------------------------------------------------------------ |
| 1     | 0: prepare A, 1: inspect B          | Retain the completed A. Only B needs another request.                                |
| 2     | 2: prepare B                        | Physical feedback excludes an optional site. Restart from the analyzed checkpoint.   |
| 3     | 3: prepare A, 4: prepare B directly | Accept the new candidate. A reusable cached answer for A must still match request 3. |

The service can finish request 1 before 0. It returns both in issue order. Slot 0 refers to a different request in each batch, so replaying reply 0 in batch 3 fails validation even when the payload matches. No child needs a routing table, and the driver runs the same loop through all three batches.

### Preparing Reads

Preserve the preparation order from [physical plan creation](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-session/src/planner.rs): detect stream domain, share eligible scalar bodies before source allocation, attempt metadata rewrites, prepare async calls, refresh nested nullability casts, and expand format fragments (revalidating every imported expression and field).

- **Metadata shortcuts before manifest expansion.** Attempt Delta/Iceberg scalar metadata aggregates, Delta grouped partition counts, and empty-projection limits before full file listing. Require exact eligibility across snapshot, filters, deletes, nulls, overflow, grouping, and empty input (an empty global count returns one zero, whereas an empty grouped count returns no rows). Unavailable statistics decline the shortcut.
- **Statistics provenance.** Tag statistics as `Exact`, `Estimate`, or `Unknown` with snapshot, filter stage, projection, and partition scope. Invalidate dependent stats on casts, deletes, or inexact filters unless justified by a transfer law. Estimates inform search only.
- **Pushdown offer contract.** Logical pushdown is an offer. Retain the original filter, inputs, and enclosing limit until preparation confirms exact pushdown at the pinned snapshot. For snapshot bag `B` (after visibility/delete rules) and total, pure, occurrence-independent predicates `E` (exact), `I` (inexact), and `U` (unsupported), the candidate bag `C` before projection/slicing must satisfy:

```text
select(E AND I, B) ≤bag C ≤bag select(E, B)
select(I AND U, C) = select(E AND I AND U, B)
```

Keep residual columns until `I` and `U` are checked, assign each residual to exactly one site, and never push `fetch`/`skip` below an unresolved residual (with rows `[0, 1]` and residual `x > 0`, fetching 1 first drops `[1]`). Exact pushdown requires matching type, null, collation, time zone, and error semantics. Failing or effectful filters stay at their evaluation site unless the provider preserves their behavior.

### Formats, Commands, and Effects

Replace the logical-plan callbacks on [DataSource](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-common-datafusion/src/datasource.rs), [LakeSource](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-common-datafusion/src/lakesource.rs), [LakeProcedureProvider](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-common-datafusion/src/lakeprocedure.rs), and streaming sources with two separated adapters:

- `FormatPlanner` in `sail-plan-service` accepts typed read, write, row-level, and procedure requests and returns an inline `PlanFragment`, port map, and immutable payload descriptions. The engine validates arity, fields, domain, snapshot, effects, and placement on import.
- `KernelFactory` in `sail-plan-backend` instantiates validated runtime kernels without invoking server adapters during task execution.

Prefer standard relational, exchange, barrier, and writer operators inside format fragments. Format-private operators (such as [Iceberg delete application](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-iceberg/src/physical_plan/delete_apply_exec.rs), which requires a single partition and position-sensitive ordering) must declare a versioned kind, port schemas, expression slots, required/guaranteed properties, ordering barriers, replay policy, effects, placement, payload type, and worker capability—otherwise treat them as opaque barriers.

| Path                                           | Visible Work                                                                                                                |
| ---------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------- |
| Listing, registered partitions, system, Python | Schema inference, option precedence, partition filters, file enumeration, projections, metadata access, runtime source      |
| Delta and Iceberg                              | Log replay / manifest reads, versioned files, deletes, schema adaptation, data scan, post-scan checks                       |
| Insert, CTAS, streaming sinks                  | Assignment, defaults, generated/identity columns, checks, partition/writer order, output sinks, commit                      |
| Merge, update, delete                          | Target pinning with self-reads, clause order, cardinality checks, CoW/MoR, deletion vectors, change feed, publication       |
| Maintenance and checkpoints                    | Procedure inputs, barriers, worker results, coordinator work (optimize, vacuum, file rewrites, clone, convert, checkpoints) |

### Statement Resource Registry

`sail-plan-backend` creates one `ResourceRegistry` per statement to resolve stable keys under statement identity, authorization scope, and pinned versions. Entries own live providers, executable functions, snapshot pins, access leases, and cleanup guards. A `StatementLease` pins lifetime across all active readers, while pools/services may be shared across statements with per-binding authorization checks.

#### Snapshot Acquisition

Derive a statement-local `SnapshotAcquisitionKey` from provider, canonical table/metadata origin, and selection policy (excluding scan site, projection, filters, or metadata-only vs. full read). For Delta, use [canonical table identity and catalog-managed mode](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-delta-lake/src/table/mod.rs). For Iceberg, [live reads](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-iceberg/src/lake_source.rs) of one origin share a metadata version and resolve mutable branches against it. Keep explicit time travel and change-feed selectors separate from the live pin.

1. Claim a vacant registry slot atomically and release the lock during I/O so unrelated tables load concurrently while duplicate requests await the same acquisition.
2. Validate the boundary, install the pin in `LakeSnapshotPins`, and wake waiters. Every reader derives its `SnapshotKey` from the pin and selector, preserving it across restarts.
3. On acquisition error or cancellation, wake waiters with the error, release provisional resources, and discard late replies. Never replace an already observed pin within a statement.

#### Command Publication

Analysis and ordinary `EXPLAIN` may acquire read leases but never publish writes. Execution runs preconditions -> staged work -> deduplicated winning-partition driver commit -> post-commit actions. Retry publication only with an idempotency key or prior-outcome reconciliation. Abort unpublished work on failure, report post-commit failures without replaying committed actions, and release leases on every exit path.

## 7. Physical Planning and Execution

### Selecting and Checking Strategies

Strategy selection (`ImplementationsSelected`) and property enforcement (`RequirementsMet`) are independent predicates:

- `ImplementationsSelected` exhaustively checks every reachable operator and primitive call (no wildcard success). It rejects pending required choices, eager evaluation of a conditionally demanded argument without proof of safety, unsupported hash keys, invalid build sides, mismatched aggregate state layouts, or out-of-range partial-sort prefixes.
- A locally legal strategy determines input property obligations (for example, aligned hash routing for a partitioned hash join). Selection may succeed on unpartitioned scans. Enforcement later satisfies those obligations by inserting exchanges, sorts, or merges, or backtracks and reports a diagnostic if no legal completion exists.

### Property Calculus

Operators compute bottom-up `provided(relation)` and top-down `required(relation, port, demand)` (including cross-input alignment):

- **Distribution:** single, unknown with count, hash (ordered keys, family, version, seed), range (comparable split ID), row/batch round-robin, and coalesced groups. Partition count is tracked separately from distribution quality, and explicit user repartitions fix intent.
- **Ordering:** sets of lexicographic alternatives with direction, null order, comparison semantics, scope (`Global` vs. `WithinPartitions`), and provenance. Within-partition order cannot satisfy a global requirement.
- **Equivalence:** expression equalities, uniform constants (including typed nulls), per-partition constants (invalidated on merge), unique keys with null policy, and functional dependencies (dropped across outer null extension).
- **Execution:** boundedness, state growth, incremental/final emission, domain, partition/order sensitivity, replayability, effects, and placement.

`satisfies(provided, required)` must be sound (it may be incomplete). When proof fails, enforcement inserts the least disruptive legal enforcer while preserving user-visible partition boundaries. Any later rule that alters routing must prove `RequirementsMet` or omit it so enforcement runs again.

### Rule Order and Ownership

Follow [the registered physical order](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-physical-optimizer/src/lib.rs), running all structural rewrites before `bind_columns`:

| Step | Rules in Order                                                                                                                                             | Critical Guard                                                                                                            |
| ---- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------- |
| 1    | Add `OutputRequirements`, `AggregateStatistics`, `EliminateConstantJoin`                                                                                   | Exact stats only. Preserve demanded input errors and output metadata.                                                     |
| 2    | `Optional<JoinReorder>`, `JoinSelection`, `SelectSemiJoinBuildSide`, `LimitedDistinctAggregation`                                                          | Keep cardinality filters visible for costing. Restore original output positions after swaps.                              |
| 3    | `OptimizeCorrelationCasts`, `FilterPushdown`, `WindowTopN`, `WrapInputFileMetadataSource`, `PushDownInputFileMetadata`                                     | Preserve overflow and rank ties. Materialize file metadata before any shuffle can lose it.                                |
| 4    | `ResolveWriterInputs`, `OffsetSafeRequirements`                                                                                                            | Preserve explicit writer ordering, query sort prefixes, and hidden sort keys. Never push a new sort below nonzero offset. |
| 5    | `OptimizeScanPartitions`, `CombinePartialFinalAggregate`, `OptimizeAggregateOrder`, `ContextSafeProjectionPushdown`, remove `OutputRequirements`           | Verify scan coverage and peer alignment. Preserve lambda/input-file scopes and persistent root requirements.              |
| 6    | `TopKAggregation`, `LimitPushPastWindows`, `HashJoinBuffering`, `LimitPushdown`, `TopKRepartition`, second `ContextSafeProjectionPushdown`, `PushdownSort` | Use checked `skip + fetch`. Retain global skip, peer groups, barriers, window frames, and aggregate state.                |
| 7    | `EnsureCooperative`, `PostFilterPushdown` (mixed numeric specialization), `PushDownStreamedJoinInputFileMetadata`, `RewriteInputFileMetadataFallback`      | Record all kernel choices and dynamic filter links in the graph.                                                          |
| 8    | `KeepPartitionSensitiveInputs`, `RemoveSatisfiedKeyDistribution`, `RewriteExplicitRepartition`, `RewriteCollectLeftHashJoin`, `EnforceBarrierPartitioning` | Remove only redundant optimizer exchanges. Protect user partitions, seeded/monotonic calls, tail, offset, and writers.    |
| 9    | Physical CTE feedback, range samples, cluster rules, exchange optimization, requirement repair/check, scalar nullability, `bind_columns`                   | Restart declined CTEs from the analyzed checkpoint. Establish all guarantees across side plans and branches.              |

Resolve [writer inputs](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-physical-plan/src/writer_input.rs) into `QueryPartitions`, `SinglePartition`, `Passthrough`, or `KeyDistribution`, decoding dictionary columns when required and tracking file order separately from query order.

**Untrusted search and checked replay.** Keep [join search](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-physical-optimizer/src/join_reorder/mod.rs) (DP/greedy limits, floating-point costs, fact-anchor heuristics), [custom statistics](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-physical-optimizer/src/statistics.rs), and Parquet bin packing in `sail-plan-optimizer/src/search/` outside formal extraction. Search returns bounded proposals through the service to the engine, where extracted `physical/proposals.rs` validates and replays them (or rejects stale/malformed proposals and keeps the last legal plan):

- **Join tree:** same multiset of inner-join leaves once each, outer joins/effects/sensitive orders as boundaries, every original predicate reattached once at a legal scope, optional early semijoins proven implied/total/multiplicity-preserving, original schema restored by binding.
- **Scan work groups:** immutable file/row-group/byte units covered once without gaps or overlaps, preserving deletes, partition values, order, fetch, and aligned consumer counts.
- **Specialization:** registered replacement with identical typed contract, null, and error behavior.

### Distributed Correctness

Move the distributed rewrites of [JobGraph::try_new](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-execution/src/job_graph/planner.rs) into `sail-plan-optimizer` (applied to all main and auxiliary roots):

1. Gather every effective global limit to one partition while preserving required order and local top-k (local limits have zero skip).
2. For `HashJoinPartitionMode::CollectBuild`, enforce a single partition on the selected `build_side`. For null-aware collected builds, coalesce both sides so one task observes the complete probe (including empty and null state).
3. For collected builds where build-row emission depends on matches across probe partitions (full outer, or outer/semi/anti/mark joins whose preserved or marked side is the build) with multiple probe tasks, switch to `Partitioned` mode with aligned hash routing so one task owns each build row and all its matches.
4. Retain the single-task exception when an empty build suppresses probe evaluation, the build has one partition, and a bounded probe has computed keys: coalesce **below** the probe projections so eager hashing cannot trigger errors on rows that should never be evaluated.
5. Require a single probe partition for build-emitting nested loops, and add an explicit worker-to-driver exchange for driver commits and maintenance commands.

### Exchanges in the Physical Plan

Represent data transfers directly in `PlanGraph` via paired operators:

```rust
pub struct ExchangeWrite {
    pub input: RelationId,
    pub distribution: OutputDistribution,
    pub mode: OutputMode,
    pub placement: Placement,
}

pub struct ExchangeRead {
    pub exchange: RelationId,
    pub mode: InputMode,
}
```

```text
InputMode          = Forward | Merge | Shuffle | Broadcast | Rescale(count)
OutputMode         = Pipelined | Blocking
OutputDistribution = Hash(keys) | Range(order, splits) | RoundRobinRow | RoundRobinBatch | Channel
```

- Every `ExchangeRead` must target an `ExchangeWrite`, and ordinary operators cannot consume an `ExchangeWrite` directly. Optimizer rules may push filters below a write, reuse producers, or drop redundant exchanges only after checking all readers (shared evaluation, ordering, replication, placement, barriers, and range dependencies).
- Derive [replica counts and backpressure](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-execution/src/job_graph/mod.rs) from consumption with checked arithmetic. Couple producer backpressure directly to reader progress only for a single immediate reader with fixed drain order. Otherwise buffer or spill to prevent deadlocks.
- Materialize the complete build once whenever repeated reads could observe different rows (such as limits over shared exchanges), unless repeatability is proven.
- **Range repartitioning.** Single-partition ranges skip sampling. Otherwise project keys into a separately checked sample plan (recomputing only repeatable, total inputs and keys, and materializing once otherwise), compute ordered split points on the driver, and instantiate a fresh checked snapshot constrained to `1 ≤ actual ≤ requested`. Block affected stages until binding and never mutate a running stage.

### Function Kernels

The optimizer selects a legal execution strategy for each primitive using its resolved properties. The backend binds input slots and passes the pinned definition, coerced input fields, result field, call options, and execution resources to the selected factory. A factory may specialize a kernel for these inputs but cannot change the analyzed field or insert semantic conversions.

For ordinary eager scalar calls, prefer a Sail `PhysicalExpr` that invokes a Sail kernel or delegates to DataFusion `ScalarUDF::invoke_with_args`. Report the full analyzed field and volatility, preserve child traversal and replacement, and check scalar broadcasting and batch lengths. Keep native DataFusion expressions and concrete UDF types where consumers recognize them by downcast, such as Parquet nested field access and asynchronous execution. Sail planning never consults DataFusion signatures, type inference, coercion, or simplification callbacks.

A primitive can have several implementations. For `coalesce`, evaluate each argument at most once per demanded row. Use a lazy implementation unless eager evaluation is provably safe. Preparing a Python kernel combines the pinned command with call-specific input types, argument offsets, keyword names, and captured configuration.

### Statement Dispatch and Admission

Define the new [JobRunner](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-common-datafusion/src/session/job.rs) interface and `JobService` in `sail-plan-backend/src/job.rs`.

1. **Typed dispatch (`sail-plan-engine`).** `schedule::dispatch` requires all 12 full-graph constraints (`Desugared`, `ColumnsResolved`, `FunctionsResolved`, `WellTyped`, `SourcesPrepared`, `EffectsPlanned`, `DomainsConsistent`, `Decorrelated`, `ImplementationsSelected`, `RequirementsMet`, `ExchangesValid`, `ColumnsBound`) plus command-specific guards before erasing `C` into an opaque portable `DispatchPlan`.
2. **Service handoff (`sail-plan-service`).** Pairs `DispatchPlan` with the statement `StatementLease` and calls `CompiledStatement::try_new(graph, lease)`. Public APIs never accept arbitrary graphs for execution.
3. **Backend admission (`sail-plan-backend`).** `CompiledStatement::try_new` treats the graph as untrusted: it rechecks storage, all canonical dispatch predicates, command guards, and lease scope, then resolves every reachable resource key in `ResourceRegistry` (verifying version, snapshot, schema, definition, capabilities, and lease validity with no display-name or unpinned fallback). Independently [validate resolved calls](#function-validity-in-the-semantic-world) against the pinned primitive registry.

### From Exchanges to JobGraph

`PlanFragment` is shared by format imports (`Inline`) and distributed execution (`Result` or `Exchange`):

```rust
pub struct PlanFragment {
    pub graph: PlanGraph,
    pub inputs: Vec<FragmentInput>,
    pub output: FragmentOutput,
    pub parameters: Vec<ParameterDeclaration>,
}

pub enum FragmentOutput {
    Inline,
    Result(FragmentProperties),
    Exchange {
        properties: FragmentProperties,
        distribution: OutputDistribution,
        mode: OutputMode,
    },
}
```

`PlanGraph::extract_fragment(FragmentRoot::{Statement | Producer(RelationId)})` is a pure core operation:

1. Start at the statement root (for `Result`) or `ExchangeWrite.input` (for `Exchange`, copying distribution/output mode into the output contract).
2. Import ordinary nodes into fresh arenas. At each `ExchangeRead`, allocate a `FragmentInputId` port, record `ExchangeDependency { write, mode }`, and substitute leaf `Operator::Input(port)`. Keep cross-fragment scalars, split points, and barriers as explicit control dependencies.
3. Compact from the fragment root **and all input, output, and parameter contracts** (preserving expressions like `Hash(a + b)` used only by the output router), remapping every arena and resource index. Include each reachable function definition and its transitive payload dependencies in the fragment and manifest.
4. Check `FragmentClosed` (no remaining exchanges, free captures, or pending choices, and valid local port slots and resource manifest).

In `sail-execution`, `JobGraph` stores `Arc<PlanFragment>` stages by walking dependencies in postorder (one stage per `ExchangeWrite` identity so distinct writes with identical payloads stay separate), rejecting cycles, and verifying that each `(stage, mode)` satisfies the consumer `FragmentInput` contract.

```text
Project
  HashJoin
    ExchangeRead(Shuffle) → ExchangeWrite(Hash(a.k)) → Filter → Scan A
    ExchangeRead(Shuffle) → ExchangeWrite(Hash(b.k)) → Scan B
```

| Stage | Fragment Root and Children              | Inputs in Port Order           | Output        |
| ----- | --------------------------------------- | ------------------------------ | ------------- |
| 0     | `Filter(Scan A)`                        | None                           | Hash on `a.k` |
| 1     | `Scan B`                                | None                           | Hash on `b.k` |
| 2     | `Project(HashJoin(Input(0), Input(1)))` | `(0, Shuffle)`, `(1, Shuffle)` | Result        |

### Worker Protocol and DataFusion Execution

- **Wire format.** Send a versioned Sail `PlanFragment` + resource manifest once per task definition, paired with job/stage/partition/attempt IDs, routes, replicas, output destinations, and bound parameters (replacing [serialized DataFusion partitioning expressions](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-execution/src/task/definition.rs)). Send scoped access credentials over the credential channel.
- **Worker admission.** Decode once per batch, recheck storage, `FragmentClosed`, `ParametersBound`, port routes, manifest, and leases, and materialize resources in a worker-local registry (pinned files/byte ranges, projections, residuals, format delete payloads, versioned functions)—with zero catalog lookups. Independently validate calls against matching primitive versions before binding kernels. Reject missing payloads, incompatible versions, and unsupported specializations. Share immutable prepared kernels across compatible tasks of the admitted fragment. Create partition-dependent state such as seeded generators per call site and task attempt.
- **Task-local DataFusion plan.** Adapt [task preparation](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-execution/src/task_runner/preparation.rs) so `sail-execution` creates one fresh `ShuffleReadExec` per port and passes them into `sail-plan-backend::build_execution_plan(task, inputs, context)`:
  1. Validate input contracts against `inputs`.
  2. Lower the fragment bottom-up to `Arc<dyn ExecutionPlan>`, substituting `inputs[i]` for `Input(i)`, building expressions from bound slots, and instantiating selected kernels directly (never re-running analysis or optimization).
  3. Validate output Arrow schema, duplicate positional names, zero-column batches, partition count, disjoint per-partition file assignments, and ordering against the output contract.
  4. In `sail-execution`, attach `ShuffleWriteExec` (stripping any routing-only channel column) or the terminal sink, and release unused readers on early exit or cancellation.
- **Dynamic filters.** Require declared producer/consumer sites, sound monotone bounds, compatible comparisons, no cyclic waits, shared local state for hash-join filters, and preservation of the [multi-aggregate safeguard](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-physical-optimizer/src/filter_pushdown.rs).

### Streaming Contract

Model `Batch` and `Flow` as explicit domains, mirroring [stream rewriting](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-plan/src/streaming/rewriter.rs) and [the event schema](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-common-datafusion/src/streaming/event/schema.rs):

- Hidden columns `_marker` (position 0, nullable binary) and `_retracted` (position 1, Boolean) travel unchanged through projections, filters, unions, aliases, and single-partition literal limits, shifting user columns by 2 and tracking domain by type rather than column name.
- Console, file, and noop sinks consume flow inputs. The [collector](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-physical-plan/src/streaming/collector.rs) requires a bounded, single-partition, append-only input (retracting collection needs a dedicated stateful implementation).
- Preserve current streaming restrictions (offsets at scans, stateful windows/aggregates/joins, sort, repartition, unnest, recursive/materialized CTEs) and note that [the existing streaming limit](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-physical-plan/src/streaming/limit.rs) and barrier passthrough do not yet provide full checkpoint recovery guarantees. Future incremental stateful operators require separate state, retraction, watermark, and recovery contracts.

## 8. Semantics and Verification

### World Model, Resource Obligations, and Refinement

Interpret plans in a mathematical world `W` of decoded symbols, types, semantic options, statement time, pinned snapshots, function meanings, collation laws, and access policy—always keyed by **stable identities**, never local arena indices.

Separate resource verification into three layers:

1. **External answers:** specify each provider/catalog/function reply contract in `W` and assume single-boundary snapshot pinning per `SnapshotAcquisitionKey`.
2. **Graph interpretation:** relate every reachable `PlanResources` entry to its stable meaning in `W`, proving checked import and compaction preserve meanings without consulting live catalog state.
3. **Execution bindings:** relate materialized `ResourceRegistry` objects to the same definitions in `W` across fragment serialization and task lifetime.

Use separate elaboration and execution judgments:

```text
W, scope ⊢ syntax ⇓ analyzed | diagnostic
W, bindings, demand ⊢ plan ⇓ outcome
behavior(W, demand, plan) = (public interface, allowed observations of outcomes)
```

For fixed `W` and `demand`, `target` **refines** `source` when their public interfaces match, at least one target observation is possible, and every allowed target observation is allowed by `source`. Refinement is transitive, and whenever `source` permits a unique observation (including errors), refinement implies exact behavioral equivalence.

| Context                  | Observable Behavior                                                                                                        |
| ------------------------ | -------------------------------------------------------------------------------------------------------------------------- |
| Public interface         | Root kind, ordered output fields (with duplicate names, logical types, nullability, metadata), domain, and effect contract |
| Unordered finite result  | Multiset of decoded rows preserving duplicates and observable value representations                                        |
| Ordered or sliced result | Sequence meeting the promised order and tie policy (slices apply to one admissible sequence)                               |
| Sensitive consumer       | Ordered vector of partitions (including empty ones), batch boundaries, call sites, seeds, and evaluation multiplicity      |
| Command                  | Result or error plus ordered external effects (publication and post-commit state)                                          |
| Flow                     | Every finite observed prefix of data, retractions, markers, errors, and termination, plus a separate progress obligation   |

### Function Validity in the Semantic World

Keep `Constraint::holds(&PlanGraph)` graph-only. It checks intrinsic consistency. The Lean model requires the following invariant in the same world `W` throughout planning.

```text
ValidInWorld(W, graph) = ResourcesValid(W, graph) ∧ FunctionsValid(W, graph)
```

`ResourcesValid` relates imported definitions to their pinned meanings. `FunctionsValid` requires every resolved call to satisfy its primitive contract in `W`. Pending calls are allowed until `FunctionsResolved` is required. Checked construction and imports establish the invariant, and every `rule_refines` proof preserves it regardless of the evidence keys a rule carries. Storage checks alone confer no such guarantee.

**Canonical calls.** Retain normalized options for decisions that cannot be recovered from coerced operands, such as a parsed schema for `from_json`. Applying the contract to the canonical arguments and options must require only identity coercions and reproduce the result field and primitive properties. At statement and worker admission, treat the graph as untrusted. Reconstruct argument facts from checked children and independently validate this condition against the pinned registry. Reject mismatches without repairing the plan.

**Rewrites.** Because the contract is opaque, congruence applies only when _all_ explicit inputs agree semantically. Compare the versioned definition, primitive key, semantic and call options, complete argument fields, known constants, and any family-specific facts. Compare decoded content across import and compaction. For example, outer join null extension can change nullability while leaving the argument type unchanged. When any input changes, use the [checked constructor](#atomic-primitive-calls) to reestablish the contract or decline the rewrite. Separately prove refinement of observable behavior, including errors and evaluation demand.

**Registry assumptions.** Model contract resolution as a deterministic, terminating operation under the pinned definitions and budget. State the assumptions for legal coercions, accurate result fields, sound properties, justified diagnostics, and success on supported inputs with sufficient budget. Kernel conformance to the same meaning in `W` is a separate execution obligation.

### Construction, Publication, and Plan Refinement

- **Construction (`Prefix(g, h)`).** Every successful `append` preserves all prior arena entries at their original indices, sets `root` to the new `RelationId(n)`, and extends the topological rank. Failed appends leave all arenas and `root` unchanged. Publication proves a bijection from reachable entries (and fragment contract roots) to compact indices, preserving semantics independently of construction history.
- **Strategy invariance and conditional simulation.** Define logical interpretation by projecting each operator onto its semantic fields (ignoring `strategy` fields). Changing only strategies leaves logical interpretation invariant. Each admitted strategy must conditionally simulate its logical operator assuming its declared input obligations. `RequirementsMet`, `ExchangesValid`, and `ColumnsBound` discharge those premises on actual ports and slots.
- **Context-quantified subtrees.** Local rewrites must simulate the original subtree under all well-typed closing contexts, demands, and joint readers of shared state (for example, flattening `[[a], [b]]` to `[[a, b]]` breaks `SparkPartitionId`, so bag equality alone is unsound).

### Semantic Laws and Reference Execution

Specify core operational laws independently in `sail-plan-core/src/evaluation/`:

| Subject                       | Required Law                                                                                                                                                                                                                                                                                                                  |
| ----------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Selection and expressions     | Keep SQL `true` only. 3-valued logic (`NULL AND false = false`, `2 IN (1, NULL) = unknown`, `CASE NULL WHEN NULL` falls through). Evaluate only demanded branches.                                                                                                                                                            |
| Comparison                    | Top-level `NULL = NULL` is unknown. Non-null structs compare fieldwise with nested nulls ordered consistently. Grouping equates nulls. NaNs equal and above `+∞`. `-0.0 = +0.0`.                                                                                                                                              |
| Collation and hashing         | Named collations are total preorders. Equal grouping keys produce equal hashes under the same hash family. Outputs retain original representatives.                                                                                                                                                                           |
| Functions                     | Typed meaning, evaluation mask, error set, and volatility/partition/order effects per configuration. Algebraic folds require exact function identity.                                                                                                                                                                         |
| Sources and pushdown          | Read pinned visible rows matching order, partition, metadata, and error rules. Over-approximating candidates preserve order and partition counts when the residual filter runs afterward (`filter(keep p, filter(candidate, rows)) = filter(keep p, rows)`), whereas pushing `take` before an unresolved residual is unsound. |
| Projection, filter, slice     | Preserve required empty partitions on false filters or zero local fetch. Global fetch slices one admissible sequence after skip. Preserve demanded errors.                                                                                                                                                                    |
| Join, subquery, group, window | Exact multiplicity, outer/semi/anti/mark/null-aware truth tables, scalar cardinality, empty-group defaults, and partial/merge/final state simulation.                                                                                                                                                                         |
| Distribution and exchanges    | Partitioning completeness/disjointness, explicit broadcast replication, order preservation, and single evaluation per materialization across fragments.                                                                                                                                                                       |

- **Reference interpreter.** `sail-plan-core/src/evaluation/` implements a small, pure, finite, bounded-resource reference interpreter independent of Arrow, search, and DataFusion. It owns a mutable `ValueStore` and symbol pool, tracks explicit `Partitions -> Partition -> Batch -> Row` cursors, threads lexical/lambda/CTE/scalar frames and per-partition seeds, replays nondeterminism via a parameterized oracle, and simulates both logical operators and physical strategies/exchanges.
- **Streaming proof boundary.** Current flow transformations prove finite prefix preservation (including markers and termination) and relative progress under fair scheduling. Future incremental bag operators (such as bilinear joins obeying `Δ(L ⋈ R) = ΔL ⋈ Rprev + Lprev ⋈ ΔR + ΔL ⋈ ΔR` with match-count transitions for outer/anti/mark joins) require separate epoch, watermark, and recovery proofs.

### From Rust Contracts to Lean

Extract the macro-expanded `Rule::apply`, inherent rule methods, `PrimitiveRule` predicates, `Constraint::holds`, combinators (`Then`, `Optional`, `FixedPoint`), and `Plan::apply` directly using the repository hax, Charon, and Aeneas workflow documented in [Lean Verification](/development/recipes/lean-verification.md) (no separate contract generator or duplicate manual Lean lists).

Let `H(K, g)` mean that the extracted predicate `K::holds(g)` terminates normally and returns `true` (panics or divergence fail totality). Each rule trait implementation that introduces or propagates static evidence corresponds to a Lean inference rule over the available key set `X`, output transfer `T(R, X)`, and applicability `OK(R, X)`:

| Rust Implementation                      | Lean Inference Rule                                                                             |
| ---------------------------------------- | ----------------------------------------------------------------------------------------------- |
| `Initial`                                | Empty set `∅` after storage validation                                                          |
| `Assume<K>`                              | Singleton `{K}` for hypothetical carry only (never admits a plan)                               |
| Primitive `Applicable<C>`                | `requires(R) ⊆ X`                                                                               |
| Blanket `Satisfies<K>` for `After<R, C>` | `K ∈ T(R, X)` from `R: Provides<C, K>`                                                          |
| Primitive `Provides<C, K>`               | `T(R, X) = ensures(R) ∪ (preserves(R) ∩ X)`                                                     |
| `Then<A, B>` `Applicable` / `Provides`   | `OK(A, X) ∧ OK(B, T(A, X))`, and `T(Then<A, B>, X) = T(B, T(A, X))`                             |
| `Carries<K>`                             | `K ∈ T(R, {K})`                                                                                 |
| Wrapper `Applicable` / `Provides`        | `Skippable ∧ OK(R, X)` (plus `OK(R, T(R, X))` for `FixedPoint`), and `T(W<R>, X) = X ∩ T(R, X)` |

#### Structural Evidence Laws

Every primitive rule acts independently on each key as `add` (in `ensures`), `keep` (in `preserves`), or `drop` (omitted). Sequencing (`chain`) and unchanged-path intersection (`skip`, which turns `add` into `keep`) close over `{add, drop, keep}`. This yields four key structural theorems:

1. **Monotonicity and strengthening:** larger input fact sets produce larger output fact sets and preserve applicability.
2. **Idempotence and reentry:** `T(R, T(R, X)) = T(R, X)`, so checking applicability on `C` and `After<R, C>` suffices for all iterations of `FixedPoint<R>`.
3. **Singleton carry lifting:** `K ∈ T(R, {K}) ∧ K ∈ X → K ∈ T(R, X)`, which justifies forwarding `Carries<K>` through `Optional` and `FixedPoint` without a second recursive search over `C`, and links syntactic `Carries` to semantic preservation over all true graph predicates.
4. **Control-flow and loop soundness:** `Then` composes safety, evidence, refinement, and diagnostic transport across steps. `Optional` splits on the runtime flag using `Skippable` for the disabled path. `FixedPoint` proves termination via `Aeneas.Std.loop.spec_decr_nat` on remaining fuel while maintaining graph safety, refinement, carried facts, budget, and a dedicated **diagnostic transport lemma** showing errors on intermediate graphs remain justified for the initial request.

#### Schedule Laws

Prove each computation from its input invariant, a waiting invariant relating saved state to pending requests, and its successful output contract. Quantify over all response batches satisfying the external contracts in the same world `W`. A diagnostic must remain justified for the original input across suspensions.

- `Then` discharges the second precondition on every successful first result. `Branch` preserves the selected arm across suspension. Weakening to `Intersection<A, B>` exposes exactly the intersection of the two evidence sets. For a named summary, prove that every exposed key follows from its input bounds and that conversion leaves the graph unchanged.
- `WithContext` returns the saved value unchanged. `Traverse` preserves child order, the unique association of each slot with its issuing child and request, and completed results across later rounds. A permutation of I/O completion times with the same ordered answers yields the same result.
- `Loop` requires the state invariant initially and after every `Continue`. Every `Break` must establish the output contract. Prove that every path to a fresh body invocation decreases both the local allowance and the shared budget, including immediate and resumed retries. For CTEs, prove strict growth of exclusions or justified field refinements, preservation of mandatory sharing during fallback, and restoration of the original checkpoint evidence.

### Extraction Scenarios and Proof Targets

Give each pure planning crate its own hax scenario in `hax.toml` and Lake library in `lakefile.toml` (using the toolchain pinned in `lean-toolchain`), extracting providers before consumers via `-emit-json`, `-external-names`, and `-extra-includes` following the Aeneas [roundtrip-lib](https://github.com/pereq-dev/aeneas/tree/41977a5c4d200838c3db2997e962f2e2d079ab68/tests/src/roundtrip-lib) and [roundtrip-user](https://github.com/pereq-dev/aeneas/tree/41977a5c4d200838c3db2997e962f2e2d079ab68/tests/src/roundtrip-user) pattern. Exclude `sail-plan-function`, `sail-plan-service`, `sail-plan-backend`, and `sail-plan-optimizer::search`.

| Scenario / Library                 | Rust Crate            | Linked Providers                            | Extracted Scope                                                                           |
| ---------------------------------- | --------------------- | ------------------------------------------- | ----------------------------------------------------------------------------------------- |
| `plan-core` / `PlanCore`           | `sail-plan-core`      | None                                        | Graph, constraints, fragment extraction, checks, evidence traits, combinators, evaluation |
| `plan-analyzer` / `PlanAnalyzer`   | `sail-plan-analyzer`  | `PlanCore`                                  | Analysis rules and expanded contracts                                                     |
| `plan-optimizer` / `PlanOptimizer` | `sail-plan-optimizer` | `PlanCore`                                  | Lowering, logical/preparation/physical rules, expanded contracts, proposal replay         |
| `plan-engine` / `PlanEngine`       | `sail-plan-engine`    | `PlanCore`, `PlanAnalyzer`, `PlanOptimizer` | `Plan` construction/application, schedules, budgets, requests, continuations, dispatch    |

Keep each scenario output under `lean/scenarios/<scenario>/` with `Extraction.lean`, `Model/`, `Verification/`, and reviewed `Assumptions/FunsExternal.lean`. Generated modules import only upstream extraction modules, never downstream proofs. Use generated signatures as the authority without extraction-only alternate Rust code.

| Proof Target                | Obligation                                                                                                                           |
| --------------------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| `constraint_reflects`       | Every `Constraint::holds` terminates normally and matches its independent mathematical definition.                                   |
| `contract_characterization` | Generated `PrimitiveRule` functions return normally and match their attribute clauses (including empty conjunctions).                |
| `combinator_sound`          | Structural transfer, singleton carry, unchanged-path intersection, reentry, termination, diagnostic transport, and refinement.       |
| `schedule_sound`            | Waiting invariants, branch convergence, ordered collection, loop progress, checkpoint restoration, and refinement across suspension. |
| `compatible`                | Every schedule edge discharges consumer bounds from unconditional outputs and carried input facts (including loops and restarts).    |
| `append_preserves`          | Valid leaf init, prefix preservation on `append`, atomic failure, root selection, and suspension preservation.                       |
| `rebuild_preserves`         | Rank-inductive prefix preservation, frame restoration, edge reconstruction, and compaction bijection.                                |
| `resource_import_sound`     | Typed lookup, source/snapshot match, remapping, reachability, and stable meaning preservation across graph/fragment encoding.        |
| `resume_sound`              | Response validation against pending requests, statement/generation matching, and saved state/budget preservation across restarts.    |
| `dispatch_sound`            | Authorized schedules discharge all dispatch bounds, erasure preserves the graph, and backend admission checks identical predicates.  |
| `extract_fragment_sound`    | Closure over all contract roots, total remapping, and recovery of connected semantics when producer ports are substituted.           |
| `materialization_sound`     | Local and worker bindings resolve every required definition to an authorized, compatible object or fail before use.                  |
| `analyze_sound`             | Elaboration matches the independent judgment, errors are justified, and valid supported inputs succeed given adequate budget.        |
| `apply_sound`               | `Plan::apply` invokes `Rule::apply` once, preserving diagnostics on error and attaching one `After` layer on success.                |
| `rule_refines`              | Rules return normally, preserve `ValidInWorld`, establish `ensures`/`preserves`, refine semantics, and justify failures.             |
| `compile_terminates`        | Induction on remaining compiler budget and local traversal measure proves bounded work under finite replies or cancellation.         |
| `execute_sound`             | Reference execution of supported finite plans terminates in a valid outcome or permitted SQL error (no stuck states).                |
| `strategy_refines`          | Logical invariance of strategy changes, exhaustive checks, conditional simulation, and enforcement discharge on actual ports.        |
| `compile_refines`           | End-to-end composition relating final execution observations to analyzed statement semantics in one world `W`.                       |

**Trust boundaries.** Until independently verified, record the proc-macro parser/emitter, Rust trait checker, SQL parser, protocol decoder, external catalog/provider replies, opaque primitive contracts, foreign UDFs, format adapters, DataFusion kernels, storage transactions, and distributed scheduler as explicit assumptions per theorem, backed by differential and contract testing.

## 9. Public APIs and Diagnostics

During coexistence, add `optimizer.planner` (`legacy` or `unified`, default `legacy`, env `SAIL_OPTIMIZER__PLANNER=unified`) to [application.yaml](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-common/src/config/application.yaml) and `OptimizerConfig`, installed on the server session in [the server session factory](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-session/src/session_factory/server.rs). Pin the mode per statement (including auxiliary queries). Workers receive versioned fragments and never choose a planner.

`sail-plan-service` exposes async `analyze`, `compile`, `input_files`, `explain`, `resolve_type`, and `execute` sharing option capture, authorization, cleanup, and structured diagnostics (with secret redaction in traces and explain output).

| Caller or Request                                                                                                                                                                                                                                                                                                   | Required Behavior                                                                                                                                                                                                                                                                                                                                |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| [Connect execution](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-spark-connect/src/service/plan_executor.rs) and [config manager](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-spark-connect/src/service/config_manager.rs) | Separate relation/command dispatch, streaming starts, writes, temp views, checkpoints, schemas, cancellation, metrics, function rebuilds, and timezone sync.                                                                                                                                                                                     |
| [Flight SQL](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-flight/src/service.rs)                                                                                                                                                                                        | Classify by `PlanRoot`. Preserve eager command execution, stored results, query streams, and ticket lifetime without re-running commands on ticket fetch.                                                                                                                                                                                        |
| [AnalyzePlan](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-spark-connect/src/service/plan_analyzer.rs) `IsLocal` / `IsStreaming`                                                                                                                                        | Syntax-only (no I/O). Commands are local and nonstreaming. Check relational input roles including CTEs, references, and grouped-map initial inputs.                                                                                                                                                                                              |
| `Schema` / `TreeString`                                                                                                                                                                                                                                                                                             | Run the same analysis used for execution (including CTEs and function rewrites). Return visible names, metadata, nullability, and depth-bounded trees.                                                                                                                                                                                           |
| `InputFiles`                                                                                                                                                                                                                                                                                                        | Inspect surviving scans after logical optimization using read-only listing before metadata/format rewrites, following [input_files.rs](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-data-source/src/listing/input_files.rs).                                                                         |
| `DdlParse`, `JsonToDdl`, `SparkVersion`                                                                                                                                                                                                                                                                             | Share the type codec and configured defaults independently of execution.                                                                                                                                                                                                                                                                         |
| `SameSemantics`, `SemanticHash`                                                                                                                                                                                                                                                                                     | Proposed additions over analyzed plans (currently unimplemented). Specify and test Spark compatibility before enabling.                                                                                                                                                                                                                          |
| `Persist`, `Unpersist`, `GetStorageLevel`                                                                                                                                                                                                                                                                           | Preserve current no-op/placeholder behavior until a dedicated cache lifecycle is implemented.                                                                                                                                                                                                                                                    |
| [EXPLAIN](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-plan/src/explain.rs)                                                                                                                                                                                             | Support all modes (`simple`, `extended`, `cost`, `formatted`, `verbose`, `codegen`, `analyze`) by rendering snapshots captured from one run without re-optimizing or executing effects (except explicit `analyze`). Show choices under operators in physical output, keep estimates separate from exact facts, and release leases on every exit. |

### EXPLAIN Across Attempts

Keep the common prefix of plan snapshots captured before speculation. The schedule records subsequent snapshots in a buffer per `ScopeId`, including across suspension. Retiring an attempt drops its buffer and all nested speculative buffers immediately, even if no further request is issued. Keep the accepted candidate while trying a restriction in a child scope. On a decline, discard only the child records. On success, replace the affected records with the selected alternative.

Render the common prefix and the selected records in schedule order from that single run. If an explain mode reports a terminal planning error, keep the records leading to that diagnostic. Never include a discarded attempt in the rendered plan. These portable snapshots require no live bindings after [the driver finishes](#driving-external-work). Explicit `EXPLAIN ANALYZE` retains the execution lease until execution and metric collection finish.

## 10. Coverage and Verification Gates

### Machine-Readable Coverage Inventory

At migration start, freeze a machine-readable inventory from `v0.8.0` covering every legacy input variant (`QueryNode`, `CommandNode`, `Expr`, `DataType`, `Literal`, and nested slots via exhaustive matches with no wildcards), every registered analyzer/logical/physical rule occurrence (with feature flags on and off, plus out-of-band work like CTE restarts, metadata shortcuts, range planning, and cluster rewrites), every operator family and strategy variant, and every public entry point. Each entry tracks owner, feature guard, order constraints, proof/external contract, test case, and disposition (`implemented`, `intentionally unsupported`, or `pending`—blocking retirement).

Enforce crate dependency checks in CI. Reject analyzer/optimizer cross-dependencies, engine-to-service/backend edges, and dependencies from the backend or execution crates on the analyzer, optimizer, engine, or service. Check that worker execution uses the admitted fragment without catalog lookup or query replanning.

### Test Layers

Keep user-visible execution and Arrow checks in [the BDD and Python suites](https://github.com/lakehq/sail/tree/2880211d67f8e95eba23636080d06e23dcc3efb7/python/pysail/tests/_dev) (including [correlated scalar cases](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/python/pysail/tests/_dev/spark/features/correlated_queries.feature)), SQL/plan regressions in [sail-gold-test](https://github.com/lakehq/sail/tree/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-gold-test), and compact pure utilities in Rust tests.

| Layer                    | Acceptance Scope                                                                                                                                                                                |
| ------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Core utilities           | Invalid indices/cycles, shadowing, duplicate names, binder remapping, compaction, invalid exchanges, and malformed manifests                                                                    |
| Analyzer and optimizer   | Snapshot parity against fixtures, gold tests, and Spark (self-join, hidden `ORDER BY`, correlated cardinality, null-aware anti, volatile CTEs, grouping sets)                                   |
| Engine                   | Replay the [three-batch example](#example-across-three-request-batches), empty traversal, failed siblings, invalid batches, no-progress feedback, shared budget exhaustion, zero-round lowering |
| Service                  | Concurrent lookups, cancellation, auxiliary queries, lease cleanup, verifying ordinary `EXPLAIN` never submits jobs                                                                             |
| Backend                  | Statement/fragment admission parity with core predicates, local/worker bindings, range instantiation, expired leases, missing kernels                                                           |
| Providers                | Exact vs. inexact filtering and downgrade across nulls, float edge cases, collations, schema evolution, pins, deletion vectors, and positional deletes                                          |
| Physical and distributed | Single-task, local, and local-cluster parity for offsets, ties, partitioning, writers, file metadata, empty builds with failing probes, spill, retries, commits                                 |
| Effects and flow         | Failure before/after commit, duplicate attempts, cancellation, stale handles, ordered flow markers, retractions, bounded collection                                                             |
| Performance              | Planning time, memory, node growth, stage count, scan work, and execution time on nested plans, repeated views, TPC-H, and TPC-DS                                                               |

Differential harnesses must record seeds, world settings, snapshots, and traces to shrink and replay failures, never shadow-executing live writes or effectful UDFs. Compare deterministic unordered outputs by exact multiplicities, ordered outputs by tie policy, nondeterministic outputs by source admissibility, and errors by class and observable prefix.

### Contract Correspondence and Boundary Checks

- **Type-level evidence and authority:** verify `Plan`/`Plan<Initial>` admission, single blanket `Satisfies` impl across crates, private `Assume<K>`, compile failures for missing evidence, forged plans/continuations/`DispatchPlan`, unchecked retagging, and direct field access outside `sail-plan-engine::schedule`.
- **Macro expansion and predicates:** snapshot-test unit and stateful `#[rule]` expansions, verify canonical `::sail_plan_core` resolution under shadowing, test compile failures for invalid clauses/overlaps/missing methods, verify single invocation with no production predicate scans, and mutation-test all four `PrimitiveRule` Boolean functions.
- **Combinators:** verify `Then`, `Optional`, and `FixedPoint` evidence intersection, reentry checks, `Skippable` enforcement (rejecting `Optional<LowerSubqueries>`), early stability, fuel exhaustion, and unchanged-path behavior.
- **Construction, resources, and fragments:** test branching construction across suspension, atomic error rollback, single-flight concurrent snapshot pinning (including mid-acquisition commit and cancellation), colliding-index imports, two-shuffle fragment round-trips, contract-only routing expressions (such as `Hash(a + b)`), zero DataFusion payloads on the wire, and separation of `ImplementationsSelected` vs. `RequirementsMet` across all join build sides.
- **Function coverage.** Inventory surface mappings and primitive versions separately. Check duplicate keys and missing factories. Test UDF shadowing, replacement during execution, and local/cluster parity for catalog and inline UDFs. Compare inferred fields and kernel outputs across nulls, constants, metadata, and lazy error cases. Test native Parquet field access and async integration.
- **Function validity.** Check canonical resolution after coercion, remapping across arenas, and reconstruction when only nullability or a known constant changes. Reject forged fields, effects, and stale primitive versions at statement and worker admission. Exercise an opaque contract in the first linked Lean extraction.
- **Schedule boundaries:** reject forged or reused slots at compile time. Test a stale slot against a valid later batch at the same index, zero loop allowance, repeated suspensions within one iteration, and a synchronous retry that hits the local limit with statement budget left.
- **Speculative attempts:** exercise the empty CTE fallback, a failing conservative retry, and fatal diagnostics with no retry. Check that a declined attempt followed directly by completion leaves no rejected `EXPLAIN` records or leaked leases, including for outputs without a dispatch manifest.
- **Schedule size:** measure waiting-state size, stack use, Rust compile time, and extraction cost on a full schedule with nested branches. Check that a summary cannot expose a missing input fact.

### Formal Verification Gates

Start with a minimal linked extraction across all four crates (for example, `TypeCoercion` followed by `SimplifyPredicates` inside `Optional`/`FixedPoint` via `Plan::apply`, plus `append`, checked resource import, and a shared `ExchangeWrite` with two reads). Include a schedule that suspends inside a branch, retains a completed sibling, and retries from a typed checkpoint. Run extraction in dependency order in CI:

```bash
for scenario in plan-core plan-analyzer plan-optimizer plan-engine
do
  env PYO3_PYTHON="$PWD"/.venvs/default/bin/python cargo hax extract --locked "$scenario" || exit 1
done
lake build PlanCore PlanAnalyzer PlanOptimizer PlanEngine
lake build
```

Validate generated diffs and provider manifests so consumers cannot redeclare provider types or silently drop mappings. Reject proof holes and unreviewed axioms via `#print axioms`, maintain explicit negative counterexample witnesses (nonempty scan to empty result, unsorted scan discharging a sort, swapped bindings, dropped commit), and track implementation, differential parity, and formal coverage separately.

## 11. Migration and Acceptance

Bootstrap incrementally: land `PlanGraph`, compaction, evidence traits, and private engine admission first, then validate the first macro rules (`TypeCoercion`, `SimplifyPredicates`) with linked Lean extraction before porting broader rule sets. Deliver a complete vertical slice early—a single scan, nullable filter, projection, and limit covering exact and inexact providers, distributed reads, residual rewrites, and a failing validation case—then expand by operator family. Keep temporary bridges in `sail-plan-service/src/migration/` (resolving the same backend leases as the final path) until each milestone clears its exit criteria.

| Milestone                           | Scope and Temporary Boundary                                                                                                                                                                                                                   | Exit Condition                                                                                                                                      |
| ----------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1. Graph and analysis               | `PlanGraph`, `PlanResources`, `ResourceRegistry`, `#[rule]` macro, constraints, `StatementContext`, resumable computation driver, linked extraction, planner switch, `from_legacy_plan`, and temporary `to_logical_plan` for legacy execution. | `AnalyzePlan`, diagnostics, schema, views, resource cleanup, and the first linked proof bridge agree on the supported subset.                       |
| 2. Logical rules                    | Mandatory `LowerSubqueries`, `FixedPoint` over `Then`/`Optional` skippable rules, CTE restart coordinator, and bypassing duplicate DataFusion logical passes.                                                                                  | `Decorrelated` holds even with zero rounds. Rule inventory, contract checks, and intermediate fixtures pass. No optimizer runs twice.               |
| 3. Preparation and physical choices | Async preparation in `sail-plan-service`, optimizer search/proposal replay, streaming, metadata shortcuts, `Optional<JoinReorder>`, enforcement, binding, and temporary `to_execution_plan`.                                                   | Lower only validated strategies with separate selection/requirement/binding evidence. Delete `to_logical_plan`.                                     |
| 4. Exchanges and worker execution   | Cluster rules, `ExchangeWrite`/`ExchangeRead`, range parameters, `PlanFragment` extraction into `JobGraph`, Sail worker protocol, and task-local DataFusion lowering.                                                                          | Planning, scheduling, and transport use Sail types only. Local/cluster parity, failure injection, and proof gates pass. Delete `to_execution_plan`. |
| 5. Direct ingestion and retirement  | Direct `PlanGraph` ingestion for SQL, Connect, and Flight. Complete coverage inventory, flip default with rollback window, and remove legacy mode.                                                                                             | Zero pending baseline paths, deployment/rollback verified, and dependency checks find no legacy plan consumers.                                     |

**Coexistence.** Select the planner once per statement before issuing external work. Never retry a partially executed statement on the other planner. For shared global views during rollout, use a versioned catalog envelope that preserves captured bindings and providers across modes and rollback.

**Retirement checklist.**

1. Extract non-plan uses of `sail-common::spec` (catalog column changes, create modes, snapshot operations, Spark interval/UDT metadata, wire discriminants like `PySparkUdfType`, and stored schemas) before deleting `spec`.
2. Retire legacy `sail-plan`, `sail-logical-plan`, `sail-logical-optimizer`, and `sail-physical-optimizer` once all consumers migrate and the rollback window closes.
3. Remove format-local planning callbacks, legacy stored views, old job rewrites, and the legacy physical extension codec after all live views and workers migrate or expire.
4. Delete `sail-plan-service/src/migration/` and the `optimizer.planner` switch while retaining the coverage inventory, negative witnesses, reference model, and proof gates as permanent CI checks.
