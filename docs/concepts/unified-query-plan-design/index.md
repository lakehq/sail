---
title: Unified Query Plan Design
rank: 3
---

# Unified Query Plan Design

**Design proposal.** The compatibility baseline is Sail at `415a15dba` with DataFusion 56. The new types,
rules and proof targets below describe the proposed implementation. [Section 8](#_8-semantics-and-verification)
contains four standalone Lean examples covering refinement, residual filtering, primitive contracts and
structural evidence. Verification of the Rust implementation remains a delivery requirement.

| Start Here                                             | Continue With                                                                                                                                              |
| ------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [Worked Query](#a-query-through-the-compiler)          | [Ownership and Layout](#_2-ownership-and-file-layout) · [Graph Invariants](#_3-graph-identity-and-rule-contracts) · [Plan Language](#_4-the-plan-language) |
| [Analysis](#_5-analysis-and-external-work)             | [Optimization and Preparation](#_6-logical-optimization-and-preparation) · [Physical Planning](#_7-physical-planning-and-execution)                        |
| [Semantics and Proofs](#_8-semantics-and-verification) | [Public APIs](#_9-public-apis-and-diagnostics) · [Coverage Gates](#_10-coverage-and-verification-gates) · [Migration](#_11-migration-and-acceptance)       |

## 1. One Representation from Syntax to Tasks

Sail currently resolves [the query specification](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-common/src/spec/plan.rs) into DataFusion
logical plans, rewrites them in several crates, builds physical plans in
[the session planner](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-session/src/planner.rs) and rewrites those plans again in
[the job planner](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-execution/src/job_graph/planner.rs). Each boundary can lose information. A
duplicate display name has to survive schema conversion, a writer needs to know which sort the user requested,
and a distributed join needs to know whether it can repeat its build input.

Use **one immutable `Plan<C>`** for a statement. `C` records independent facts established by the last rule or
carried through it from earlier rules. A consumer asks for exactly the facts it uses. For example, type
coercion needs resolved columns, resolved functions and desugared syntax. A rewrite that introduces new
columns can preserve typing while invalidating physical slots. A predicate simplifier can carry forward
evidence about prepared sources without requiring a prepared source as input. A fact omitted from both output
lists becomes statically unknown. A successful `plan.apply(&rule)` returns `Plan<After<R, C>>` for a rule
of type `R`. The engine owns these calls. A rule declares its contract once and implements `Provides<C, K>`
for each output fact. One core implementation exposes these facts as `After<R, C>: Satisfies<K>`.
`Then<A, B>` composes rules in order.
`Optional<R>` and `FixedPoint<R>` retain only facts supported by both unchanged and transformed paths.
Each typed call adds one outer layer regardless of the number of inner steps.

At ingress, `Plan` means `Plan<Initial>`. Its graph has passed storage checks. Rules establish any additional
facts a consumer needs.

`PlanGraph` keeps source definitions, function definitions and snapshot descriptions in
[`PlanResources`](#portable-resources-and-their-uses). Once the engine imports answers from planning
services, rules can analyze and optimize the graph without an open provider. The backend keeps live
objects in a statement-scoped
[`ResourceRegistry`](#statement-resource-registry). Execution requires authorized bindings to those objects.

Analysis, optimization and preparation name work in the schedule. They confer no evidence. Each transformation
publishes a snapshot in the same graph language. Preserve user intent separately from the chosen algorithm,
identify columns independently of names and positions, and make all execution dependencies explicit before
issuing tasks.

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

[Rule declarations and their expansion](#one-declaration-per-rule) define the Rust interface.
[Verification](#from-rust-contracts-to-lean) uses the same declarations through the existing extraction
workflow.

| Decision                            | Owner                                   | Result                                                               |
| ----------------------------------- | --------------------------------------- | -------------------------------------------------------------------- |
| How is a statement represented?     | `sail-plan-core`                        | Graph, canonical predicates, contracts and combinators               |
| What does a request mean?           | `sail-plan-analyzer`                    | Resolved fields, functions, scopes, errors and effects               |
| Which rewrites are legal?           | `sail-plan-optimizer`                   | Rules with explicit guards and proof obligations                     |
| Which legal alternative is cheaper? | `sail-plan-optimizer`                   | A search proposal for independent validation and replay              |
| What runs where?                    | `sail-plan-optimizer`                   | Algorithms, layout, bindings, exchanges and placement                |
| Which rules run and when?           | `sail-plan-engine`                      | Typed plans, rule schedules, requests, responses and restarts        |
| Who fulfills requests?              | `sail-plan-service`                     | Asynchronous APIs, external calls and the engine loop                |
| What stays live?                    | `sail-plan-backend`                     | Execution interfaces, leases, resource bindings and kernel factories |
| How does a task run?                | `sail-execution` and registered kernels | Streams, transport, resource management and metrics                  |

The planning API, explain output, catalog storage and worker protocol use Sail types. Physical rules
optimize [explicit exchanges](#exchanges-in-the-physical-plan) in one connected graph. The distributed
execution driver [extracts fragments](#from-exchanges-to-jobgraph) for `JobGraph`. The DataFusion backend
builds an `ExecutionPlan` inside each task from its validated fragment. Keep DataFusion plans out of
planning, scheduling and interchange. No later rule may inspect an execution tree to rediscover a sort,
choose a join, change a projection or place a commit.

### A Query through the Compiler

```sql
SELECT l.k AS k, r.k AS k
FROM t AS l JOIN t AS r ON l.k = r.k
WHERE l.v > 0
ORDER BY l.k
LIMIT 2 OFFSET 1
```

1. **Ingestion** retains two source occurrences, the qualified paths, two aliases, global order, skip and
   fetch. The two output names are legal.
2. **Analysis** asks the planning services to pin one table version. The two scan sites share a `SourceId` and
   `SnapshotId` but introduce fresh bindings. In a compact notation the left has
   `[k#1, v#2]` and the right `[k#3, v#4]`. The join compares `#1` and `#3`. The projection emits
   `[k#5 ← #1, k#6 ← #3]` and the sort reads `#5`. An unqualified ambiguous reference would have failed during
   resolution.
3. **Logical optimization** can simplify a predicate while preserving the known bindings. It pushes the left
   predicate toward the scan and drops unused `#4`. Preserve duplicate matches. A self-join is not evidence of
   uniqueness.
4. **Preparation** derives two read projections from the shared base schema. If row-group pruning is inexact,
   read `#2`, apply the
   residual and only then drop `#2`. The right scan can read just its first column.
5. **Physical planning** sets `Join.strategy` to a partitioned hash join over the resolved keys. The choice
   can be legal while the scans still lack compatible routing. Enforcement inserts exchanges where needed. A
   local top three followed by an ordered merge and a single global slice is legal for these keys. Pushing
   `OFFSET 1` into every partition is incorrect.
6. **Binding** maps both key expressions to index zero on **different ports**, projects from the combined row
   and keeps both public names. For unpartitioned inputs, `ExchangeWrite` and `ExchangeRead` pairs
   describe both hash shuffles and the gather. The ordered merge remains explicit. Each worker receives
   only its own fragment and task bindings.

For left keys `[1, 1, 2]` with positive values and identical right keys, the sorted join has four `(1, 1)`
rows and one `(2, 2)`. The result contains two `(1, 1)` rows. This example exercises identity, multiplicity,
pruning and ordering in a single regression test.

## 2. Ownership and File Layout

Use six planning crates and a separate compile-time macro crate. Each arrow points from a consumer to
its dependencies. These are the new interfaces. Keep the legacy `sail-plan` unchanged during coexistence.

```text
sail-spark-connect / sail-flight  → sail-session, sail-plan-service
sail-session                      → sail-plan-service (server only), sail-execution, formats, sail-plan-backend
sail-plan-service                 → sail-plan-engine, sail-plan-optimizer (search), sail-plan-backend,
                                    sail-plan-core, sail-sql-analyzer, sail-catalog, formats
sail-plan-engine                  → sail-plan-core, sail-plan-analyzer, sail-plan-optimizer
sail-plan-analyzer                → sail-plan-core, sail-plan-macros (compile time)
sail-plan-optimizer               → sail-plan-core, sail-plan-macros (compile time)
sail-execution                    → sail-plan-backend, sail-plan-core
formats / sail-physical-plan      → sail-plan-backend, sail-common-datafusion, sail-plan-core
sail-plan-backend                 → sail-plan-core, sail-common-datafusion, Arrow, kernel APIs
sail-catalog / sail-sql-analyzer  → sail-plan-core
sail-plan-core                    → Rust core and alloc
sail-plan-macros                  → proc-macro parsing and quoting libraries
```

The core defines the graph, shared constraints, evidence, rule traits and combinators. The analyzer
and optimizer each declare rules and contracts beside their implementations. They depend independently
on the core. The pure engine owns `Plan` and composes concrete rules in authorized schedules. It can
start, suspend, resume and restart a compilation using only owned data. It can be extracted independently
of the service and backend.

The service runs the asynchronous loop. It fulfills engine requests through catalogs, providers, function
registries and auxiliary jobs. For search requests it calls the optimizer and returns proposals to the
engine for checked replay. The service passes a completed graph to the backend for admission and
resource binding.
Neither the engine nor the backend depends on the other.

The backend defines execution interfaces and constructs kernels. `sail-execution` implements the backend
`JobRunner` interface. Its distributed execution driver schedules tasks and coordinates commits. Format
and kernel crates register implementations against backend interfaces. Keep lower-level access leases
and snapshot pins in `sail-common-datafusion`.

`sail-session` manages settings, session lifetime and component assembly. On the server it selects the
planner and injects the job runner and factories into the service. Worker sessions assemble only execution
components. A worker can use the backend without linking the service, engine, analyzer or optimizer.
The SQL front end and catalog can construct or store portable graphs using only the core planning types.

### Proposed Rust Modules

Each directory uses `mod.rs` for its public surface and orchestration. Each leaf below denotes a `.rs` file.
Keep constructors, validation and interpretation separate. Use the same noun for the same concept across
crates.

```text
crates/sail-plan-macros/
  Cargo.toml                      proc-macro = true
  src/
    lib.rs                        rule attribute entry point
    parse.rs                      rule struct, method identifier and three constraint lists
    expand.rs                     Rule, PrimitiveRule, Applicable, Provides and Carries
  tests/
    expansion.rs                  primitive rule and structural composition fixtures
    compilation/                  positive and negative compilation fixtures

crates/sail-plan-core/src/
  lib.rs                          graph, constraints, rule interfaces and errors
  error.rs                        ErrorClass, Diagnostic, ResourceLimit
  options.rs                      SemanticOptions and PlanningOptions
  graph/
    mod.rs                        PlanGraph, PlanRoot, Relation
    identity.rs                   RelationId, CommandId, ExpressionId and other graph identifiers
    symbol.rs                     SymbolTable, Identifier, ObjectName
    data_type.rs  value.rs        Field, DataType, Layout, TypedValue, ValueStore
    schema.rs     function.rs     Attribute, OutputSchema, FunctionCall, Effects
    expression.rs slots.rs        Expression, ColumnReference, CallArgument, WindowSpecification
    operator/
      mod.rs                      Operator and its exhaustive edge enumeration
      join.rs                     Join, JoinPredicate, JoinStrategy, HashJoin
      aggregate.rs                Aggregate, AggregateMode, AggregateStrategy
      sort.rs                     Sort, SortScope, SortStrategy
      relational.rs               Filter, Project and other relational operators
      scan.rs       window.rs     exchange.rs     binding.rs      partition.rs
      streaming.rs  extension.rs  syntax.rs
    command/
      mod.rs                      Command, command inputs and results
      catalog.rs    write.rs      procedure.rs    session.rs
    resources/
      mod.rs                      PlanResources and checked lookups
      source.rs                   SourceId, SourceKey, SourceDefinition
      function.rs                 FunctionId, FunctionKey, FunctionDefinition
      snapshot.rs                 SnapshotId, SnapshotKey, SnapshotDescription
      import.rs                   typed remapping and reachable resource import
    fragment.rs                   PlanFragment, FragmentInputId, port contracts and checked extraction
    construction.rs               leaf initialization, append, operator methods and root selection
    import.rs     compact.rs      rebase, rebind and compact on publication
  rule/
    mod.rs                        Rule, PrimitiveRule, Applicable and Skippable
    evidence.rs                   Constraint, Provides, Satisfies, Carries, Initial and After
    combinator/
      mod.rs                      combinator exports
      then.rs                     Then, private Assume and sequential evidence
      optional.rs   fixed_point.rs
      stability.rs                canonical comparison for early termination
  constraint/
    mod.rs                        re-export individual predicate types
    syntax.rs     scope.rs        types.rs        resources.rs
    physical.rs   strategies.rs   bindings.rs     exchange.rs     effects.rs
  boundary/
    mod.rs        ingress.rs      ports.rs        manifest.rs
  properties/
    mod.rs        equivalence.rs  ordering.rs     distribution.rs
    effects.rs    statistics.rs   requirements.rs
  rewrite/
    mod.rs        walk.rs         rebuild.rs      canonical.rs
  evaluation/
    mod.rs        expression.rs   comparison.rs   relational.rs
    join.rs       aggregate.rs    window.rs       binding.rs

crates/sail-plan-analyzer/src/
  lib.rs                          analysis rules and their contracts
  analyze/
    mod.rs        parameters.rs   relations.rs    views.rs
    scope.rs      missing_input.rs functions.rs   coercion.rs
    projection.rs grouping.rs     joins.rs        set_operation.rs
    subquery.rs   window.rs       generator.rs    common_table_expression.rs
    metadata.rs   dataframe.rs    command.rs      user_defined_function.rs

crates/sail-plan-optimizer/src/
  lib.rs                          lowering, optimization, preparation and physical rules
  optimize/
    mod.rs        simplify.rs     decorrelate.rs  subquery.rs
    joins.rs      projection.rs   predicate.rs    limit.rs
    aggregate.rs  sorts.rs        expressions.rs  common_table_expression.rs
  prepare/
    mod.rs        metadata.rs     scan.rs         write.rs
    fragment.rs   streaming.rs
  physical/
    mod.rs        select.rs       join_order.rs   join_strategy.rs
    aggregate.rs  sort.rs         window.rs       file_metadata.rs writer.rs
    enforce.rs    scan_groups.rs  projection.rs   top_k.rs
    partition.rs  range.rs        dynamic_filter.rs common_table_expression.rs
    cluster.rs    exchange.rs     bind.rs
    proposals.rs                  validate and replay proposed alternatives
  search/                         untrusted candidate generation
    mod.rs        join_order.rs   cardinality.rs  cost.rs        scan_groups.rs

crates/sail-plan-engine/src/
  lib.rs                          pure start and resume, Operation, Step and Output
  request.rs      response.rs     portable Request and Response
  budget.rs                       Budget and work accounting
  schedule/
    mod.rs                        Plan<C = Initial>, private from_graph and apply
    ingress.rs    analysis.rs     logical.rs      preparation.rs  physical.rs
    worklist.rs   restart.rs      queue management and bounded restarts
    continuation.rs               opaque Continuation and checked resumption
    dispatch.rs                   typed consumer and portable DispatchPlan

crates/sail-plan-service/src/
  lib.rs                          public asynchronous planning API
  compile.rs                      capture context, run engine loop and hand off results
  execute.rs                      submit admitted statements to JobRunner
  explain.rs      configuration.rs diagnostics.rs
  services/
    mod.rs        catalog.rs      source.rs       function.rs     format.rs
    python.rs     auxiliary.rs    checkpoint.rs   cache.rs        search.rs
  migration/                      temporary adapters, deleted at cutover
    mod.rs        from_legacy_plan.rs   to_logical_plan.rs   to_execution_plan.rs

crates/sail-plan-backend/src/
  lib.rs          format.rs       payload.rs
  job.rs                          JobRunner and JobService
  admission/
    mod.rs                        CompiledStatement and checked task construction
    statement.rs  range.rs        worker.rs
  datafusion.rs                   build task-local ExecutionPlan from a validated fragment
  registry/
    mod.rs                        ResourceRegistry and StatementLease
    snapshot.rs                   SnapshotAcquisitionKey and concurrent pin acquisition
    manifest.rs   materialize.rs  check portable requirements and bind resources
  arrow/
    mod.rs        schema.rs       value.rs        expression.rs
  kernel/
    mod.rs        input.rs        relational.rs   join.rs        aggregate.rs
    sort.rs       window.rs       function.rs     feedback.rs     metrics.rs

crates/sail-execution/src/
  job_graph/                      construct JobGraph and schedule fragments
    mod.rs        schedule.rs     exchange.rs     range.rs
  proto/                          existing wire protocol module
    mod.rs        fragment.rs     payload.rs      codec.rs      (legacy codec)
```

Keep each operator and its strategy data together in the core. For example, `graph/operator/join.rs`
defines which choices can be represented and `constraint/strategies.rs` checks their legality. In the
optimizer, `physical/join_strategy.rs` declares the selector and implements it, and `physical/enforce.rs`
plans operations to meet input properties. The backend instantiates the selected kernel in
`kernel/join.rs`. Follow the same split for aggregation and sorting.

Expose planning through `sail-plan-service`. Keep the existing `sail-physical-plan` name during
migration to avoid churn, with only kernel implementations left at the end. Move the shared `Range` and `ShowStringFormat`
definitions out of `sail-logical-plan` first. [Section 11](#_11-migration-and-acceptance) lists the remaining
retirement checks.

### Naming and API Discipline

- Use **plan** for the statement and **graph** for its storage. Avoid the term “IR” in code, including module
  paths, type names, comments and diagnostics. For example, `graph/expression.rs` defines `Expression` and
  `ColumnReference`.
- Spell out domain terms in types, variants, fields, functions, local variables, modules and files. Use
  `Specification`, `Expression`, `Attribute` and `Reference` in place of `Spec`, `Expr`, `Attr` and `Ref`.
  Prefer a precise role when one is available, such as `FunctionDefinition` or `SnapshotDescription`. Apply
  the same vocabulary to macro output and handwritten Lean definitions.
- Use `Id` for identity types such as `RelationId` and `AttributeId`. Keep `Identifier` for SQL names, such
  as the column names in a `USING` clause.
- Keep exact spellings when referring to existing source symbols, wire fields and tool-generated paths. For
  example, the migration adapter translates the legacy `Expr` into `Expression`. Reserve `plan_id` for the
  incoming Connect field. Conventional generic parameters such as `C` and `K` are fine.
- `Plan<C>` is an immutable snapshot with static evidence. Construct and edit an owned `PlanGraph` directly.
  Use `RelationId`, `CommandId` and `ExpressionId` for relations, commands and expressions. Use
  `AttributeId` for a binding, `InputSlot` for a physical position and `SiteId` for a single use.
- Name operators after the operation (`Join`), physical choices after the implementation
  (`JoinStrategy::Hash`), rule functions after a transformation (`select_join_strategy`) and predicates after
  a fact (`can_share`).
- Keep the extracted part first order. Prefer closed enums, checked indices, explicit state and finite loops.
  Keep async runtimes, dynamic dispatch, live handles, cost arithmetic, serialization and display code in
  adapters. Introduce extraction restrictions only where the pinned tools need them.

## 3. Graph, Identity and Rule Contracts

### Snapshots and Construction

The Rust excerpts specify interfaces. Implementation details such as error conversions and derives are
omitted.

```rust
// sail-plan-core, re-exported by sail-plan-engine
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
        Ok(Self {
            graph,
            evidence: PhantomData,
        })
    }
}

impl<C> Plan<C> {
    pub fn graph(&self) -> &PlanGraph {
        &self.graph
    }

    pub fn into_graph(self) -> PlanGraph {
        self.graph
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

impl PlanGraph {
    pub fn resources(&self) -> &PlanResources {
        &self.resources
    }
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

Re-export `Plan` and `Initial` from `sail-plan-engine`. The private `schedule` module owns the fields
and constructors of `Plan<C>`. The checked constructor `Plan::from_graph` returns `Plan<Initial>`, also
written `Plan`. Use `Plan<C>` for a generic consumer. The invariant phantom parameter prevents changing
the evidence type through subtyping. Graph construction in the core gives no access to these fields.

`Initial` is a zero-sized marker that satisfies no canonical constraint. It records no static facts beyond
the storage invariants shared by every plan. Even a fully resolved graph enters with this type. The marker
makes no claim about how much analysis has run and introduces no phase hierarchy.

The core exposes checked graph construction, traversal, storage validation and compaction to other
crates. Keep raw arena mutation private. Front ends, importers and deserializers validate input and
pass a `PlanGraph` to the engine for planning. Execution fragments go directly to the backend. Never
deserialize evidence or accept a wire claim about which constraints hold. An ingress rule with `requires()` can check
additional properties and establish them on success. Moving out the graph loses its evidence. A caller cannot
retag the graph by selecting a different type argument for the constructor.

`Resolvable<T, U>` holds a decision and, where needed, its prior syntax. For example, `Limit` has a pending
skip expression and a resolved `u64` skip, a resolved `Option<u64>` fetch, and a separate physical choice of
scope. `None` means no fetch. `Sort` stores user intent (`Global` or `WithinPartitions`) at ingestion. Its
implementation may use a local sort plus merge. Required sorts carry the requesting operator as provenance.

`Relation` holds the operator, output and origin. Each operator owns the decisions specific to it. A `Join`
stores its condition and strategy in separate fields. Analysis can settle the condition while the strategy is
pending. A later rule can replace the strategy without rebuilding the predicate. A `Filter` needs only its
input and predicate. Rust rules out assigning a sort strategy to a join or attaching a strategy to a filter.

**Representation safety** is intrinsic to graph storage. Check the root kind, lengths and all identifiers on
untrusted ingress before indexing. Every structural edge decreases a single rank computed by a checked
topological traversal of tagged objects. This includes commands inside `Explain`, relation inputs, expression
subqueries, windows, defaults, pushed filters, extension inputs, range samples, portable resource definitions
and type/value children. Follow `ExchangeRead.exchange` to its `ExchangeWrite` and then
to the producer input. A fragment `Input` is a leaf checked against its declared port. Lexical references
to a CTE, work table, lambda, scalar result or outer row are uses of binders, never structural back edges.
Prove that graph construction, compaction and internal transformations preserve these storage invariants.
Express dominance, arity, scope and typing as separate semantic obligations. Reject ordinary binding cycles. A recursive work table, if enabled, can see only its
enclosing recursive term.

### Building a Relation on an Owned Graph

Start with a valid root. A leaf constructor such as `PlanGraph::from_scan` takes the statement context and
self-contained source syntax, initializes the first scan and returns the graph and its `RelationId`. Share the
scan initialization with `scan`. The constructor bootstraps the first relation without an empty graph or a
sentinel identifier. Other starting points include `Values` and commands without relation inputs.

Each operator method on `PlanGraph` appends one `Relation` and returns `PlanResult<RelationId>`. Pass
input relations explicitly by `RelationId` in port order. Leaves take no inputs. The root records the
current result. It never supplies an implicit operand.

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

    pub fn filter(
        &mut self,
        input: RelationId,
        predicate: ExpressionId,
    ) -> PlanResult<RelationId> {
        self.append(Operator::Filter(Filter { input, predicate }))
    }

    pub fn select_relation_root(&mut self, id: RelationId) -> PlanResult<()> {
        self.check_relation(id)?;
        self.root = PlanRoot::Relation(id);
        Ok(())
    }
}
```

`prepare_relation` borrows the graph immutably. Check input edges, graph limits and structural restrictions,
then derive the origin. Use `Pending(())` for unresolved output. For a resolved operator, derive and
justify its output schema before insertion. Convert capacity and index errors to planning diagnostics.
Finish all fallible work before the push. On error the old root and relation sequence survive. Adding an
expression, type, value or resource leaves the root unchanged.

Here each filter tests an unresolved Boolean column. The join uses a named column shared by the two inputs.
All three column names are supplied as syntax. Allocate expression identifiers in the receiving graph.

```rust
fn filtered_join(
    context: StatementContext,
    left_source: SourceSyntax,
    right_source: SourceSyntax,
    left_flag: UnresolvedColumn,
    right_flag: UnresolvedColumn,
    key: Identifier,
) -> PlanResult<(PlanGraph, RelationId)> {
    let (mut graph, left) = PlanGraph::from_scan(context, left_source)?;
    let left_predicate = graph.column(left_flag)?;
    let left = graph.filter(left, left_predicate)?;

    let right = graph.scan(right_source)?;
    let right_predicate = graph.column(right_flag)?;
    let right = graph.filter(right, right_predicate)?;

    let condition = JoinSyntax {
        criteria: Some(JoinCriteria::Using(vec![key])),
        data_type: None,
    };
    let joined = graph.join(left, right, JoinKind::Inner, condition)?;
    Ok((graph, joined))
}
```

The right scan becomes the root while the entire left branch is temporarily unreachable. Both saved
identifiers still denote their original relations. The join connects the two branches and becomes the root.
Keep every arena prefix intact throughout construction, including across suspension. No root lookup or
second family of operator methods is needed.

Use `select_relation_root` when returning an existing relation, for example after eliminating a redundant
projection. Check membership before changing the root. For a scalar subquery, retain the outer input,
build the inner relation and store its `RelationId` in the subquery expression. Pass the outer input
explicitly to the enclosing operator or restore it if no operator is added. For a command, collect relation
inputs the same way and install `PlanRoot::Command` through checked command creation or selection. Save and
restore the enclosing root of the appropriate kind when constructing nested statements. Recheck affected
exchange contracts whenever a rewrite changes a producer or any of its readers.

Publish only after selecting the intended statement root. `Plan::from_graph` checks storage before
compacting. A rule returning a replacement graph must likewise finish compaction before claiming its
postconditions. Trace all exchange producers and auxiliary dependencies from the statement root.
Compaction can renumber identifiers, so finish pending work first and remap retained references. A published plan
offers only shared access. Consuming it with `into_graph` gives up all static evidence.

### Portable Resources and Their Uses

`PlanResources` belongs to one graph and is frozen with the published plan. Use a separate index space
for each kind of definition. Each index type lives in its own resource module. Its parent owns the lookup
methods. Expose a read-only accessor on `PlanGraph`. Allocate indices through checked insertion on the
owned graph, checking capacity before converting a length to `u32`.

```rust
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct SourceId(pub(super) u32);

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct FunctionId(pub(super) u32);

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct SnapshotId(pub(super) u32);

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
    pub signature: FunctionSignature,
    pub effects: Effects,
}

pub struct SnapshotDescription {
    pub source: SourceId,
    pub key: SnapshotKey,
    pub metadata: SnapshotMetadata,
}

impl PlanResources {
    pub fn source(&self, id: SourceId) -> Option<&SourceDefinition> {
        self.sources.get(usize::try_from(id.0).ok()?)
    }

    pub fn function(&self, id: FunctionId) -> Option<&FunctionDefinition> {
        self.functions.get(usize::try_from(id.0).ok()?)
    }

    pub fn snapshot_for(
        &self,
        source: SourceId,
        id: SnapshotId,
    ) -> Option<&SnapshotDescription> {
        self.source(source)?;
        let snapshot = self.snapshots.get(usize::try_from(id.0).ok()?)?;
        (snapshot.source == source).then_some(snapshot)
    }
}
```

A `SourceKey` identifies the external object and provider with the relevant read options and policy. A
`SnapshotKey` identifies a concrete version or consistent read boundary for that source. Planning services use a
[separate acquisition key](#snapshot-acquisition) before it knows that version. A `FunctionKey`
identifies the implementation, version and overload, including any behavior-changing configuration. Keys must
have a portable interpretation after decoding graph-local symbols. A source schema describes base fields
without query bindings. Retain a distinct definition when a new version changes the schema, capabilities or
other retained facts. Reference the same definition for multiple snapshots only when all its facts agree.
Never intern conflicting answers under one supposedly identical version and contract.

```rust
pub struct Scan {
    pub site: SiteId,
    pub source: Resolvable<SourceId, SourceSyntax>,
    pub snapshot: Resolvable<Option<SnapshotId>, SnapshotSelector>,
    pub read: Resolvable<ScanRead>,
}

pub struct ScanRead {
    pub projection: Vec<u32>,
    pub pushdown: Vec<PredicateDecision>,
    pub residuals: Vec<ExpressionId>,
    pub layout: ReadLayout,
}

pub struct FunctionCall {
    pub site: SiteId,
    pub function: Resolvable<FunctionId, FunctionSyntax>,
    pub arguments: Vec<CallArgument>,
    pub signature: Resolvable<InstantiatedSignature>,
}

pub struct Expression {
    pub kind: ExpressionKind,
    pub field: Resolvable<Field>,
}
```

`Operator::Scan` starts with the unresolved relation or path and a snapshot selector, such as the current
version or an explicit temporal expression. Resolve the source before binding a snapshot. `Known(Some(id))`
must refer to that source. `Known(None)` is valid only for a source whose contract requires no snapshot. A
pending selector never means “read the latest version at execution.” The scan owns its read decisions.
Projection indices address the base schema. The output schema on `Relation` carries the bindings for this
occurrence.

`ExpressionKind::Call(FunctionCall)` starts with syntax for a name, inline function or other unresolved
target. On resolution, reference the selected definition by `FunctionId`. Keep the instantiated signature,
arguments and evaluation site on the call. Store the inferred field, including nullability, on the enclosing
expression. Two calls can share a definition while returning different fields for different arguments. Sharing
the definition never merges evaluations.

A failed lookup gives the boundary validator a diagnostic and makes a dependent Boolean predicate false. A
typed index prevents mixing resource kinds. Its numeric value alone cannot establish graph ownership,
freshness or authority. Only use indices with their originating graph or through an explicit remapping.

### Independent Constraints

Every constraint has one canonical Rust type and exactly one pure `Constraint::holds` implementation. It reads
only the graph, including its frozen context. No predicate reads the clock, consults a registry, performs I/O,
mutates a cache or trusts a previous marker. Each returns a Boolean on every representable input, including a
graph with unresolved decisions. Use checked lookup and fail closed if a necessary operand is absent. A
predicate may reuse helpers or other predicates without creating an implicit Rust trait implication.

```rust
// sail-plan-core
pub trait Constraint {
    fn holds(graph: &PlanGraph) -> bool;
}

pub trait Satisfies<K: Constraint> {}

pub trait Rule {
    fn apply(&self, graph: PlanGraph) -> PlanResult<PlanGraph>;

    fn then<B: Rule>(self, next: B) -> Then<Self, B>
    where
        Self: Sized,
    {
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
    fn apply<R: Applicable<C>>(
        self,
        rule: &R,
    ) -> PlanResult<Plan<After<R, C>>> {
        let graph = <R as Rule>::apply(rule, self.graph)?;
        Ok(Plan {
            graph,
            evidence: PhantomData,
        })
    }
}
```

The engine schedule has one typed rule entry point, `Plan::apply`. It consumes the input, invokes the
rule once, propagates the original diagnostic on failure and packages only a successful graph.
`Applicable<C>` has no methods. Its implementation lets Rust decide whether the call is legal from the evidence carried by the input.
`Rule` is independent of `C`. Its `then` method builds a sequence without executing it. Only
`PrimitiveRule` supplies the four static predicates. They describe every instance of a primitive type.
Structural combinators implement `Rule` directly.

The core owns the single blanket implementation of `Satisfies<K>` for `After<R, C>`. It asks whether
`R: Provides<C, K>`. The analyzer can implement `Provides<C, WellTyped>` for its local `TypeCoercion`
because the rule is the implementing type. A direct implementation of the foreign `Satisfies<WellTyped>`
for the foreign `After<TypeCoercion, C>` would violate Rust orphan rules. Each combinator likewise
implements `Provides` on its own type in the core. Rust checks `Applicable<C>` separately at the call site.
This separation permits hypothetical transfer calculations without authorizing a call.

**Authority to issue evidence.** The public traits describe computations on `PlanGraph` and facts about
types. A client can implement them for a local rule, claim `Provides<C, WellTyped>` and even derive
`After<ClientRule, C>: Satisfies<WellTyped>`. Calling that rule directly yields only a raw graph.
Only the private `Plan::apply` can attach rule evidence to a graph. The engine schedule module
and its descendants have exclusive access to plan construction and application. Audit its call sites, including the
leaves of nested combinators, against the proved rules and their allowed configurations.

Public operations select a fixed schedule and accept data such as syntax, options and typed service
answers. Never accept a caller-supplied rule, evidence type, callback that chooses a transformation or
generic schedule at an entry point that issues evidence. Keep continuation construction and resumption
inside the same boundary. A consumer can read `Plan<impl Satisfies<WellTyped> + Satisfies<ColumnsResolved>>`
without naming its producer. `into_graph` discards the evidence. Reentry requires fresh checked admission.
Use canonical core keys for every trusted requirement, even when clients define other constraints.

`After<R, C>` is the single zero-sized evidence type for successful rules. The phantom function type records
both types without owning a rule or its input evidence. It avoids inheriting `Send` and `Sync` restrictions
from either parameter. It stores no function, rule instance, configuration, or previous graph. The actual
graph must still meet its own thread-safety requirements. There is no associated output type, per-rule marker
or blanket implementation forwarding input evidence.

| Example Key               | Meaning of `holds`                                                                                                                                     |
| ------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `InputSyntaxValid`        | Frontend roles, flags, literals and input resources are legal. No injected catalog answers, exchange operators, free fragment inputs or task state.    |
| `Desugared`               | No surface-only expression, relation or command syntax remains, including placeholders and unlowered HAVING.                                           |
| `ColumnsResolved`         | Every column denotes a visible binding of its input or lexical environment. A physically bound column retains that identity.                           |
| `FunctionsResolved`       | Every call resolves by checked `FunctionId` lookup to a compatible definition and instantiated signature. Cast insertion may still be needed.          |
| `WellTyped`               | Expression and operator types, output schemas, nullability, collation and metadata agree with the typing rules.                                        |
| `SourcesPrepared`         | Every scan resolves its source and snapshot policy, has a matching snapshot when required, and has valid site-specific read decisions and typed ports. |
| `EffectsPlanned`          | Commands, writes, checkpoints and barriers have explicit dependencies and execution policies.                                                          |
| `DomainsConsistent`       | Each input domain matches its consumer, with explicit adapters for conversions.                                                                        |
| `Decorrelated`            | No outer reference or unresolved subquery evaluation remains. Scalar reads have a dominating producer.                                                 |
| `ImplementationsSelected` | Every applicable strategy and layout is resolved and locally legal for its operator. Input properties can still be outstanding.                        |
| `RequirementsMet`         | Distribution, ordering, alignment, writer choices and root requirements are discharged. Planning guards have been removed.                             |
| `ExchangesValid`          | Each read names a compatible write. Routing, placement, shared uses, blocking and parameter dependencies agree with the deployment.                    |
| `ColumnsBound`            | Every physical column read uses the correct port, index and field.                                                                                     |

The table is a vocabulary, never a sequence. For example, `ExchangesValid` permits declared range
parameters whose values will be supplied at execution. `FragmentClosed` and `ParametersBound` are
separate checks over a fragment and a bound task respectively. They are outside `Constraint::holds`
on the statement graph.

A new projection can preserve `ColumnsResolved` and drop `ColumnsBound`. Neither the number nor order of
satisfied predicates affects the plan representation.

For example, define `Desugared` and its predicate together in `sail-plan-core/src/constraint/syntax.rs`.
The three exhaustive visitors check every syntax-bearing slot in their respective arenas, including nested
command and expression payloads. The compact published graph contains only reachable entries.

```rust
pub struct Desugared;

impl Constraint for Desugared {
    fn holds(graph: &PlanGraph) -> bool {
        relations_desugared(graph)
            && expressions_desugared(graph)
            && commands_desugared(graph)
    }
}
```

Desugaring and type coercion both reference this key. Neither supplies a local definition of what counts as
desugared.

### One Declaration per Rule

For each primitive, place one `#[rule]` attribute on the **struct**. Name the transformation with `method = name`. Choose a
descriptive identifier for each rule. Implement it as an ordinary, non-generic inherent method taking `&self`
and an owned `PlanGraph` and returning `PlanResult<PlanGraph>`. The remaining clauses specify the contract
once.

| Declaration         | Generated Rust                                                                                     | Proof Obligation                                                                     |
| ------------------- | -------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------ |
| `requires(K, ...)`  | One `C: Satisfies<K>` bound per key on `Applicable<C>`, combined with `+`, and the input predicate | Assume each required predicate on the input.                                         |
| `ensures(K, ...)`   | Unconditional `Provides<C, K>` on `R` and the output predicate                                     | Prove each key on every successful result.                                           |
| `preserves(K, ...)` | `Provides<C, K>` on `R` only when `C: Satisfies<K>`, and a predicate over both graphs              | Prove for every admitted input that each such fact implies the same fact on success. |

To retain a required key, list it in `ensures`. Reserve the optional `preserves` clause for facts the rule can
run without. Every key absent from both output lists becomes statically unknown, even if the predicate remains
true. No call can recover a forgotten fact by looking through `After` at an earlier input.

The macro keeps the struct and implements `Rule`, `PrimitiveRule`, `Applicable<C>` and the declared
`Provides<C, K>` bounds on it. Its `Rule::apply` delegates to the named method once on the supplied
receiver. Only `Applicable` and `Provides` mention `C` in the expansion. The macro never implements
`Satisfies` or constructs a typed plan. Consumers state their own bounds.

Generate `Carries<K>` on the **rule** for each key in the union of `ensures` and `preserves`. This
describes what the rule maintains if present. `Satisfies<K>` on **plan evidence** describes what a caller
can use. Check iteration at the call site using the actual input and output evidence.

Generate `carries(before, after)` from that same union. It checks each implication separately. Reuse
`<Self as PrimitiveRule>::preserves` and conjoin one implication per ensured key. Suppose a rule ensures both typing
and resolved columns. An input might have typing alone. The expression
`!Self::ensures(before) || Self::ensures(after)` would then accept an output that loses typing. Pointwise
implications catch this loss. The fourth function supports unchanged paths and composition. It adds no fourth
list to the attribute.

#### Unconditional Output

`TypeCoercion` requires three facts and guarantees those three plus `WellTyped`. Keep the struct,
contract, method and `coerce_types` helper together in `sail-plan-analyzer/src/analyze/coercion.rs`.

```rust
#[rule(
    method = coerce,
    requires(ColumnsResolved, FunctionsResolved, Desugared),
    ensures(ColumnsResolved, FunctionsResolved, Desugared, WellTyped),
)]
pub struct TypeCoercion;

impl TypeCoercion {
    fn coerce(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        coerce_types(graph)
    }
}
```

The annotated struct expands as follows. The separate inherent implementation remains unchanged. Paths to the
core traits are shortened for readability.

```rust
pub struct TypeCoercion;

impl<C> Provides<C, ColumnsResolved> for TypeCoercion {}
impl<C> Provides<C, FunctionsResolved> for TypeCoercion {}
impl<C> Provides<C, Desugared> for TypeCoercion {}
impl<C> Provides<C, WellTyped> for TypeCoercion {}

impl Carries<ColumnsResolved> for TypeCoercion {}
impl Carries<FunctionsResolved> for TypeCoercion {}
impl Carries<Desugared> for TypeCoercion {}
impl Carries<WellTyped> for TypeCoercion {}

impl Rule for TypeCoercion {
    fn apply(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        Self::coerce(self, graph)
    }
}

impl PrimitiveRule for TypeCoercion {
    fn requires(graph: &PlanGraph) -> bool {
        <ColumnsResolved as Constraint>::holds(graph)
            && <FunctionsResolved as Constraint>::holds(graph)
            && <Desugared as Constraint>::holds(graph)
    }

    fn ensures(graph: &PlanGraph) -> bool {
        <ColumnsResolved as Constraint>::holds(graph)
            && <FunctionsResolved as Constraint>::holds(graph)
            && <Desugared as Constraint>::holds(graph)
            && <WellTyped as Constraint>::holds(graph)
    }

    fn preserves(_before: &PlanGraph, _after: &PlanGraph) -> bool {
        true
    }

    fn carries(before: &PlanGraph, after: &PlanGraph) -> bool {
        <Self as PrimitiveRule>::preserves(before, after)
            && (!<ColumnsResolved as Constraint>::holds(before)
                || <ColumnsResolved as Constraint>::holds(after))
            && (!<FunctionsResolved as Constraint>::holds(before)
                || <FunctionsResolved as Constraint>::holds(after))
            && (!<Desugared as Constraint>::holds(before)
                || <Desugared as Constraint>::holds(after))
            && (!<WellTyped as Constraint>::holds(before)
                || <WellTyped as Constraint>::holds(after))
    }
}

impl<C> Applicable<C> for TypeCoercion
where
    C: Satisfies<ColumnsResolved> + Satisfies<FunctionsResolved> + Satisfies<Desugared>,
{
}
```

For two different input evidence types the outputs have different types. Both supply the same four facts. In
particular, a caller that enters with `SourcesPrepared` loses that evidence here. Adding it to `preserves`
would require a proof and add a conditional implementation without changing the shape of
`After<TypeCoercion, C>`.

#### Conditional Output

Define `SimplifyPredicates` in `sail-plan-optimizer/src/optimize/predicate.rs`. It needs only `WellTyped`
and can run before or after source preparation. It must retain any existing resolved bindings, resolved calls and prepared source descriptions. It must
also preserve decorrelation. For example, introducing an unresolved helper call would violate the
contract on an input with resolved functions.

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

The expansion gives each conditional implementation exactly one bound. Evidence for each preserved fact is
independent of the others.

```rust
pub struct SimplifyPredicates;

impl<C> Provides<C, WellTyped> for SimplifyPredicates {}
impl<C: Satisfies<ColumnsResolved>> Provides<C, ColumnsResolved> for SimplifyPredicates {}
impl<C: Satisfies<FunctionsResolved>> Provides<C, FunctionsResolved> for SimplifyPredicates {}
impl<C: Satisfies<SourcesPrepared>> Provides<C, SourcesPrepared> for SimplifyPredicates {}
impl<C: Satisfies<Decorrelated>> Provides<C, Decorrelated> for SimplifyPredicates {}

impl Carries<WellTyped> for SimplifyPredicates {}
impl Carries<ColumnsResolved> for SimplifyPredicates {}
impl Carries<FunctionsResolved> for SimplifyPredicates {}
impl Carries<SourcesPrepared> for SimplifyPredicates {}
impl Carries<Decorrelated> for SimplifyPredicates {}

impl Rule for SimplifyPredicates {
    fn apply(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        Self::simplify(self, graph)
    }
}

impl PrimitiveRule for SimplifyPredicates {
    fn requires(graph: &PlanGraph) -> bool {
        <WellTyped as Constraint>::holds(graph)
    }

    fn ensures(graph: &PlanGraph) -> bool {
        <WellTyped as Constraint>::holds(graph)
    }

    fn preserves(before: &PlanGraph, after: &PlanGraph) -> bool {
        (!<ColumnsResolved as Constraint>::holds(before)
            || <ColumnsResolved as Constraint>::holds(after))
            && (!<FunctionsResolved as Constraint>::holds(before)
                || <FunctionsResolved as Constraint>::holds(after))
            && (!<SourcesPrepared as Constraint>::holds(before)
                || <SourcesPrepared as Constraint>::holds(after))
            && (!<Decorrelated as Constraint>::holds(before)
                || <Decorrelated as Constraint>::holds(after))
    }

    fn carries(before: &PlanGraph, after: &PlanGraph) -> bool {
        <Self as PrimitiveRule>::preserves(before, after)
            && (!<WellTyped as Constraint>::holds(before)
                || <WellTyped as Constraint>::holds(after))
    }
}

impl<C> Applicable<C> for SimplifyPredicates
where
    C: Satisfies<WellTyped>,
{
}
```

Each function emits `true` for an empty conjunction. In particular, `carries` is true when both output lists
are empty. `requires()` emits no `where` clause. `ensures()` creates no unconditional `Provides` implementation.
An absent or empty `preserves()` creates no conditional `Provides` implementation. A failed transformation
returns its diagnostic without constructing any output.

| Known on Entry to `SimplifyPredicates`                              | Known on Success                                             |
| ------------------------------------------------------------------- | ------------------------------------------------------------ |
| `WellTyped`                                                         | `WellTyped`                                                  |
| `WellTyped`, `ColumnsResolved`                                      | `WellTyped`, `ColumnsResolved`                               |
| `WellTyped`, `FunctionsResolved`, `SourcesPrepared`, `ColumnsBound` | `WellTyped`, `FunctionsResolved`, `SourcesPrepared`          |
| `SourcesPrepared` alone                                             | The call does not type-check because `WellTyped` is missing. |

The table describes available evidence. For example, a caller with only `WellTyped` might have a graph in
which all names are resolved. The simplifier must still maintain that resolution. The preservation implication
must hold whenever the input **graph** satisfies the predicate, even if its caller lacks that evidence. The
output **type** exposes the conditional fact only when the input type carried it.

### Macro Boundary and Runtime Checks

The procedural macro receives the attribute and the annotated struct. Support non-generic unit structs and
structs with named configuration fields. Preserve visibility, fields and unrelated attributes. Require exactly
one `method = identifier`, one `requires(...)` and one `ensures(...)`. Allow at most one `preserves(...)` and
accept trailing commas. Each list uses simple constraint identifiers resolved against the canonical core
module. Resolve generated traits, keys and graph types through the dependency `::sail_plan_core`,
including when the invoking crate has local names that shadow them. Keep method lookup on `Self`.

Reject a missing or duplicate clause, an unknown option, a method path, string or expression, an unsupported
item or generic struct, and malformed, aliased or conditional list entries. Reject duplicate keys within a
list and any overlap between `ensures` and `preserves`, which would emit conflicting implementations. Reject a
required key in `preserves` and suggest `ensures` for unconditional retention. Overlap between `requires` and
`ensures` is intentional. Report the offending span. Do not accept handwritten bounds as macro input. Generate
bounds and predicates from the same parsed lists and perform no inference about implication between keys.

The macro receives the struct and cannot inspect a separate inherent implementation. Emit a direct call such
as `Self::simplify(self, graph)` inside `Rule::apply`, with the identifier at its original span. Rust checks
name resolution, arguments and the declared result type. Deny unconditional recursion so an absent inherent
method named `apply` cannot silently invoke the trait method itself. Verify the resolved target during
registration review and extraction. A well-typed call alone cannot certify that the target is the intended
non-generic method. Qualify generated predicate calls through `PrimitiveRule` to avoid collisions.

The four predicates have no receiver. All instances of one primitive type expose the same predicates and evidence.
Configuration may choose a strategy or limit work. Prove the same contract across all admitted values,
including disabled paths. Validate any configuration restrictions before use and prove that every constructor
or call site enforces them. If a choice changes query meaning, represent it in the frozen graph context.

Keep each annotated rule beside its implementation in the analyzer or optimizer. Export the rule type
and checked constructors for engine use. Keep configuration fields private. Reject handwritten
primitive implementations of `Rule`, `PrimitiveRule`, `Applicable`, `Provides` and `Carries` in those
crates. Review the core combinators, the blanket implementation and each `Skippable` permission separately.
Review generated code and every authorized schedule. A new trait implementation alone never registers
a rule with the engine.

Use the predicate functions for formal extraction and optional contract tests. Production `Plan::apply` does
not walk a proved graph again to evaluate `requires`, `ensures`, `preserves` or `carries`. Do not retain a
second copy of the graph for a proof-only comparison. Keep diagnostics in the actual transformation, including
ambiguous names, invalid casts, overflow and resource exhaustion. At untrusted boundaries check input
structure, external replies, imported fragments, search proposals, worker payloads and live capabilities
before issuing the corresponding evidence. A structural check alone cannot establish semantic equivalence.
Where a rule still lacks proof, document that trust assumption and retain needed guards until its obligations
are discharged.

### Identity, Scope and Sharing

| Kind                                                                           | Scope and Rule                                                                                                                                                                                                              |
| ------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `RelationId`, `CommandId`, `ExpressionId`, `DataTypeId`, `ValueId`, `SymbolId` | Checked `u32` indices local to one owner. Compare decoded content across owners. Never use a vector address as a semantic key.                                                                                              |
| `AttributeId`                                                                  | Fresh binding for each introduced output. Preserve a forwarded binding when it is unambiguous. Repeated selections, aliases, self-join inputs and CTE uses have distinct bindings. A projection explicitly maps old to new. |
| `CommonTableExpressionId`, `SubqueryId`, `LambdaId`, `SiteId`                  | Fresh checked identifiers in a statement. A site identifies a syntactic use through rebuilds. A copied computation gets a fresh site unless a materialization explicitly binds both reads.                                  |
| `SourceId`, `FunctionId`, `SnapshotId`                                         | Indices into the owning `PlanResources`. The same index in another graph may denote unrelated data.                                                                                                                         |
| `SourceKey`, `FunctionKey`, `SnapshotKey`                                      | Stable external identities used to compare descriptions across graphs and to request validated runtime bindings. They grant no access.                                                                                      |
| Connect `plan_id`                                                              | Foreign identifier. Keep the visible root schemas and origin sets needed to resolve explicit DataFrame references. Duplicate identifiers in a `WithRelations` list have scoped last-entry semantics.                        |
| `SourceMap`                                                                    | External diagnostic spans, original SQL and protocol locations. Semantic text such as a stored default, view body or procedure predicate also lives in the relevant typed payload.                                          |

An `OutputSchema` is an ordered vector of attributes with schema metadata. Attributes have a binding, display
name, multipart qualifier, field, hidden status and lineage. Within a schema bindings are unique, names need
not be. Outer joins can widen nullability while preserving the identity of a referenced input. A self-join of
a shared relation introduces an explicit renaming projection on each use. Reusing an arena index shares
storage only. Executing once requires a materialization node with an explicit reader set.

The core owns symbol bytes. An engine interner may accelerate lookup. Identifier matching uses the
chosen case policy and quoting rules. String comparison uses the data collation. Neither depends on symbol allocation
order.

### Traversal and Rebuilding

1. Enumerate edges in a single exhaustive match per family. Label edges by role, such as left key, join
   residual, scan filter, command input, scalar body or window bound. Traversal, import, liveness,
   serialization and validation consume this enumeration. Require a test for each new edge.
2. Walk a frozen input with an explicit stack. Enter a lexical frame on the way down. A callback may skip a
   subtree if its replacement already satisfies the postcondition. Recurse only on existing lower-ranked
   children. Schedule newly synthesized work for a later bounded rule.
3. Rebuild bottom up with the same `PlanGraph` methods. Freeze the original arena lengths, traverse only
   that prefix and append replacements to the owned graph. Track each returned identifier and select the
   final root explicitly if the last append did not produce it. Recompute expression fields, output mappings
   and derived facts before visiting the parent. Rebase
   references in known strategy payloads too. Reset affected choices to `Pending(())` unless the rewrite
   reestablishes their validity. Memoize by input identifier, lexical frame, port layout and demand, including
   the occurrence for sensitive uses. A rewrite of one parent must not mutate another.
4. On publication compact from all roots. Remap every kind of index, diagnostic origin, property expression
   and resource reference together. Preserve the declared guarantees and discard caches keyed by the old
   snapshot. Compaction has a separate renaming proof. It cannot satisfy an append-only prefix invariant.

Include resource references in the exhaustive edge walk. Starting at all retained roots, follow scans, calls,
commands and auxiliary expressions into their typed collections. Follow a snapshot back to its source and
definitions into their symbols, types, values and other dependencies. Keep the ownership edges acyclic. A
selected snapshot belongs on the scan so the source definition needs no edge to its snapshots.

On import, build a separate old-to-new map for each collection. Import dependencies first, compare full
decoded definitions before sharing, then rewrite every reference, including `SnapshotDescription.source`.
Reject missing mappings and inconsistent source and snapshot pairs. Distinct source graphs require distinct
maps even when both start at index zero. Compaction copies only reachable entries and remaps sites and
definitions together. Serialize the resulting typed collections with the graph or execution fragment. Decode into a
fresh owner and check lengths, references and cross-resource constraints. The engine admits imported
planning inputs as `Plan<Initial>`. The backend checks execution fragments without constructing a `Plan`.
When a rule incorporates a fragment into an existing graph, only its proved output contract determines the evidence of the combined graph.
Never serialize an index as a standalone external identity.

Use the same import operation for view expansion, provider fragments and execution fragments. Import dependencies
first, intern bytes by content, rebase indices, freshen local binders and verify the explicit map for every
free port. Reject unresolved captures. The linear traversal bound is in the number of distinct contextual
visits plus edges. Budget graph growth and contextual visits separately to cover deeply nested subqueries and
repeated views.

### Binding Is the Last Structural Rule

`bind_columns` specializes each expression to its evaluation environment. A slot is valid only if the selected
field has the recorded binding, type, nullability and layout. Bounds alone cannot detect a swap of two
integers. Kernels requiring a dense filter row get a checked gather map from the named ports.

| Expression Site                               | Input Environment                                                                                                                                                   |
| --------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Projection, filter, sort, exchange, writer    | The respective child output                                                                                                                                         |
| Join keys and join filter                     | Each key reads its own side. The residual sees both ports, before output reordering and outer null extension.                                                       |
| Scan filters and output                       | Filters use the unprojected base schema. Read projection includes residual and hidden fields. Output projection maps to returned positions.                         |
| Aggregate and window                          | Input arguments, grouping keys, per-call filter and order use input fields. A final aggregate reads the declared state schema. Window results bind after the child. |
| Scalar result, CTE reader, lambda             | Separate typed lexical slots. An empty scalar result produces a nullable field.                                                                                     |
| Fragment input, format fragment, range sample | Declared port schema including hidden fields, validated after import                                                                                                |

## 4. The Plan Language

### Types, Values and Calls

Map [query specification data types](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-common/src/spec/data_type.rs) and Arrow fields through a
pair of logical type and storage layout. Keep the distinction between a configured default and an explicit
choice until analysis. Round-trip fields including nested metadata through the catalog, view and worker
codecs.

| Family         | Required Information                                                                                                                                                              |
| -------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Primitive      | Null, Boolean, signed and unsigned widths, raw IEEE 16/32/64 bits, Decimal128/256 with signed scale, precision and checked coefficient                                            |
| Text and bytes | String constraint (`CHAR`, `VARCHAR`, unbounded), collation identifier and strength, binary or fixed width, 32/64-bit offsets or view layout                                      |
| Temporal       | Date32/64, Time32/64, timestamp unit, local or no time zone plus exact Arrow label, duration, interval unit and start/end fields                                                  |
| Nested         | List, large, fixed and view variants, struct by position, map entries field with key, value and sorted flag, dense/sparse union with tag mapping, dictionary and run-end encoding |
| Extended       | UUID, Variant, geometry, geography with SRID and interpolation, JVM/Python UDT with serialized identity and underlying SQL type                                                   |

`TypedValue { data_type: DataTypeId, value: Option<ValueId> }` distinguishes a typed null from a missing argument.
Composite values point to earlier entries in a `ValueStore`. Validate child arity, decimal bounds, map key
legality, union tags, fixed lengths and nested nullability. Use raw bits and bytes for storage. Normalize for
comparison only where the operation requires it. A zero-column relation still carries row counts.

An expression contains its kind and a derived field. Separate argument roles from scalar operators.

- **Syntax** includes unresolved attributes with metadata flag, functions, aliases and multi-aliases, wildcard
  targets and options, regex, extraction, field updates, lambda names, window application to an expression,
  inline UDFs, `COLLATE`, dynamic identifiers, date/time/timestamp text, placeholders, `DEFAULT`, table
  arguments, generators and subquery references by plan identifier. Preserve cast naming and `is_try`
  independently of session ANSI mode.
- **Slots** include `SelectItem`, `CallArgument`, `SortOrder`, `GroupingItem`, `WindowSpecification`,
  `InsertValue` and `PartitionItem`. Preserve named arguments, aliases and metadata, `ROLLUP`, `CUBE`,
  grouping sets, frame units and bounds, direction, null ordering, and static versus dynamic partition
  assignments.
- **Analyzed forms** include literals, columns, outer references, three-valued Boolean operations and tests,
  comparisons, null-safe equality, `BETWEEN`, pattern matching, casts, `CASE`, `IN` lists, functions, lambdas,
  scalar/exists/tuple-membership subqueries and input-file metadata. Model negation explicitly.
  `IS DISTINCT FROM` negates null-safe equality. `ScalarResult(SubqueryId)` reads a materialized scalar.
- **Calls** reference the versioned definition and carry the instantiated signature, configuration, arguments,
  distinctness, filter, order, window, null treatment and user/internal flags. Preserve configuration for
  casts, time zones, renames, struct construction, partition seeds and Python payloads. Separate scalar,
  aggregate, window, higher-order, iterator, async, table and generator use sites.

`FunctionDefinition` also records volatility, strictness, argument demand, possible errors, partition/order
dependence, collation requirements and an optional aggregate state contract. Planning services obtain typed answers
for coercion and result fields using decoded argument types, literals, display names, options and
configuration. The analyzer validates the selected overload and inserts casts. `FunctionsResolved::holds` checks
each call against its frozen definition and the graph context without executing the function or consulting
planning services. An external simplifier can propose a known rule and operands. It cannot mutate the arena. Unknown
functions have conservative effects. A declaration that a function is immutable alone does not justify
folding a failing call in a dead branch.

### Operator Families

Each family owns its payload, input roles, schema derivation, requirements, effects, evaluation rule and
lowering. Put an algorithm choice on the operator that runs it. A choice with a separate lifecycle gets its
own `Resolvable` field. Introduce a node when execution introduces a distinct operation, input port, state
transition or result. Exchanges, partial aggregates and ordered merges therefore remain explicit.

| Family                 | Representation and Decisions                                                                                                                                                                                                                                                                                                                |
| ---------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Sources                | `Scan` covers named, temporal, dynamic, path/format, local, cached, checkpoint and table-function sources. `Range` carries start, end, step and slices. `Values`, `Empty` and the one-row empty tuple are distinct.                                                                                                                         |
| Relational             | `Project`, `Filter`, `SubqueryAlias`, `Union`, `Interleave`, `Distinct`, `Sample`, `Tail`, `Generate`, `Unnest`, `SchemaPivot`, `MapPartitions` and `AsynchronousFunction`. Keep sampling method, replacement, deterministic order, bounds and seed, generator outer behavior and Python argument offsets.                                  |
| Join                   | Left and right inputs, type (inner, outer, semi, anti, mark or cross, including side), ordered key pairs with comparison mode, optional residual, null-aware flag and output mapping. Choose hash with build side and partition mode, sort merge, nested loop, cross or piecewise merge. Retain unsupported mixed comparisons as residuals. |
| Grouping               | Group expressions, grouping sets as ordered index lists, grouping identifier, aggregate calls, state and result fields. Modes include single, single-partitioned, partial, partial-reduce, final and final-partitioned. Keep input ordering, filters and any early group limit.                                                             |
| Window and order       | `Window` with bounded or general execution, `PartitionedTopK` with rank kind, tie policy and optional rank output, `Sort` with full or prefix-based sorting, `SortPreservingMerge`, `Limit` with skip, optional fetch and local/global scope.                                                                                               |
| Binding                | `WithCommonTableExpressions`, `CommonTableExpressionReference`, `LateralJoin`, `ScalarSubqueryEvaluation`, `ScalarResult` expression. Reserve `RecursiveRelation` and `WorkTableReference` for a separately enabled fixpoint semantics.                                                                                                     |
| Exchanges              | `ExchangeWrite` declares the producer contract. Each `ExchangeRead` selects how to consume it. `Input(FragmentInputId)` denotes a declared external port inside a fragment.                                                                                                                                                                 |
| Partition and metadata | `Repartition` with explicit or optimizer origin, `Coalesce`, `CoalescePartitions`, `KeyDistribution`, `Buffer`, `MonotonicId`, `SparkPartitionId`, `SeededRandom` and file metadata production.                                                                                                                                             |
| Control and effects    | `OutputRequirement` with distribution, ordering alternatives and fetch, `WriterInput`, `IdentityGenerate`, `CheckConstraints`, `MergeCardinalityCheck`, `Barrier` with ordered preconditions and skip-on-empty behavior, typed format extensions.                                                                                           |
| Streaming              | Source wrapper, batch adapter, flow projection, filter, limit, collector and supported sinks. Reserve watermark and incremental state contracts separately.                                                                                                                                                                                 |

### A Join in the Graph

`Operator::Join(Join)` keeps its input edges as analysis resolves the condition. Both fields are visible on
`Join`, so selecting a strategy never requires unpacking an intermediate definition.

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

pub struct HashJoin {
    pub build_side: BuildSide,
    pub partition_mode: HashJoinPartitionMode,
}

pub enum BuildSide {
    Left,
    Right,
}

pub enum HashJoinPartitionMode {
    Partitioned,
    CollectBuild,
}

pub struct JoinSyntax {
    pub criteria: Option<JoinCriteria>,
    pub data_type: Option<JoinDataType>,
}

pub enum JoinCriteria {
    Natural,
    On(ExpressionId),
    Using(Vec<Identifier>),
}

pub struct JoinPredicate {
    pub keys: Vec<JoinKey>,
    pub residual: Option<ExpressionId>,
    pub null_aware: bool,
}

pub struct JoinKey {
    pub left: ExpressionId,
    pub right: ExpressionId,
    pub comparison: KeyComparison,
}
```

Validate the [syntax](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-plan/src/resolver/query/join.rs) before normalization. Keep the
left/right struct flags in `JoinDataType`. An absent condition means true and preserves the requested join
kind. A left outer join with an empty right input still emits the left rows. Resolve `ON` against both sides
even for a semi join. Initially a condition can live entirely in `residual`. Extract a key only if its
operands belong to the respective sides, comparison semantics match and evaluation can move safely.

Derive canonical output order from the kind and child schemas. Express user-visible coalesced keys, struct
wrapping, aliases and restored order after a swap using `Project` above the join. A fused kernel projection
must carry that same mapping. A nested loop can use a residual alone. Null awareness is a property of the
complete join and differs from null-safe comparison on one key.

| Snapshot | `condition`        | `strategy`                       | Remaining Work                                                   |
| -------- | ------------------ | -------------------------------- | ---------------------------------------------------------------- |
| Ingested | `Pending(syntax)`  | `Pending(())`                    | Resolve names, comparisons and output fields.                    |
| Analyzed | `Known(predicate)` | `Pending(())`                    | Pick a legal strategy using the typed predicate.                 |
| Selected | `Known(predicate)` | `Known(JoinStrategy::Hash(...))` | For partitioned hash, prove aligned routing or insert exchanges. |
| Enforced | Same predicate     | Same hash choice                 | Recheck the actual input ports and all root obligations.         |

Selection checks that a hash join has nonempty, supported equality keys, compatible comparison and hashing
semantics, and a legal build side and partition mode for its join kind and null policy. A sort merge needs
compatible ordering options for the keys. A piecewise merge must identify a supported inequality in the
condition and account for each remaining predicate exactly once. Its `inequality` field points to the existing
expression. Visit and remap that reference without introducing another evaluation. A cross kernel requires an
unconditional product. Validate the emitted row mapping in each case.

If a rewrite replaces the last equality key with an inequality, keep the revised condition and clear the hash
choice. Swapping inputs requires remapping the keys, residual, build side and output positions. Reestablish
the strategy or clear it. Changing only the routing can leave the strategy legal while invalidating
`RequirementsMet`. In each case drop unsupported evidence from the rule contract and schedule any necessary
selection or enforcement before its next consumer.

### Aggregation, Sorting and Filtering

The same pattern works for other families. The following excerpts omit ancillary fields.

```rust
pub struct Aggregate {
    pub input: RelationId,
    pub grouping: Vec<GroupingItem>,
    pub calls: Vec<ExpressionId>,
    pub mode: AggregateMode,
    pub strategy: Resolvable<AggregateStrategy>,
    pub state_layout: Resolvable<AggregateStateLayout>,
}

pub enum AggregateStrategy {
    Hash,
    Ordered { grouping_order: Vec<SortOrder> },
}

pub struct Sort {
    pub input: RelationId,
    pub ordering: Vec<SortOrder>,
    pub scope: SortScope,
    pub strategy: Resolvable<SortStrategy>,
}

pub enum SortStrategy {
    Full,
    Partial { prefix_length: u32 },
}

pub struct Filter {
    pub input: RelationId,
    pub predicate: ExpressionId,
}
```

An aggregate starts as a single operation. Its mode tells the interpreter whether it consumes rows or states
and whether it produces states or final values. Decomposing it creates separate partial and final `Aggregate`
nodes, with an exchange when needed. Derive state layouts from the aggregate calls and mode. Changing the
grouping algorithm can retain a compatible layout. Changing a state-producing call requires revisiting both
its layout and the consuming node. Check that ordered grouping covers the grouping keys under the right
comparison rules before enforcing the requested order.

A sort retains the requested keys and scope. A partial sort requires a nonempty proper prefix of those keys.
Selection checks the prefix length. Enforcement checks that the input actually provides that order. A local
sort followed by `SortPreservingMerge` uses two nodes and must implement the original global order. A filter
has no algorithm decision to resolve. Its predicate and input still need validation.

### Statement Roots

`PlanRoot::Relation` identifies the relation that produces the query result. Its `RelationId` indexes
`PlanGraph.relations`, just like an input to a join or filter.

`PlanRoot::Command` identifies a command with its own result schema, typed arguments, relation inputs,
nested statement edges and an effect contract. A command can return rows. Never turn an effect into an
ordinary removable projection. Model the following groups from
[CommandNode](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-common/src/spec/plan.rs) exhaustively.

| Group                     | Cases and Payload                                                                                                                                                                                                                                                         |
| ------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Inspection and session    | `ShowString` including vertical and HTML output, `Explain` with a relation or command root, describe query, set/reset, namespace selection, registration and refresh of functions                                                                                         |
| Catalog                   | Get, list, show, exists, describe, create, alter, drop, truncate, comment and analyze operations for catalogs, databases, tables, views, functions, columns and partitions. Preserve modes, definitions, constraints, column changes, SQL source and snapshot operations. |
| Views and cache           | Persistent, temporary and global temporary views, cache/uncache, clear, refresh, recover partitions, remote checkpoint and storage metadata                                                                                                                               |
| Writes                    | `Write`, `WriteTo`, `WriteStream`, insert, overwrite directory, load data and CTAS. Preserve options by layer, target, assignment policy, partition specification, bucketing, sort, conditional creation and overwrite mode.                                              |
| Row-level and maintenance | Update, delete, merge with ordered matched and unmatched clauses, source, aliases, assignments, schema evolution and predicates, clone, convert, general and format-owned procedures with table/path targets                                                              |

`WithRelations` scopes both root kinds. A syntax form may be representable even if the current service rejects
it. Preserve its diagnostic until the full analysis, runtime and verification contracts are available.

## 5. Analysis and External Work

### A Resumable Compiler

`sail-plan-service` captures the effective session settings once per statement. It opens a backend
`ResourceRegistry` and supplies the engine with a frozen `StatementContext` containing the statement
identifier, semantic options, planning settings and registry versions. Each graph carries this context.
The engine initializes the work budget once. The statement identifier associates the compilation with
its live registry without putting a handle in the graph. `SemanticOptions`
covers the current [PlanConfig](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-plan/src/config.rs), timestamp and time-zone policy, locale,
ANSI and legacy controls, assignment and map-key policy, identifier matching, ordinals, aliases, defaults,
user, statement time, namespace and function registry version. Include the effective collation where
supported. `PlanningOptions` covers live session optimizer and execution settings, batch and partition sizes,
range sampling, join thresholds and search limits, statistics, shared CTEs, memory, spill, writer, transport
and deployment capabilities. Read current settings after previous `SET` or `RESET` operations. Keep
credentials and Python objects in backend bindings. Redact sensitive values in the service. Include
any behavior-changing setting in the corresponding semantic or planning key.

`sail-plan-engine` provides a synchronous interface. The engine owns the request and response types,
the worklist and every transition. `start` accepts a closed operation such as schema analysis or full
compilation and selects its authorized schedule. The service handles each suspension asynchronously
and returns the opaque continuation with a batch of portable responses.

```rust
pub enum Step {
    Complete(Output),
    Await {
        continuation: Continuation,
        requests: Vec<Request>,
    },
    Failed(Diagnostic),
}

pub fn start(operation: Operation, input: PlanGraph) -> Step {
    schedule::start(operation, input)
}

pub fn resume(state: Continuation, responses: Vec<Response>) -> Step {
    schedule::resume_checked(state, responses)
}
```

Only the private schedule can construct `Continuation`. Its private state records the suspended operation,
saved typed inputs, any unfinished graph, enclosing roots, scope stack, work queue, request table, fresh
counters, snapshot identities and remaining budget. A continuation cannot be cloned or deserialized.
Resumption consumes it once and checks responses against the saved context. The service cannot replace
the graph, supply a new budget, select the next rule or choose an evidence type. If work discarded the
input evidence, admit the finished graph as `Plan<Initial>` and run the required producers again.

Each success in `Output` comes from the scheduled consumer with the corresponding bounds. Schema
analysis can return fields directly. Full compilation returns an opaque `DispatchPlan` containing only
portable data. Neither suspension nor failure publishes a partially resolved graph as a typed result.

### Collecting and Importing Answers

Rules remain synchronous. `Rule::apply(&self, graph: PlanGraph)` receives no registry or async context. Before
a rule needs an external fact, the engine either finds it in the graph or suspends compilation.
Planning services collect typed replies. Only the validated facts needed by subsequent work enter a fresh graph.

| Owner                      | State and Lifetime                                                                                                                                                                     |
| -------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Engine `Continuation`      | Owned graph, saved inputs, outstanding requests, waiting sites, scope and budget until resume. The emitted batch describes work that planning services can perform.                    |
| `sail-plan-service`        | In-flight lookups and transient positive and negative caches. Discard speculative state when its inputs change.                                                                        |
| Optimizer search           | Candidate plans and rejected proposals for one input snapshot. Discard them when the input changes.                                                                                    |
| Backend `ResourceRegistry` | Live providers, executable functions, snapshot pins, access leases and other runtime objects for this statement.                                                                       |
| `PlanGraph`                | Immutable shared descriptions in `PlanResources`, local decisions on operators and inferred fields on expressions. Publish only the reachable facts needed to interpret this snapshot. |

A CTE restart consumes a separately saved immutable plan with its original evidence and the remaining budget. A completed
worklist or a cache hit confers no evidence by itself.

| Request Group        | Frozen Inputs and Answers                                                                                                                                                                                                      |
| -------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Names and metadata   | Resolve catalog object, database, function, format, access purpose, view origin and checkpoint. Return portable descriptions and declared capabilities. Keep the lease in the backend. Distinguish absence from failure.       |
| SQL and types        | Parse a stored SQL body, expression, identifier or type. Infer file schema, lake metadata, table properties or metadata relation. Return a closed fragment or field descriptions.                                              |
| Functions            | Resolve overloads, collation and literal-dependent fields. Python UDTF analysis includes full command identity, Python version, evaluation type, argument fields, known values, keyword names, table flags and Arrow settings. |
| Auxiliary evaluation | A closed, read-only query, its purpose and result bound, for example pivot values, crosstab or temporal arguments. Inherit pins and semantic settings. Validate the answer shape and cardinality.                              |
| Preparation          | Try a metadata rewrite, plan a scan, writer, checkpoint, procedure or row-level operation. Return typed ports, resource descriptions, statistics and any imported subgraph.                                                    |
| Search               | Supply a closed region, snapshot identity, statistics and a prepaid work allowance to optimizer search. Accept a bounded proposal or a decline.                                                                                |

Requests are immutable values. Use canonical decoded payloads or closed slices with owned symbol and literal
pools. Cache keys include purpose, relevant context, source version and complete arguments. A digest
accelerates equality. An ephemeral arena index is never a cache key across graphs. Coalesce identical
shareable reads, preserve the identities of volatile or site-specific requests, and keep access leases
separate from result caching.

1.  **Suspend.** Run ready items in stable dependency order. Record the waiting sites and emit a nonempty
    request batch. A blocked worklist with no outstanding requests is a dependency error.
2.  **Collect.** Planning services may batch and parallelize independent requests. Check access scope and provider
    identity. Coordinate [snapshot acquisition](#snapshot-acquisition) before reading the current version.
    Stage any new live objects and pins in the statement registry under temporary leases. Send only portable
    typed answers to `resume`.
3.  **Validate.** The engine checks replies in request order against the continuation using core validators.
    Verify statement, generation, request identity, kind, arguments, schema, version, snapshot and capability claims. Reject
    missing, duplicate, stale or unsolicited answers. A cache hit goes through the same checks. Preserve the
    earliest applicable diagnostic.
4.  **Import.** Intern validated definitions on the owned graph and translate references to local indices.
    Rebuild the waiting sites and their parents using the saved inputs. For example, one lookup can supply
    a function definition for two calls. Instantiate each signature separately and record its field on the
    new expression. If work remains, suspend with the graph and updated worklist. Otherwise select the
    final root, check retained references and publish the compact result. Establish each advertised fact
    through the corresponding rule.
5.  **Finish or unwind.** Retain leases for resources still needed by the statement. Release provisional
    acquisitions on rejection, cancellation or failure, including successful siblings in a failed batch. Never
    mutate an earlier published graph.

A later synchronous rule can use the imported descriptions and site fields without repeating a lookup. A
rewrite that changes a request dependency must invalidate the affected decision and arrange a new request
through the engine schedule. It cannot consult a mutable cache from a predicate.

**Termination.** Charge a shared non-replenishing budget for each work item, import, restart, request/resume,
nested compilation and rule round. Before suspending for an auxiliary query or search, the engine
deducts a bounded allowance for that work. The service cannot start a nested compilation with a fresh
statement budget. Check expansion size, depth and arithmetic before allocation. A view
expansion stack detects actual cycles and permits sibling references to the same view. No restart resets the
meter. A mandatory step that exhausts it returns `ResourceLimit`. Optional search may keep the last checked
plan. This proves bounded compiler work under finite local operations. External progress additionally requires
replies or cancellation. Successful compilation of supported inputs under adequate resources is a separate
obligation. Counting unresolved nodes alone fails when one view introduces two more.

### Front Ends and Scopes

[SQL analysis](https://github.com/lakehq/sail/tree/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-sql-analyzer/src) and
[Connect conversion](https://github.com/lakehq/sail/tree/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-spark-connect/src/proto) use the same `PlanGraph` methods.
Flight SQL uses the SQL path. Keep parser source text for defaults, generated columns, view definitions and expressions whose source
must be preserved. Parse embedded SQL, DDL, schema and expression strings at the boundary. Record
`SET TIME ZONE LOCAL` symbolically until planning services supply a value. Decode `Project(None)` over a single empty
tuple.

Use a worklist for the dependencies below. A persistent view, table argument or parameter can introduce new
syntax. Re-enter the appropriate scope with that syntax. Publish the analyzed plan only when all dependencies
have closed.

1. **Bind parameters and relations.** Bind positional and named values, `IDENTIFIER`, temporal options,
   `table_changes`, limits, samples and frame constants. Retain the recursive flag and resolve ordinary CTEs
   in declaration order, named windows, table aliases, catalog objects, format paths, checkpoints and table
   functions. `WithRelations` registers scoped DataFrame aliases as parameter views, checks required plan
   identifiers and uses the last occurrence for each identifier. Preserve these captures inside a created
   view.
2. **Resolve attributes.** Follow
   [attribute resolution](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-plan/src/resolver/expression/attribute.rs). Consider lambda
   parameters unless an explicit plan identifier is present, then HAVING grouping and projection aliases,
   verified DataFrame roots and the most qualified local match. Next consider left-to-right lateral aliases,
   permitted grouping aliases, hidden fields, literal functions, recoverable missing inputs and finally outer
   scopes. Distinguish a missing root from an invalid nested path. A nearer struct with a bad path shadows an
   older one.
3. **Recover missing inputs.** Keep candidate bindings per descendant schema. Discard tentative bindings
   together when that output fails under the operator-specific policy. Respect view and aggregation
   boundaries. Restore needed fields through projections and trim them afterwards. Wildcards, regex and
   ordinals still see the original local schema. Include qualified and struct stars, `ILIKE`, exclusions,
   replacements and renames.
4. **Elaborate expressions.** Resolve overloads, named arguments, date parts, higher-order lambdas,
   `COUNT(DISTINCT *)`, parameterless count policy, table arguments and UDF forms. Preserve SQL and DataFrame
   cast naming. Materialize volatile lateral aliases once. Resolve assignment and comparison coercions
   independently. For collations, carry implicit, explicit and indeterminate strength through nested
   expressions. Reject unresolved conflicts at comparison, grouping, ordering, hashing or a constrained
   function.
5. **Elaborate relations.** Resolve `GROUP BY ALL`, ordinals, grouping sets and grouping output policy,
   HAVING, `ORDER BY ALL` and hidden sort aggregates. For `USING` and `NATURAL` keep qualified hidden keys and
   select or coalesce the visible key according to join type. Check Cartesian policy and Python UDF
   restrictions in join conditions. Align unions by position or recursively by name, filling missing fields
   only when allowed. Preserve multiplicity for `INTERSECT ALL` and `EXCEPT ALL` with null-safe grouping and
   count arithmetic.
6. **Lift computations at their evaluation sites.** Follow
   [projection and filter lifting](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-plan/src/resolver/query/project.rs). In an aggregate
   projection lift only aggregate arguments over input rows. For generators, materialize partition
   identifiers, monotonic identifiers and seeded calls in generator arguments before expansion. Lift remaining
   partition expressions over generated rows. Materialize file metadata before window shuffles, deduplicate
   compatible windows and preserve required sort and tie-breaker semantics. Evaluate remaining seeded
   expressions at their proper level. Promote aggregate projections or rewrite existence tests. In
   [filter resolution](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-plan/src/resolver/query/filter.rs) lift partition expressions, simplify
   `IN` predicates, perform the filter-specific `IN` and existence rewrites, then lift seeded calls. Seeded
   filter conjuncts consume the rows passing earlier conjuncts. Preserve correlated and predicate-subquery
   ordering.
7. **Finish analysis.** Apply any registered function rewrites, resolve lambda variables, normalize subquery
   aliases, resolve grouping functions, perform Sail type coercion and session timestamp conversions, extract
   scalar iterator UDFs and resolve file metadata. Reject raw `input_file_*` in join conditions and ambiguous
   multi-source expressions. Preserve metadata materialized on a single input before the join. Propagate
   changes through CTE references and output fields. Validate grouping and window legality, nullable outputs,
   hidden-field removal and command assignments.

DataFrame syntax lowers through the same steps. Cover `ToDf`, `ToSchema`, `WithColumns`, renames, drop, hints,
repartition by expression, deduplication, table sample, pivot/unpivot, lateral view, fill/drop NA, replace,
summary, describe, crosstab, covariance, correlation, approximate quantiles, frequent items and stratified
sample. Preserve the DataFrame origin of deduplication, watermark flags, grouping and sorting arguments,
initial input for grouped maps, both sides of cogroup, barrier mode and Python evaluation kind. Enforce pivot
limits during bounded auxiliary reads.

Preserve current diagnostics for unimplemented paths such as recursive CTE evaluation, cached local lookup,
`CollectMetrics`, `Parse`, `WithWatermark` and `ApplyInPandasWithState`. Follow the active
[query](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-plan/src/resolver/query/mod.rs) and
[command](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-plan/src/resolver/command/mod.rs) dispatch arms. Representing a protocol variant does
not enable it.

### Views, Equality and Reuse

Persist SQL views with their text and captured resolution context. Store a temporary view as a validated
`StoredView` template over the same graph language, with closed symbols, durable local data and UDF
references, required provider origins, captured bindings and explicit refresh slots. It has its own storage
validation and cannot execute. Keep session or global provider ownership in the catalog. Never retain
statement handles, credentials or mutable execution state in the template. Persist only reachable portable
definitions and explicit refresh obligations. A new statement reauthorizes access and rebuilds the live
bindings independently of stored indices.

For a live catalog or lake path scan retain the original full and projected schemas, selected columns, read
options and origin. On use import fresh bindings, refresh under the current statement pins and enforce
[the existing view compatibility checks](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-plan/src/resolver/query/temp_view.rs). Allow new
top-level fields, validate unused captured fields too, adapt compatible layouts and restore exact names and
metadata. Keep explicit time travel distinct from a live read. Renew CTE definitions and all subquery sites.
Set a missing-input boundary. Release durable resources when the last view owner or reader is gone.

Provide three distinct relations.

- `same_semantics` compares canonical analyzed plans after deterministic binder renaming and removal of
  diagnostic locations and irrelevant generated aliases. Ignore execution strategies when comparing analyzed
  meaning. Physical reuse and stability checks must include choices and layouts that affect execution or
  subsequent rules. Encode decoded names, values, type descriptors, source and function identities, snapshot
  keys and semantic settings. Compare referenced descriptions by content across graphs.
  Preserve external references. `semantic_hash` hashes the same versioned bytes deterministically and narrows
  to the protocol width. Equal keys imply equal hashes. Always compare full keys on a hash hit.
- `can_share` additionally checks repeatability, free bindings, snapshot, evaluation site, error demand,
  output field metadata and exact observable values. Preserve signed-zero and NaN bits for literal identity. A
  cast or a UDF can distinguish values that group together. Use separate comparison modes for subquery
  membership and actual sharing, as in [scalar subquery keys](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-plan/src/scalar_subquery_key.rs).
- Semantic **refinement** relates different plans by their allowed behavior. It can justify a rewrite even
  when their canonical encodings differ.

## 6. Logical Optimization and Preparation

### Ordered Rule Groups

After analysis, apply `LowerSubqueries` once on every execution path, including each restart from an
analyzed CTE snapshot. Then compose the optional rewrites with `then` and run them with
`FixedPoint::new(round, maximum_iterations)`. The table inventories the
effective rules in [the logical optimizer](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-logical-optimizer/src/lib.rs),
[session overrides](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-session/src/optimizer.rs) and the pinned DataFusion defaults. Preserve
dependencies across groups. The table uses the original registration names. In the new modules, use names such
as `EliminateDuplicateExpressions` and `EliminateCommonSubexpressions` for the corresponding rules. Detect
stability by structural equality after canonical renaming, with effects and sites retained.

| Order                   | Rules and Constraints                                                                                                                                                                                                                                                                        |
| ----------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1. Normalize            | `DecorrelateLateralProjection` before general lateral decorrelation. Then `RewriteSetComparison`, `OptimizeUnions`, `UnionsToFilter`, Sail `SimplifyExpressions`, `SimplifyDeduplicate` wrapping `ReplaceDistinctWithAggregate`, and `EliminateJoin`. Fold limit casts before decorrelation. |
| 2. Predicate subqueries | `PullUpCorrelatedFiltersAbovePartitionSensitiveNodes`, `EliminateSorts`, `RemoveExistsLimit`, `DecorrelateLimit`, `RestorePredicateSubqueryCastKeys`, `DecorrelatePredicateSubquery`. Retain top-k selection and the original comparison casts.                                              |
| 3. Scalar and lateral   | `NormalizeScalarSubqueryDomain`, grouped scalar handling, `NormalizeScalarSubqueryKeys` including float keys, `ScalarSubqueryToJoin` and `DecorrelateLateralJoin`. Preserve empty-group defaults and null-safe correlation.                                                                  |
| 4. Relational           | `ExtractEquijoinPredicate`, `EliminateDuplicatedExpr`, `EliminateFilter`, `EliminateCrossJoin`, `EliminateLimit`, `PropagateEmptyRelation`, `FilterNullJoinKeys`, `EliminateOuterJoin`. Prove null rejection on the correct side and preserve demanded errors.                               |
| 5. Pushdown             | A second `EliminateSorts` immediately before Sail `PushDownLimit`, then `PushDownFilter`. Protect file metadata and offset boundaries. Restrict semi/anti sort movement and aggregate sort removal to order-insensitive uses.                                                                |
| 6. Reduce work          | `EliminateAggregateDistinct`, `SingleDistinctToGroupBy`, `EliminateGroupByConstant`, `CommonSubexprEliminate`, `ExtractLeafExpressions`, `OptimizeProjections`, `PruneSeededRandomColumns`. Keep `PushDownLeafProjections` disabled.                                                         |
| 7. Finalize             | `RewriteBinaryGrouping` widens relevant binary keys. Refresh lambda fields after simplification. Recheck schema, effects and demands.                                                                                                                                                        |

**Mandatory lowering.** `LowerSubqueries` requires `Desugared`, `ColumnsResolved`, `FunctionsResolved` and
`WellTyped`. It ensures all four and `Decorrelated`. Give it no `Skippable` implementation. Run the
prerequisites from group 1, including folding limit casts, and the subquery work in groups 1–3 in dependency
order. Visit nested queries, CTE definitions and command inputs. Use a worklist to finish any new subquery
sites introduced by lowering. Replace uncorrelated scalar uses with `ScalarResult` reads dominated by a
`ScalarSubqueryEvaluation` producer. Preparation may later share equivalent producers.

Charge this work to the mandatory statement budget. Exhaustion returns `ResourceLimit`. Preserve the
existing diagnostic for unsupported forms. A supported query must reach a fully lowered graph with
sufficient statement budget even when `maximum_iterations = 0`. A graph with no subqueries takes the
unchanged success path and still gains `Decorrelated`.

Only skippable optimizations from the inventory enter the round. Each round must carry `Decorrelated`
through to its output, so the unchanged and executed paths both supply it. Keep mandatory diagnostics
and final validation outside the loop. Any later import that introduces subqueries must run lowering
again before a consumer requires `Decorrelated`.

Each primitive rule struct declares its method, requirements, guarantees and optional preservation clauses.
Record matching sites, result mapping and proof name alongside each rule. Decline a local rewrite when its semantic side conditions are unknown. Use-site demand includes required fields, row count, ordering, distribution, occurrence count,
error visibility and resource effects. A parent that discards a column may still demand the computation that
produced it.

**Scalar example.** For a correlated scalar projection, preserve
[the cardinality check](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-plan/src/resolver/expression/subquery.rs) by carrying the ordered first
value and a row count per correlation key. For an ordinary scalar subquery a missing match yields typed null,
a single match yields its value, and multiple matches raise the scalar cardinality error only for a demanded
key. A global aggregate still produces its defined result on empty input, for example zero for `COUNT(*)`.
Carry hidden sort expressions through `LIMIT 1` and nested offsets. For `IN` and `NOT IN` preserve true, false
and unknown separately. A null-aware anti join in a filter cannot replace a three-valued projected mark.
Uncorrelated materialization binds a scalar result once in the correct scope.

### Composition, Loops and Branches

In `sail-plan-engine/src/schedule/` compose ordinary calls to `Plan::apply`. Rust must discharge every
input bound of the next rule from the previous output. This consumer reads a schema from any producer
that advertises the two facts it uses. `visible_schema` denotes the non-generic projection of public fields.

```rust
fn schema<C>(plan: &Plan<C>) -> OutputSchema
where
    C: Satisfies<ColumnsResolved> + Satisfies<WellTyped>,
{
    visible_schema(plan.graph())
}
```

For a generic caller, the three input bounds in section 3 prove `TypeCoercion: Applicable<C>`. The call below
schedules two rules before reading the public fields.

```rust
fn analyze_schema<C>(plan: Plan<C>) -> PlanResult<OutputSchema>
where
    C: Satisfies<ColumnsResolved> + Satisfies<FunctionsResolved> + Satisfies<Desugared>,
{
    let plan = plan.apply(&TypeCoercion)?;
    let plan = plan.apply(&SimplifyPredicates)?;
    Ok(schema(&plan))
}
```

The schema consumer obtains `WellTyped` directly from simplification and `ColumnsResolved` through
preservation from coercion. Adding a `Satisfies<ColumnsBound>` requirement to that consumer would make the
call fail. A consumer never needs to name `After<TypeCoercion, C>`. If a desired implication is mathematically
valid but absent in the evidence, establish it through an explicit proved producer.

#### Static Composition

For a fixed sequence Rust can infer nested output types. Consider two statically written calls to the same
preserving rule.

```rust
fn simplify_twice<C>(
    input: Plan<C>,
) -> PlanResult<Plan<After<SimplifyPredicates, After<SimplifyPredicates, C>>>>
where
    C: Satisfies<WellTyped>,
{
    let first = input.apply(&SimplifyPredicates)?;
    first.apply(&SimplifyPredicates)
}
```

The first output unconditionally supplies `WellTyped` for the second invocation. If `C` supplies
`SourcesPrepared`, Rust can derive it through both conditional implementations. A caller with only `WellTyped`
cannot rely on prepared sources. In ordinary schedules use inferred locals and generic consumers. Every static
call adds one `After` layer, including a rule with no `preserves` clause. For example, coercion followed by
simplification gives `After<SimplifyPredicates, After<TypeCoercion, C>>`. Simplification can carry
`ColumnsResolved` from coercion. It cannot recover `SourcesPrepared` from `C` across that same call.

#### Sequential Composition

Use `first.then(second).then(third)` to pass a whole schedule to another rule. This builds
`Then<Then<A, B>, D>` for operand types `A`, `B` and `D`. One call to `Plan::apply` yields one outer
`After`. The intermediate evidence appears only in trait obligations. The sequence provides `K` when
the second rule provides it given the first output. The core blanket implementation performs the
conversion from `Provides` to `Satisfies` at both boundaries.

```rust
pub struct Then<A, B> {
    first: A,
    second: B,
}

impl<A: Rule, B: Rule> Then<A, B> {
    pub fn new(first: A, second: B) -> Self {
        Self { first, second }
    }
}

impl<A: Rule, B: Rule> Rule for Then<A, B> {
    fn apply(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let intermediate = self.first.apply(graph)?;
        self.second.apply(intermediate)
    }
}

impl<A, B, C> Applicable<C> for Then<A, B>
where
    A: Applicable<C>,
    B: Applicable<After<A, C>>,
{
}

impl<A: Rule, B: Rule, C, K: Constraint> Provides<C, K> for Then<A, B>
where
    After<B, After<A, C>>: Satisfies<K>,
{
}

struct Assume<K: Constraint>(PhantomData<K>);

impl<K: Constraint> Satisfies<K> for Assume<K> {}

impl<A: Rule, B: Rule, K: Constraint> Carries<K> for Then<A, B>
where
    After<B, After<A, Assume<K>>>: Satisfies<K>,
{
}

impl<A: Skippable, B: Skippable> Skippable for Then<A, B> {}
```

A failure in `first` returns immediately. On success `second` receives exactly that result and its
diagnostic propagates unchanged on failure. For example, `TypeCoercion.then(SimplifyPredicates)` can
run without `WellTyped` on entry because the first rule establishes it. Conjoining both requirements on
the input would reject this call. Conjoining both guarantees on the final graph would retain `Desugared`
without justification. Evaluate each primitive contract at its own boundary. Structural composition needs
no flattened contract, constraint enumeration or runtime metadata.

`Assume<K>` is private to `then.rs`. It supplies only `K` for a hypothetical transfer calculation. Never
construct or admit a plan with this evidence. The `Carries` implementation deliberately has no
`Applicable` premise. A rule can require several other keys on real inputs. It can even lose `K` in
the first step and reestablish it in the second. Requiring both steps to carry `K` would miss that case.

#### Compilation Cost

Each `After` adds one type constructor and no runtime storage. A `Then` tree still stores its configured
rules. Track three separate quantities.

- **Evidence depth** counts static calls along a path. At the compatibility baseline the
  [analyzer and logical rules](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-logical-optimizer/src/lib.rs) with
  [session overrides](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-session/src/optimizer.rs) give six analyzer registrations and 37 logical
  registrations per round. The [physical schedule](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-physical-optimizer/src/lib.rs) has 35 with
  join reordering enabled by the [session default](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-common/src/config/application.yaml) and 34
  without it. With separate calls for lowering and the optional round this gives `6 + 2 + 35 = 43` outer
  layers for these registrations. A disabled `Optional` still contributes its layer. Other planning work can add more.
- **Trait proof depth** for one key counts consecutive conditional steps back to an unconditional guarantee.
  Count both the `Satisfies` and `Provides` goals at each step. A proved unconditional
  guarantee ends that search while the type keeps its nesting.
- **Specialization count** depends on how many distinct input histories reach a generic pipeline. Share
  concrete entry points and keep expensive work in ordinary methods. Let a combinator specialize its control
  flow only on the rule type. Limit orchestration generic over `C` to thin calls.

Repeat the synthetic rustc probes with the blanket implementation and rules in separate crates. Earlier
measurements of direct output implementations cannot establish a depth limit for this design. Measure
clean and incremental builds, diagnostics, trait resolution, generated code size and specialization on
real schedules before setting limits.

The [SQL parser](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-sql-parser/src/parser.rs) uses explicit recursion boundaries and its
[derive macro](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-sql-macro/src/tree/parser.rs) boxes selected parsers. Parser combinators branch
broadly. Outer `After` layers form a linear chain, but `Then` nests rule types and introduces intermediate
evidence goals. Measure left-associated chains, balanced groupings, singleton carry queries and both loop
applicability checks. Counting outer layers alone misses that work.

#### Optional Execution and Bounded Iteration

The engine can skip an optimization or run a bounded number of rounds. Both controls operate on graphs.
The rule type determines dispatch. Neither control specializes execution on the input evidence.

```rust
pub struct Optional<R> {
    rule: R,
    enabled: bool,
}

pub struct FixedPoint<R> {
    rule: R,
    maximum_iterations: usize,
}

impl<R: Skippable> Optional<R> {
    pub fn new(rule: R, enabled: bool) -> Self {
        Self { rule, enabled }
    }
}

impl<R: Skippable> FixedPoint<R> {
    pub fn new(rule: R, maximum_iterations: usize) -> Self {
        Self { rule, maximum_iterations }
    }
}

impl<R: Skippable> Rule for Optional<R> {
    fn apply(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        if self.enabled {
            self.rule.apply(graph)
        } else {
            Ok(graph)
        }
    }
}

impl<R: Skippable> Rule for FixedPoint<R> {
    fn apply(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let mut remaining = self.maximum_iterations;
        while remaining > 0 {
            remaining -= 1;
            let before = stability_key(&graph)?;
            graph = self.rule.apply(graph)?;
            if stability_key(&graph)? == before {
                break;
            }
        }
        Ok(graph)
    }
}

impl<R: Skippable + Applicable<C>, C> Applicable<C> for Optional<R> {}

impl<R, C> Applicable<C> for FixedPoint<R>
where
    R: Skippable + Applicable<C> + Applicable<After<R, C>>,
{
}
```

Check the inner rule even when disabled or given zero fuel. For iteration, check both the first call
on `C` and the next call on `After<R, C>`. This replaces a rule-wide repeatability marker. A primitive that
drops a requirement fails the second check. A sequence can repair the loss before the next round. The
two bounds let Rust check that case directly, at the cost of another trait goal. Under the
[closed evidence algebra](#structural-evidence-laws), all later rounds have the same available keys as the
first output. Revisit this argument before admitting cross-key implications or history-dependent bounds.

`Skippable` records a semantic permission for a reviewed rule. For every admitted use, identity must be an allowed result.
Grant it only to optimizations sharing a refinement relation and interface for which the permission
composes. The `Then` implementation relies on this common contract, including compatibility of intermediate
worlds, effects and diagnostics. The unchanged path skips the entire sequence. Prove that the wrappers
preserve this permission as well. Keep required diagnostics, coercion, elaboration and effects outside
skippable work. `TypeCoercion` has no such permission.

Evidence idempotence neither makes the graph stable nor licenses semantic repetition. Require a proof for
every loop schedule that successive calls preserve the semantic domain, external assumptions, diagnostic
policy and resource invariants. Restrict raw graph calls to the typed wrapper and verified internal
compositions. A `Rule` implementation alone cannot establish entry or reentry conditions. Reserve a bounded
allowance from the shared statement budget, accounting for nested loops and comparisons. Zero fuel returns
the input. Exhaustion returns the last valid graph without claiming convergence. Mandatory resource failures
remain diagnostics.

`stability_key` computes an owned canonical description of the state relevant to the next round, including
effects and use sites. Bound its size. Confirm equality exactly after any hash match. Prove separately that
equal keys license early termination and, before claiming a fixed point, that applying another round yields an
equivalent state under the specified stability relation. Include evolving rule state in the comparison or use
a specialized coordinator. This comparison is part of optimization. It does not scan proof predicates.

#### Evidence for Unchanged Paths

For `W` equal to `Optional` or `FixedPoint` the unchanged and executed paths must agree on any promised
key. Write `Known(C, K)` for `C: Satisfies<K>` and `Carries(R, K)` for `R: Carries<K>`. For an
applicable input the intersection is

```text
Known(After<W<R>, C>, K)
  ↔ W<R>: Provides<C, K>
  ↔ Known(C, K) ∧ Known(After<R, C>, K)
  ↔ Known(C, K) ∧ Carries(R, K)
```

Use a single recursive bound on `C`. The inner carry query is independent of its input history. Both
wrappers forward `Carries<K>`, including through nested sequences.

```rust
impl<R: Skippable + Carries<K>, K: Constraint> Carries<K> for Optional<R> {}
impl<R: Skippable + Carries<K>, K: Constraint> Carries<K> for FixedPoint<R> {}

impl<R, C, K: Constraint> Provides<C, K> for Optional<R>
where
    R: Skippable + Carries<K>,
    C: Satisfies<K>,
{
}

impl<R, C, K: Constraint> Provides<C, K> for FixedPoint<R>
where
    R: Skippable + Carries<K>,
    C: Satisfies<K>,
{
}

impl<R: Skippable> Skippable for Optional<R> {}
impl<R: Skippable> Skippable for FixedPoint<R> {}
```

A newly ensured key is unavailable if the input lacked it. A key the body drops is unavailable even when
the flag happens to be false. The same reasoning covers `FixedPoint<Optional<R>>` and
`Optional<FixedPoint<R>>`. Neither the flag nor the iteration count appears in the evidence.

#### Registering Optimizations

The physical schedule can select join reordering at runtime. The logical optimizer iterates the optional
round. The schema-only example below stops short of execution and needs no subquery lowering. The same
round after `LowerSubqueries` carries `Decorrelated` through both simplifications and the optional
projection removal, including when zero rounds run.

```rust
// sail-plan-optimizer/src/physical/join_order.rs
#[rule(
    method = reorder,
    requires(ColumnsResolved, WellTyped, ImplementationsSelected),
    ensures(ColumnsResolved, WellTyped, ImplementationsSelected),
    preserves(FunctionsResolved, SourcesPrepared, DomainsConsistent, Decorrelated),
)]
pub struct JoinReorder {
    maximum_relations: usize,
    proposal: JoinProposal,
}

impl JoinReorder {
    fn reorder(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        replay_join_order(graph, &self.proposal, self.maximum_relations)
    }
}

// sail-plan-optimizer/src/optimize/projection.rs
#[rule(
    method = eliminate,
    requires(ColumnsResolved, WellTyped),
    ensures(ColumnsResolved, WellTyped),
    preserves(FunctionsResolved, SourcesPrepared, Decorrelated),
)]
pub struct EliminateRedundantProjections;

impl EliminateRedundantProjections {
    fn eliminate(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        eliminate_redundant_projections(graph)
    }
}
```

Implement each permission in the optimizer beside its rule after proving it. The schedule illustrates the schema
consumer. Assume that earlier mandatory analysis supplied the three entry facts. Coercion and its
diagnostics always run. The final simplification can exploit expressions exposed by projection removal.

```rust
impl Skippable for JoinReorder {}
impl Skippable for SimplifyPredicates {}
impl Skippable for EliminateRedundantProjections {}
```

The engine imports the analyzer and optimizer rules for this example in `schedule/logical.rs`.

```rust
use sail_plan_analyzer::TypeCoercion;
use sail_plan_optimizer::{EliminateRedundantProjections, SimplifyPredicates};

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

Coercion establishes `WellTyped` and `ColumnsResolved`. Each simplification ensures the former and carries
the latter. Projection removal requires and ensures both. Both survive the optional step, every complete
round and zero iterations. Neither the round nor this consumer requires `Desugared` again. For a round of
inferred type `R` and entry evidence `E` the single result is `Plan<After<FixedPoint<R>, E>>`. There is no
separate round declaration or contract to maintain.

In the physical schedule the engine requests a `JoinProposal` for the current snapshot.
The service runs optimizer search and returns the proposal as data. Use a checked constructor for
`JoinReorder`. When disabled, skip search and retain the input order. `Optional<JoinReorder>` retains `ImplementationsSelected` when supplied. Recheck
or reselect the strategy on every rebuilt join, restore output positions and keep the last legal tree when
a proposal is rejected. A rule that leaves choices pending must omit that guarantee.

Keep specialized composite rules for shared subplans, external feedback and restarts that cannot be expressed
by structural composition. Establish the initial invariant, prove each step and every successful exit, and justify
failures. A restart uses the saved graph and its own facts. It must consume a bounded resource without
resetting the shared budget. Never reuse evidence from a discarded attempt.

#### Branches

When arms produce different evidence types, call the same generic consumer separately in each arm. If a single
plan must leave the branch, register the conditional transformation as a composite rule `R` with a single
result `Plan<After<R, C>>`. Prove every unconditional guarantee and each input-to-output implication for
**all** successful arms, including a no-op or rejected proposal. For instance, if only one arm rebuilds slots,
the join point may preserve `ColumnsBound` only when every arm maintains valid bound slots whenever the input
had them. Otherwise omit it and schedule binding before the next consumer that requires it.

Use `Plan::apply` for static composition. In authorized schedules restrict raw `Rule::apply` calls to the
typed method and verified compositions. Prove any specialized control flow separately. Runtime choices
never determine the depth of an evidence type.

### Shared CTE Feedback

Use [the CTE coordinator](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-plan/src/shared_cte.rs) as the behavioral baseline. Decisions are per
definition and per site. Optimize from a saved analyzed snapshot so a declined sharing choice can be undone.

1. Analyze each definition once in dependency order. Give each reference a fresh schema map. Split eligible
   deterministic projections into readers. Leave volatile computations in the body.
2. Optimize with readers behaving like scans. Record each projection, pushed predicate, residual and limit.
   Group compatible deterministic readers by equal row demand. Union the needed columns, retaining keys and
   hidden operands. Inline isolated or incompatible sites and restart from the saved snapshot.
3. For a must-share body, evaluate once. Preserve per-reader residuals and limits. A combined filter must
   cover the union of all demands and preserve evaluation effects. When in doubt compute the unrestricted
   body. A limited reader cannot limit another reader.
4. Propagate narrowed fields and recheck dependents. Retain the public analyzed interface even when internal
   fields become non-nullable. Plan bodies before readers. Physical feedback considers memory limits, spill
   support, retention, whether the consumers hold output and repeated nested-loop build reads. Decline only
   optional sharing. Replan with the declined sites excluded.
5. If no decline is needed, allow one restriction round when **all** readers supply safe early dimension key
   restrictions. Use the union of their required keys, retain the original joins and skip must-share bodies.
   Revalidate reader mappings and partition facts.

Record exclusions and narrowing monotonically on stable sites of the saved input. Charge new sites and
restarts to the shared budget. If speculative optimization fails, retry using the valid conservative strategy,
retaining mandatory sharing. An upper bound using only the number of definitions misses multiple sites and
fields.

### Preparing Reads

Preserve the sequence in [physical plan creation](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-session/src/planner.rs). Detect the stream
domain on the optimized graph, share eligible scalar bodies before allocating distinct sources, attempt
metadata rewrites on eligible batch patterns, prepare async calls and refresh nested nullability casts. Expand
format fragments with the selected domain. Revalidate every imported expression and field.

Resolve `Scan.source` through `PlanResources` for the stable key, unprojected schema and declared
capabilities. Validate `Scan.snapshot` against the same source. `ScanRead` records the requested projection,
returned mapping, pushdown decisions, residual expressions, optional skip/fetch, file metadata demand and
prepared layout for that site. Two reads of the same snapshot can use different layouts. Residual references
identify outstanding checks. Assign each check to exactly one evaluation site, such as a retained `Filter`, to
avoid duplicate evaluation. Statistics distinguish `Exact`, `Estimate` and
`Unknown`, with lineage to a precise snapshot, filtering stage, projection and partition scope. Include row
and byte counts, per-column bounds, distinct and null counts. Invalidate dependent facts on casts, deletes or
inexact filtering unless a transfer law applies. Cost estimates can affect search only.

Try metadata aggregates **before** full manifest expansion. Cover Delta and Iceberg scalar aggregates, Delta
grouped partition counts and empty-projection limit shortcuts. Require exact eligibility for the selected
snapshot, filters, deletes, nulls, overflow, grouping and empty input. For example, an empty global count
emits one zero and an empty grouped count emits no rows. An unavailable statistic declines the shortcut. A
provider error follows its classified error policy.

A logical pushdown is an offer. Retain the original filter, its inputs and any enclosing limit until
preparation acknowledges the exact predicate at that snapshot. A downgrade to inexact or unsupported must
leave the residual in place. If a previous speculative step removed it, rebuild from the saved input. Only a
confirmed exact filter may replace a local check.

**Pushdown contract.** Let `B` be the snapshot bag after mandatory visibility and delete rules. Let `E`, `I`
and `U` be conjunctions of exact, inexact and unsupported predicates. Selection keeps only SQL true. For
total, pure, occurrence-independent predicates the returned candidate bag `C` before projection and slicing
must satisfy

```text
select(E AND I, B) ≤bag C ≤bag select(E, B)
select(I AND U, C) = select(E AND I AND U, B)
```

The inequalities hold for every row multiplicity. Preserve sequence and partition requirements independently
where demanded. Keep all residual columns until rechecking `I` and `U`. Accept an exact decision only with
matching type, null, collation, timezone and error semantics. Binary bounds cannot justify pruning under an
incompatible collation without a separate soundness law. A filter that may fail or affect state stays at its
evaluation site unless the provider preserves that behavior. Check all crossed computations too. Even a total
predicate can hide a demanded error if moved below a failing projection.

Never apply fetch or skip before an outstanding residual without a separate proof. With rows `[0, 1]`, an
inexact candidate containing both and predicate `x > 0`, pushing fetch one returns no rows instead of `[1]`. A
new physical pushdown must update `ScanRead` for that site and recheck its contract against the same snapshot.
If
preparation cannot be updated, retain the filter.

### Formats, Commands and Effects

Replace the logical-plan arguments and results of
[DataSource](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-common-datafusion/src/datasource.rs),
[LakeSource](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-common-datafusion/src/lakesource.rs),
[LakeProcedureProvider](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-common-datafusion/src/lakeprocedure.rs) and streaming source callbacks.
In `sail-plan-service`, a `FormatPlanner` adapter accepts typed read, write, row-level and procedure
requests with declared input ports. It returns an inline `PlanFragment`, a port map and
immutable payload descriptions. The engine checks arity, output fields, domain, snapshot, effects and
placement during import. The backend `KernelFactory` opens only validated implementations. Keep
server adapters out of worker format dependencies.

Use ordinary joins, filters, projections, aggregates, sorts, barriers, key distribution and writer nodes
wherever possible. A format-private operator declares a versioned kind, port schemas, exposed expression
slots, required and guaranteed properties, ordering barriers, repetition policy, effects, placement, payload
type and worker capability. Require a registered semantic contract or treat the operation as opaque and forbid
movement across it. Its runtime implementation remains a named assumption. For example,
[Iceberg delete application](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-iceberg/src/physical_plan/delete_apply_exec.rs) has a child,
requires a single partition and must retain position-sensitive ordering when applying positional deletes.

| Path                                           | Visible Work                                                                                                                                                                                     |
| ---------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Listing, registered partitions, system, Python | Schema inference, option precedence, partition filters, file enumeration, projected fields, metadata access and runtime source                                                                   |
| Delta and Iceberg                              | Log replay or manifest reads, versioned files, deletes, schema adaptation, data scan and any post-scan check                                                                                     |
| Insert, CTAS, streaming sinks                  | Assignment, defaults, generated and identity columns, checks, partition and writer order, file or console/noop output, commit where applicable                                                   |
| Merge, update, delete                          | Pin the target with self-reads, preserve clause order and cardinality checks, expose copy-on-write or merge-on-read, deletion vectors, change feed and publication                               |
| Maintenance and checkpoints                    | Plan procedure inputs, barriers, worker results and coordinator work for optimize, vacuum, file rewrites, clone, convert and checkpoints. Preserve deferred publication and post-commit actions. |

### Statement Resource Registry

Create one `ResourceRegistry` per statement in `sail-plan-backend`. Resolve stable keys under the statement identity,
authorization scope and requested versions. Entries own live providers, executable functions, snapshot pins,
access leases and cleanup guards. Keep credentials, mutable lookup caches, connection pools and executable
handles outside the graph. A `StatementLease` retains the registry and the resources required by its readers.
Retiring an old graph cannot invalidate a lease held by another reader. The backend can share an underlying
service or pool across statements while checking access separately for every binding. Retain the existing
access cleanup guards. A stored or decoded plan cannot acquire credentials by guessing a handle.

#### Snapshot Acquisition

Before loading a current version, derive a statement-local `SnapshotAcquisitionKey` from the provider,
canonical table or metadata origin and selection policy. The provider defines which requests must observe
one read boundary. Include options that change that boundary. Exclude scan sites, projections, filters and
metadata-only versus full reads. Nested queries, CTEs, views, auxiliary reads and self-reading writes use
the same registry. Check authorization separately for every use.

For Delta, use the [canonical table identity and catalog-managed mode](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-delta-lake/src/table/mod.rs).
For Iceberg, [live reads](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-iceberg/src/lake_source.rs)
of the same origin share a metadata version. Resolve each mutable branch against that metadata. Different
branches may select different data snapshots. Keep explicit time travel and change-feed requests separate
from the live pin and honor their own selectors.

1. Atomically claim a vacant entry before loading the version. Concurrent requests for that key wait for
   the same acquisition. Release the registry lock during I/O so unrelated tables can load concurrently.
   A request that finds a ready entry reuses its pin immediately.
2. Validate the acquired boundary and install the pin in `LakeSnapshotPins` before waking waiters.
   Every reader derives its concrete `SnapshotKey` from the pin and its selector. Retain the pin across
   planning restarts. If a later read needs files, load them at the pinned version or fail.
3. On failure or cancellation of the acquisition, wake all waiters with the failure and release provisional
   resources. Discard late replies from that acquisition. Once a reader has observed a pin, never replace
   its boundary within the statement.

#### Command Publication

During analysis, ordinary explain and optimization, planning services may perform declared reads and
acquire leases. They cannot publish a write. Execution advances a command through preconditions, staged work, commit and
post-commit actions.
Deduplicate task attempts by logical output and select one successful attempt per required partition. A driver
commit consumes the complete winning set once. Retry publication only when the provider supports an
idempotency key or can establish the prior outcome. An uncertain outcome requires reconciliation. Abort
unpublished work on failure. Report post-commit failure without replaying an already published action. Release
leases after the last reader or task, including early exits, cancellation and failed compilation.

## 7. Physical Planning and Execution

### Selecting and Checking Strategies

Selection matches on `Operator` and fills the fields of each family. The predicate for
`ImplementationsSelected` visits all reachable operators, including auxiliary roots. Match exhaustively on
operator variants, each applicable `Resolvable` and the family strategy variants. Use no wildcard success
case.

- Reject a pending required choice or layout. Check each known payload against the resolved semantic fields,
  input schemas, output mapping, state contracts and frozen capabilities. Missing prerequisites fail the
  check. For a `Filter` check that the one supported kernel can handle the predicate and schema. There is no
  strategy slot to populate.
- Rust prevents a family mismatch in a constructed graph. It still permits a hash strategy with unsupported
  keys, an invalid build side or a partial sort with an out-of-range prefix. Reject these combinations in the
  family checks. An external codec must also reject unknown tags, wrong payloads and impossible combinations
  before issuing evidence.
- A locally valid choice determines obligations on its inputs. For `JoinStrategy::Hash` with
  `HashJoinPartitionMode::Partitioned`, derive the two key distributions and their alignment constraint.
  Selection can succeed on two unsorted, unpartitioned scans. `RequirementsMet` requires compatible actual
  routing, including partition counts and hash semantics. Preserve already compatible inputs and insert
  explicit exchanges for the others.

Keep the two predicates independent. The selection rule must justify a legal completion for each proposed
baseline. If a later choice makes enforcement impossible, backtrack to a legal alternative or report a
justified diagnostic. Recheck affected consumers after replacing a strategy, changing a state layout or
inserting an enforcer. A new operator must itself have all its decisions settled before a rule can claim
`ImplementationsSelected`.

### Property Calculus

Each operator derives `provided(relation)` bottom up and `required(relation, port, demand)` top down. The first
describes guaranteed properties. The second expresses obligations on one input **and** any alignment
constraints across inputs. Never read optimistic cached facts supplied by a search algorithm. Version
temporary caches by snapshot and invalidate affected ancestors. Use conservative defaults for opaque
operators.

- **Distribution** includes single, unknown with count, hash with ordered keys and hash family/version/seed,
  range with comparable split identity, row or batch round robin, and coalesced groups. Track count separately
  from distribution quality. A user repartition fixes intent. Unknown with four partitions does not imply a
  four-way hash. Aligned joins require compatible routing on both sides, including null and collation policy.
- **Order** is a set of lexicographic alternatives with direction, null placement, comparison semantics and
  global or partition scope. Record preserved input ports and the origin of a query sort. Within-partition
  order alone cannot discharge a global requirement.
- **Equivalence** includes proven expression equalities, uniform constants including typed nulls,
  per-partition constants, unique keys with null treatment and functional dependencies with determinants and
  dependents. Normalize keys only under the appropriate equality. Drop facts invalidated by outer null
  extension. A per-partition constant can cease to be constant after a merge.
- **Execution** records boundedness, state growth, incremental/final emission, domain, partition and row-order
  sensitivity, replayability, effects and placement. Exact field maps propagate properties through projection.
  A filter preserves order and partition positions, but it changes the rows consumed by a seeded function.

`satisfies(provided, required)` must be sound. It can be incomplete. Match distribution, then check an allowed
ordering prefix modulo proven equivalences and constants. Insert the least disruptive legal enforcer when
proof fails, using an exchange, local sort, ordered merge or gather. Preserve user-visible partition
boundaries. If no legal enforcer exists, reject the strategy. Re-derive facts after every structural change
and prove that enforcement covers all edges, including the root requirement that survives removal of temporary
guards. A later rule that changes routing must preserve `RequirementsMet` by proof or omit it and require
enforcement again.

### Rule Order and Ownership

Establish `ImplementationsSelected` before the physical rewrite schedule. A rewrite may replace a baseline
before enforcement if it reestablishes the facts required by the next rule. Use
[the registered physical order](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-physical-optimizer/src/lib.rs), including both projection
rules. Run structural rewrites before column binding. The implementation can fuse walks only after
establishing the same dependencies.

| Step | Work in Order                                                                                                                                                    | Critical Guard                                                                                                                                                  |
| ---- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1    | Add `OutputRequirements`, `AggregateStatistics`, `EliminateConstantJoin`                                                                                         | Use exact facts only. Preserve demanded input errors and output metadata.                                                                                       |
| 2    | `Optional<JoinReorder>`, `JoinSelection`, `SelectSemiJoinBuildSide`, `LimitedDistinctAggregation`                                                                | Keep cardinality filters visible for costing. Restore original output positions after a swap.                                                                   |
| 3    | `OptimizeCorrelationCasts`, `FilterPushdown`, `WindowTopN`, `WrapInputFileMetadataSource`, `PushDownInputFileMetadata`                                           | Retain correlation and overflow semantics. Preserve rank ties. Track the producing scan and materialize metadata before a shuffle can lose it.                  |
| 4    | `ResolveWriterInputs` immediately followed by `OffsetSafeRequirements`                                                                                           | Preserve explicit writer ordering, surviving query sort prefixes, distribution and fetch. Guard hidden sort keys. Never move a new sort below a nonzero offset. |
| 5    | `OptimizeScanPartitions`, `CombinePartialFinalAggregate`, `OptimizeAggregateOrder`, `ContextSafeProjectionPushdown`, remove `OutputRequirements`                 | Check scan work coverage and peer partition alignment. Preserve lambda and input-file scopes. Keep persistent output obligations.                               |
| 6    | `TopKAggregation`, `LimitPushPastWindows`, `HashJoinBuffering`, `LimitPushdown`, `TopKRepartition`, second `ContextSafeProjectionPushdown`, `PushdownSort`       | Use checked `skip + fetch`, retain global skip, preserve peer groups, barriers, window frames and aggregate state.                                              |
| 7    | `EnsureCooperative`, `PostFilterPushdown` with mixed numeric specialization, `PushDownStreamedJoinInputFileMetadata`, `RewriteInputFileMetadataFallback`         | Record kernel choices and dynamic links in the graph. No post-build structural rewrite.                                                                         |
| 8    | `KeepPartitionSensitiveInputs`, `RemoveSatisfiedKeyDistribution`, `RewriteExplicitRepartition`, `RewriteCollectLeftHashJoin`, `EnforceBarrierPartitioning`       | Remove only redundant optimizer exchanges. Protect user partitions, seeded values, monotonic identifiers, tail, offset and writer query partitions.             |
| 9    | Resolve physical CTE feedback, plan range samples, apply cluster rules, optimize exchanges, repair and check requirements, ensure scalar nullability, bind slots | Restart from the saved logical input for a declined CTE. Establish the listed guarantees for every side plan and branch.                                        |

Resolve [writer inputs](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-physical-plan/src/writer_input.rs) from partition keys, the target
count, explicit ordering and single-writer policy. Preserve requested partitions with `QueryPartitions`,
gather for `SinglePartition` or retain the selected child for `Passthrough`. For a keyed write without query
partitioning, require `KeyDistribution`. Decode dictionary columns where the writer requires plain values.
Track file order independently of query order. Remove the planning marker only after its requirements are
enforced and recorded on the sink.

**Search is untrusted.** Keep the existing
[join search](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-physical-optimizer/src/join_reorder/mod.rs), dynamic programming limits, greedy
fallback, floating-point costs, custom statistics and Parquet bin packing in `sail-plan-optimizer/src/search/`. Respect
relation and enumeration limits, fact-anchor heuristics and build, probe and output weights. Port
[statistics providers](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-physical-optimizer/src/statistics.rs) for windows, rank filters,
aggregates and hash joins. Search returns bounded proposals for the current input snapshot. The service
returns them to the engine for replay by the optimizer rules. The extracted code in `physical/proposals.rs` checks each proposal
and reconstructs the alternative with checked primitives. Keep candidate generation outside extraction.
A proposal never selects the next rule or carries evidence.

| Proposal         | Replay Conditions                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| ---------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Join tree        | Identify the eligible inner-join region. Require the same multiset of leaf occurrences, each exactly once. Treat outer joins, effects, sensitive ordering and unsafe expressions as boundaries. Reattach every original predicate exactly once at a legal scope. Check any additional early filter is implied, total and preserves multiplicity, for example a semijoin with distinct keys. Rebuild derived expressions and restore the original schema by binding. |
| Scan work groups | Start from immutable file identity, row-group identifiers and byte boundaries. Check each selected unit occurs once, without gaps or overlap, and preserve deletes, partition values, required order, fetch and group identity. Forbid count changes under aligned consumers unless jointly rechecked.                                                                                                                                                              |
| Specialization   | Identify a registered replacement with the same typed contract, null and error behavior. Numeric casts and kernel changes require an equivalence law for the actual domain.                                                                                                                                                                                                                                                                                         |

Reject stale or malformed proposals and keep the last legal alternative. No proof of optimality is required. A
validator that accepts a well-typed plan which silently drops a predicate would be inadequate.

### Distributed Correctness

Move the transformations of [JobGraph::try_new](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-execution/src/job_graph/planner.rs) into the
optimizer. Apply the following rules after local optimization and to all auxiliary roots.

1. Gather every effective global limit to one input partition, preserving required order and any local top-k.
   A local limit has zero skip.
2. For `HashJoinPartitionMode::CollectBuild`, derive the build port from `HashJoin.build_side` and use
   the other port as the probe. Apply the baseline `RewriteCollectLeftHashJoin` single-partition
   requirement to the selected build port. For a null-aware collected build, coalesce both inputs so one
   task sees the complete probe, including empty and null state.
3. For other collected builds, determine whether an output decision for a build row depends on matches
   across probe partitions. This includes full outer joins and outer, semi, anti and mark joins whose
   preserved or marked side is the build. With multiple probe tasks, switch these joins to partitioned
   mode and enforce aligned hash routing so one task owns each build row and all its possible matches.
   Preserve fetch below an exchange. Probe-side decisions alone allow independent tasks to read the
   complete build.
4. Retain the single-task exception to repartitioning when an empty build suppresses probe evaluation,
   the build has one partition and a bounded probe has computed keys. Coalesce **below** the probe
   projections and keep them demand-driven. Eager hashing can raise an error on an input that should
   never be evaluated.
5. Require a single probe partition for build-emitting nested loops. Introduce an explicit worker-to-driver
   exchange for driver commits and maintenance operations. Keep the driver root, barrier dependencies and
   preconditions intact.

Recompute these obligations after every build-side change. Keep logical left and right bindings, residual
ports, null extension and output order intact. For example, a right outer join building on the right must
emit an unmatched right row exactly once even if two probe tasks see no match. Reject an exchange placement that
would let both tasks independently emit that row.

### Exchanges in the Physical Plan

Represent data transfer with two ordinary relations in `graph/operator/exchange.rs`. One
`ExchangeWrite` describes a producer. Each use has its own `ExchangeRead`. The read points to the
write by `RelationId`, so every producer stays reachable in the same `PlanGraph`.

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

The write specifies how to route its input into channels, whether delivery is pipelined or blocking,
and where the producer can run. The read specifies how consumer partitions obtain those channels.
Require each read to reference a write and prohibit ordinary operators from directly consuming a write.
Record placement for the terminal computation on the root execution requirements. A local `Repartition`
can run within a task. A transfer can preserve partitioning, for example when sharing a materialized CTE.

```text
InputMode          = Forward | Merge | Shuffle | Broadcast | Rescale(count)
OutputMode         = Pipelined | Blocking
OutputDistribution = Hash(keys) | Range(order, splits) | RoundRobinRow | RoundRobinBatch | Channel
```

`Forward` reads the corresponding producer partition. `Merge` exposes all producer partitions for the
consumer to combine. `Shuffle` reads the selected channel from every producer. `Broadcast` gives each
consumer the whole materialized result. `Rescale` groups contiguous producer partitions with a
per-input count capped by the source count. `Channel` strips the routing column. Record positive output channel counts, blocking or pipelined mode
and whether a reader needs replay. Model scalars, shared CTEs, barriers and range dependencies explicitly.
Check acyclicity, arity, routing coverage, partition alignment, placement and blocking dependencies before
scheduling.

Physical rules in `sail-plan-optimizer` may move a filter below a write, reuse a producer or remove a
redundant exchange. Check all readers, including effects on shared evaluation, ordering, replication,
placement, barriers and range dependencies. Moving a filter required by just one reader below a shared
write could drop rows for another. Reestablish `ExchangesValid`, `RequirementsMet` and slot bindings
after changes. The final graph fixes these decisions before dispatch.

Derive [replica counts and backpressure](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-execution/src/job_graph/mod.rs) from consumption, with
checked arithmetic. Count one replica per forward, shuffle or rescale edge, one per consumer task for merge or
broadcast, and one for each split-point driver read. Keep at least one for the final output. Bound producer
progress by reader progress only for a single immediate reader that drains inputs in a known order without
choosing producers by data. Otherwise retain or spill results independently of the reader to avoid deadlock.

Materialize the **complete** build once when repeated tasks could see different rows, including a limit above
a shared exchange or file-backed selection. A reproducible inline build needs an explicit repeatability proof.
Restore promised order after shuffles before materializing. Keep one scalar producer for all its readers.
Shared bodies in a sample and its main query retain the same binding.

For range repartitioning, one partition bypasses sampling. Otherwise require a bounded input and positive
sample size. Give each range occurrence a stable split binding shared by all copies in nested samples. Project
keys into a separately checked sample plan. Recompute only repeatable, total inputs and keys. Otherwise
materialize the rows and keys once or decline the strategy. Reuse the initial sample for skew detection and
split selection, resample selected partitions and compute ordered split points on the driver. Constrain the
downstream count to `1 ≤ actual ≤ requested`. Keep local empty partitions where required. A cluster shuffle
may shrink only through the declared range parameter. Block affected stages until binding, retain required
producer outputs and recheck all waiting descendants including rescale, count-sensitive operators and channel
bounds. Never mutate a running stage. This is the only allowed specialization of a scheduled topology, using a
checked instantiation that produces a fresh snapshot.

### Statement Dispatch and Admission

Define the new [JobRunner](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-common-datafusion/src/session/job.rs) interface and its owning `JobService` in
`sail-plan-backend/src/job.rs`. The runner accepts a backend `CompiledStatement` that owns the graph
and a `StatementLease`. Keep the legacy interface available until cutover. Leave cancellation and
low-level lease helpers in `sail-common-datafusion`. Local, driver and worker tasks share the backend
`KernelFactory`. Scheduling, backpressure, cancellation, Flight, storage and Celeborn remain in
`sail-execution`.

**Typed dispatch.** In `sail-plan-engine/src/schedule/dispatch.rs` require all full-graph facts before
discarding the marker. Check additional command-specific guards in the corresponding consumer.
Only the schedule can construct `DispatchPlan`. It contains no lease or executable object.

```rust
pub struct DispatchPlan {
    graph: PlanGraph,
}

impl DispatchPlan {
    pub fn into_graph(self) -> PlanGraph {
        self.graph
    }
}

pub(super) fn dispatch<C>(plan: Plan<C>) -> DispatchPlan
where
    C: Satisfies<Desugared>
        + Satisfies<ColumnsResolved>
        + Satisfies<FunctionsResolved>
        + Satisfies<WellTyped>
        + Satisfies<SourcesPrepared>
        + Satisfies<EffectsPlanned>
        + Satisfies<DomainsConsistent>
        + Satisfies<Decorrelated>
        + Satisfies<ImplementationsSelected>
        + Satisfies<RequirementsMet>
        + Satisfies<ExchangesValid>
        + Satisfies<ColumnsBound>,
{
    DispatchPlan { graph: plan.into_graph() }
}
```

Discharge each dispatch bound independently. A final `BindColumns` rule can ensure `ColumnsBound` and carry
forward `SourcesPrepared` conditionally if binding preserves the resource references and read contracts. In
that case dispatch also needs evidence for `SourcesPrepared` on the input to `BindColumns`. If an earlier
producer omitted that fact, a later rule must establish it again.

**Service handoff.** The service owns the only code that needs both the typed engine result and the
live lease. It consumes the completed result for the current operation. Public planning APIs never
accept an arbitrary graph for execution.

```rust
// sail-plan-service/src/compile.rs
fn bind(result: DispatchPlan, lease: StatementLease) -> PlanResult<CompiledStatement> {
    CompiledStatement::try_new(result.into_graph(), lease)
}
```

**Backend admission.** `CompiledStatement` has private fields. Its checked constructor accepts core
data and a backend lease. Treat the graph as untrusted. Check storage, the canonical core predicates
corresponding to every dispatch bound and the applicable command guards. Match the statement context,
authorized operation and access scope to the lease. A structurally valid graph alone grants no authority.
Check once at this boundary, independently of the static evidence used to sequence rules.

Walk reachable references and resolve their stable keys in the authorized `ResourceRegistry`. Match
provider and function versions, snapshot identity, schema or signature, capabilities and lease validity.
Fail on missing, expired or conflicting bindings. Never fall back to an unpinned version or select an
overload by display name. Keep the map from local indices to objects specific to this graph and lease.

### From Exchanges to JobGraph

Use the same `PlanFragment` representation for format imports and execution. Each fragment owns a
compact `PlanGraph` with local identifiers. Add `Operator::Input(FragmentInputId)` as a leaf.
Its index selects a declared port in this fragment. A complete statement admits no such free ports.
Resolve all format ports on import. Only executable fragments may reach the task runner.

```rust
pub struct PlanFragment {
    pub graph: PlanGraph,
    pub inputs: Vec<FragmentInput>,
    pub output: FragmentOutput,
    pub parameters: Vec<ParameterDeclaration>,
}

pub struct FragmentInput {
    pub schema: OutputSchema,
    pub domain: Domain,
    pub partitioning: Partitioning,
    pub ordering: Ordering,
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

Use `Inline` for a fragment to be imported into another graph, `Result` for the terminal relation or
command, and `Exchange` for a producer. Each input describes the data **after** its read mode takes
effect. Preserve hidden fields, attribute bindings, partition counts, ordering and domain. Declare
typed scalar and range parameters separately from row inputs. Record task count, output properties,
replay requirements and input consumption order in `FragmentProperties` for executable outputs.
Represent a pending range count by its declared parameter and bounds.

**Checked extraction.** Implement a pure graph operation in `sail-plan-core` using checked import and
compaction. Its caller supplies the admitted statement root or the identity of a reachable write.
Return the owned fragment, its data dependencies in input order and its auxiliary dependencies.
Each data dependency records the original write identifier and read mode. Keep original identifiers
only during job assembly. Give the worker just the remapped fragment and its task bindings.

```rust
pub enum FragmentRoot {
    Statement,
    Producer(RelationId),
}

pub struct ExtractedFragment {
    pub fragment: PlanFragment,
    pub inputs: Vec<ExchangeDependency>,
    pub prerequisites: Vec<ControlDependency>,
}

pub struct ExchangeDependency {
    pub write: RelationId,
    pub mode: InputMode,
}

impl PlanGraph {
    pub fn extract_fragment(&self, root: FragmentRoot) -> PlanResult<ExtractedFragment> {
        // Import into a fresh graph and check its closure before returning.
        FragmentBuilder::new(self).extract(root)
    }
}
```

1. For the terminal fragment, start at the statement root and preserve its kind. For a producer,
   start at `ExchangeWrite.input` and copy its distribution and output mode into the output contract.
2. Import ordinary operators and expressions into fresh arenas. At an `ExchangeRead`, allocate a
   port, record its dependency and substitute `Input(port)`. Stop at that edge. Preserve each distinct
   read occurrence even when two ports read the same producer. Reuse local mappings for shared entries
   in the same evaluation context.
3. Follow auxiliary roots and explicit control dependencies too. Keep local computations in the
   fragment. Record cross-fragment scalar results, split points and barrier prerequisites as typed
   dependencies of the job. Preserve their producer, scope, ordering and evaluation count.
4. Trace the graph root **and all input, output and parameter contracts** before compaction. For
   `Hash(a + b)` retain the bound addition even if only the writer evaluates it. Remap every reference
   using a separate map per arena, including slots, symbols, nested types, literals, call sites,
   resource definitions and snapshots. Preserve stable external identities and the frozen context.
5. Check `FragmentClosed`. Every reference resolves locally or names a declared port, parameter or
   resource. No exchange operator, original arena reference, unbound capture or pending physical
   choice remains. Validate slots against local port schemas, including writer keys against the
   producer output. Derive the resource manifest from the resulting closure.

**Job assembly.** In `sail-execution` replace the [stage plan](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-execution/src/job_graph/mod.rs)
with `Arc<PlanFragment>`. Start with `extract_fragment(FragmentRoot::Statement)`.
For each new write, call `extract_fragment(FragmentRoot::Producer(write))`. Walk dependencies
in postorder. Memoize one producer stage per `ExchangeWrite` identity within the statement.
Independent writes with identical payloads can have different effects. Reject cycles and emit the terminal stage last. Resolve each data
dependency to `StageInput { stage, mode }` at the matching port index. Check that applying the mode to
the producer output supplies the advertised input contract. Keep placement, slot groups, control edges
and scheduling state in `JobGraph`. Derive routing, replica counts and backpressure from fragment
contracts. Keep all physical rewrites in the optimizer.

For example, a partitioned join with two shuffles has the following connected plan and decomposition.
Both writes use the same hash semantics and channel count.

```text
Project
  HashJoin
    ExchangeRead(Shuffle) → ExchangeWrite(Hash(a.k)) → Filter → Scan A
    ExchangeRead(Shuffle) → ExchangeWrite(Hash(b.k)) → Scan B
```

| Job stage | Fragment root and children              | Inputs in port order           | Output        |
| --------- | --------------------------------------- | ------------------------------ | ------------- |
| 0         | `Filter(Scan A)`                        | None                           | Hash on `a.k` |
| 1         | `Scan B`                                | None                           | Hash on `b.k` |
| 2         | `Project(HashJoin(Input(0), Input(1)))` | `(0, Shuffle)`, `(1, Shuffle)` | Result        |

The join fragment needs neither scan definition. A local graph with no transfers or external
dependencies yields one result fragment with no inputs.

### Worker Protocol and DataFusion Execution

**Dispatch tasks.** Check capabilities, placement, schemas and required implementations for the
whole job before issuing effects. The driver supplies range values through the backend. Accept only a
declared binding, preserve running stages and recheck affected descendants on a fresh snapshot.
Predecessors may run while their consumers wait. Retain cleanup and commit ownership on the driver.

Send a versioned Sail fragment with its manifest once per shared task definition. Pair it with job,
stage, partition and attempt identities, input modes, routes and replicas, output destinations and
bound parameters. Keep shuffle keys and range descriptions in the Sail output contract. Replace the
[serialized DataFusion partitioning expressions](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-execution/src/task/definition.rs)
on the unified path. Send scoped access references separately through the credential channel.

**Admit the fragment.** Decode the immutable description once per batch. Check storage and
`FragmentClosed` again on the worker. Reject `Inline` outputs. Match each port to the authorized
producer, mode and route. Check schemas, channel coverage and executable constraints. Require
`ParametersBound` for each issued task. Check the declared properties against the bound fragment.
Local execution uses the same checks. Only the backend can construct a validated task. This path
never constructs engine evidence.

Check the manifest against the decoded definitions, frozen context and attempt. Reject undeclared
dependencies, incompatible versions, excessive access and stale leases. Materialize resources in a
worker-local registry using authorized factories. For scans include pinned files and groups, byte
ranges, partition values, projections, residuals, schema mappings and format-specific read or delete
payloads as applicable. Resolve functions and extensions by version, signature and portable payload.
Require the selected snapshot and implementation. No catalog lookup or upstream graph is needed.
Retain leases through the last reader and recheck authorization on retry.

**Build a task-local DataFusion plan.** Adapt [task preparation](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-execution/src/task_runner/preparation.rs)
to construct fresh readers, an executable plan and a writer for each attempt. Only immutable
descriptions are shared. The execution crate supplies transport objects to the backend. Build the
task context from the frozen settings and worker runtime. Use the same path for local and driver
tasks. Driver-only command actions remain under the command protocol.

```rust
// sail-plan-backend/src/datafusion.rs
pub fn build_execution_plan(
    task: &ValidatedTask,
    inputs: &[Arc<dyn ExecutionPlan>],
    context: &TaskContext,
) -> ExecutionResult<Arc<dyn ExecutionPlan>> {
    check_input_contracts(task, inputs)?;
    let plan = lower_root(task, inputs, context)?;
    check_output_contract(task, &plan)?;
    Ok(plan)
}
```

1. In `sail-execution` create one `ShuffleReadExec` per declared data port from the checked routes,
   read mode and input properties. Pass the readers in port order with the validated fragment,
   resources, parameters and task context to `sail-plan-backend`.
2. Lower the fragment bottom up to `Arc<dyn ExecutionPlan>`. Substitute reader `i` directly for
   `Input(i)`. Build physical expressions from bound slots. Instantiate prepared scans and selected
   kernels, for example `HashJoinExec` with the recorded build side, keys, null policy, residual and
   partition mode. Preserve logical output positions. Fail on an unsupported choice. Never rerun
   analysis or physical optimization.
3. Verify Arrow schema, partition count and ordering against the declared contracts. Preserve duplicate
   display names positionally and support zero-column batches. Restore public names after any private
   positional mapping. Keep file assignments per partition so independent tasks cannot each scan all
   file groups.
4. Lower output routing expressions against the fragment result. In `sail-execution` attach
   `ShuffleWriteExec` for exchange delivery or use the terminal result sink. Strip any routing-only
   channel field from the payload. Execute the assigned partition with cancellation, metrics and
   tracing. Release unused readers on early exit, error or cancellation.

`ShuffleReadExec` and `ShuffleWriteExec` belong to execution. The worker never needs a serialized
DataFusion plan, an enclosing `JobGraph` or access to planning services.

Dynamic filters require declared producer and consumer sites, a sound monotone bound, compatible comparison
semantics and scope. Missing feedback means no extra pruning. Never delay a consumer waiting for a cyclic
dependency. Support local hash-join filters only where the state is shared. Preserve the
[multi-aggregate safeguard](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-physical-optimizer/src/filter_pushdown.rs) when a multi-aggregate
node produces dynamic expressions. A late or null-only update must never discard a possible result.

### Streaming Contract

Use `Batch` and `Flow` as explicit domains. The Connect syntactic streaming flag and the resolved stream
source are different observations. Mirror [stream rewriting](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-plan/src/streaming/rewriter.rs)
and [the event schema](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-common-datafusion/src/streaming/event/schema.rs).

- A source wrapper exposes events. A batch adapter lifts finite scans, ranges, empty relations and values.
  Reserve hidden position 0 for `_marker` (nullable binary) and position 1 for `_retracted` (Boolean). Shift
  user projections by two. Track domain by type even if user columns happen to have these names.
- Project the control fields unchanged. Forward markers through filters. Keep retraction flags aligned with
  data rows across projections, union, aliases and limits. A stream limit consumes literal skip/fetch over
  data rows on one partition. Preserve markers while open. The
  [existing limit](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-physical-plan/src/streaming/limit.rs) has an outstanding
  end-of-data/checkpoint issue. Stronger checkpoint guarantees require a separate protocol and tests.
- Console, file and noop sinks consume supported flow inputs. The
  [collector](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-physical-plan/src/streaming/collector.rs) requires a bounded, single-partition
  input for sinkless results, show and applicable explain paths. It drops markers and ignores retraction
  flags. Its final-result contract is valid for append-only data. Retracting collection needs an explicit
  stateful implementation before claiming final-table semantics. Preserve current restrictions on streaming
  offsets at scans, windows, aggregates, joins, sort, repartition, unnest, recursive or materialized CTEs and
  unsupported extensions. Existing barrier passthrough is not a checkpoint guarantee.

An incremental aggregate or join requires its own state, retraction, watermark, recovery and progress
contracts. A batch-equivalence theorem for an incremental fragment cannot justify enabling it in the current
flow runtime.

## 8. Semantics and Verification

### What a Proof Must Preserve

Define the independent semantics before implementing a rule. Use a world `W` of decoded symbols and types,
semantic options, statement time, catalog and source snapshots, function meanings, collation laws, access
policy and declared external behaviors. `W` interprets **stable identities**. A graph-local resource, integer
identifier or unvalidated property is never evidence for its own meaning. An extension introduced by
preparation must have an interpretation in that same world. Where new resources are allocated, prove their
interpretation extends the old one without changing it.

Separate three obligations for resources.

1.  **External answers.** State the contract of each catalog, provider or function answer in `W`. Boundary
    checks establish correlation, shape, authorized scope and consistency with known versions. A well-formed
    reply alone cannot prove that the provider returned the correct schema, function semantics or pinned rows.
    For each acquisition key assume that the registry publishes at most one read boundary per statement.
    Check every returned snapshot against that boundary and its selector. Record the provider and registry
    assumptions separately.
2.  **Graph interpretation.** Relate each reachable entry of `PlanResources` to its stable meaning in `W`.
    Prove that checked import of an admissible answer extends this relation and preserves existing meanings.
    For any used index, lookup after remapping must yield an equivalent decoded definition, including its
    transitive references. Prove that renumbering preserves binding and site distinctions. Under this relation,
    prove `FunctionsResolved` by lookup and signature compatibility and prove each synchronous rule using only
    the graph and declared hypotheses. No registry lookup belongs in the extracted computation.
3.  **Execution bindings.** Relate each object materialized through `ResourceRegistry` to the same definition
    in `W` for the required lifetime. Prove that lowering and fragment serialization preserve this correspondence.
    State the remaining assumptions about factories, authorization, pin retention and kernel behavior
    separately. A later capability or lease failure must be reported before using the object.

Use separate judgments for elaboration and execution.

```text
W, scope ⊢ syntax ⇓ analyzed | diagnostic
W, bindings, demand ⊢ plan ⇓ outcome
behavior(W, demand, plan) = (public interface, allowed observations of outcomes)
```

`bindings` supplies outer rows, lambda arguments, CTE materializations and scalar results. `demand` specifies
which input is read, how far, in which ordering and partition context, and with what sharing. An outcome
carries a trace and a result or a classified error. Traces expose observable calls, events, state changes and
effects. Include an emitted prefix when the consumer can observe it before failure. Internal buffering and
allocation are invisible unless they change the contract. Infrastructure faults and bounded-model exhaustion
are reported separately from SQL errors.

| Context                  | Observation                                                                                                                                                                            |
| ------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Public interface         | Relation or command root, result fields in order with duplicate names, logical types, declared nullability and metadata, domain and effect contract                                    |
| Unordered finite result  | Multiset of decoded rows, retaining duplicates and observable value representations                                                                                                    |
| Ordered or sliced result | Sequence subject to the promised order and allowed tie permutations. A slice must be a slice of one admissible input sequence.                                                         |
| Sensitive consumer       | Ordered vector of partitions including empty partitions, and the row or batch boundaries required by the consumer. Keep call sites, seeds and evaluation multiplicity when observable. |
| Command                  | Result or error and ordered externally visible effects, including publication outcome and post-commit state                                                                            |
| Flow                     | Every finite observed prefix of data, retractions, markers, errors and termination, with a separate progress obligation                                                                |

The demand and observation function are fixed by the original interface and context. A target cannot erase an
ordering requirement by deleting its sort. For a fixed world and demand, target behavior refines source
behavior if the interfaces match, at least one target observation is possible, and every target observation is
allowed by the source. The following standalone Lean definitions prove composition and equality for a unique
source observation.

```lean
import Std

namespace SailPlan

structure Behavior (Interface Observation : Type) where
  signature : Interface
  allows : Observation → Prop

variable {I O : Type}

def Refines (target source : Behavior I O) : Prop :=
  target.signature = source.signature ∧
  (∃ o, target.allows o) ∧
  ∀ o, target.allows o → source.allows o

theorem Refines.trans {a b c : Behavior I O}
    (ab : Refines a b) (bc : Refines b c) : Refines a c :=
  ⟨ab.1.trans bc.1, ab.2.1, fun o ha => bc.2.2 o (ab.2.2 o ha)⟩

theorem Refines.exact {a b : Behavior I O}
    (ab : Refines a b)
    (unique : ∀ x y, b.allows x → b.allows y → x = y) :
    ∀ o, a.allows o ↔ b.allows o := by
  obtain ⟨x, hx⟩ := ab.2.1
  intro o
  refine ⟨ab.2.2 o, fun ho => ?_⟩
  exact (unique x o (ab.2.2 x hx) ho) ▸ hx

end SailPlan
```

### Construction and Publication

For a graph `g` under construction, define `Prefix(g, h)` by equality of all old entries at their original
indices in every arena of `h`. Require stable interpretation of those entries under the same context.
Exclude the root from `Prefix`. If the original relation count is `n`, a successful `append` returns
`RelationId(n)` and a graph `h` with the following properties.

- `Prefix(g, h)` holds, the relation count is `n + 1` and the new relation contains the supplied operator.
- `h.root = PlanRoot::Relation(RelationId(n))` even when the old root was a command. Every new structural
  edge targets a valid earlier entry. The combined rank extends to the new relation.

A failed append leaves the relation sequence and root unchanged. Prove this for each error path in the
extracted mutable operation, including arithmetic and modeled allocation failures. A checked selection
preserves every arena and changes only the root on success. Expression, type, value and resource
insertions preserve the root. Compose prefix preservation transitively through both branches and
suspension. This proves saved identifiers still work when their relations are unreachable. It does not
establish that replacing a root preserves query meaning.

At publication prove a bijection from reachable entries to compact entries, including the selected root
with its original kind and every reachable exchange. For fragment compaction include all contracts
in the root set. Transport bindings, resource meanings and operator edges along this map. Prove the semantic claim for the selected result, independent of unused construction
history. State refinement of a rewrite against its original input root, never a temporary one.

### Plan Refinement

For **plan** refinement require representation safety, the declared contract on the respective input and
output, well-typed environments and agreement on external meanings for both graphs. Quantify over every
source-admissible world and demand. Require target admissibility in the conclusion, including the
interpretation of any new resources or functions. Establish realizable worlds for each supported fragment.
Check the root kind unconditionally, including on command rewrites.

Define logical interpretation by projecting each operator onto its semantic fields. Ignore strategy fields,
whether pending or known. For a join retain the inputs, kind, keys, residual and null policy. For a sort
retain the keys and scope. Prove by cases on `Operator` that changing only strategies leaves this
interpretation unchanged. This is a mathematical projection over the same graph. It preserves explicit
operations, including aggregate modes, exchanges and merges. Adding or removing those operations needs a
separate refinement proof.

Prove the checker for `ImplementationsSelected` equivalent to the conjunction of the operator-specific
legality judgments. For each admitted strategy prove a conditional simulation of its logical operation
assuming its declared port obligations, including observable ordering, demand and errors. Interpret a physical
node with outstanding requirements by its logical operation and pending port obligations. Require at least one
legal completion. For example, a partitioned join before exchanges still denotes all matching pairs.
Evaluating it partition by partition on unaligned inputs could silently lose matches. Enforcement and exchange
validation prove that actual routing discharges the obligations and implements that logical operation. The
`RequirementsMet` theorem supplies the required input-property premises from actual edges. Binding proves that
each slot reads the original attribute.

For both hash-join build sides, prove that every build row requiring a global match decision has one
owner with all possible probe matches. For null-aware collected builds, include the empty-input and
null flags in the simulation. Show that a build-side change preserves the logical port mapping.

For a subtree, quantify over all well-typed closing contexts with the declared input/output mapping. Prove a
local simulation for each allowed demand and show that each parent transfers such a demand to its children.
Include the joint behavior of all readers of shared state. A proof for one isolated occurrence cannot justify
duplicating a volatile CTE. For example, `[[a], [b]]` and `[[a, b]]` have identical flattened rows. Applying
`SparkPartitionId` distinguishes them. Demanding only bag equality at every node is unsound.

### Semantic Rules and External Contracts

Specify the following independently of the implementation in `evaluation/`. Use inductive finite execution or
a small-step relation with explicit input requests. Model nondeterminism by a set of allowed executions.
Record choices shared across reads in the environment.

| Subject                      | Required Law                                                                                                                                                                                                                                                                                                                                                   |
| ---------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Selection and expressions    | Keep true only. `NULL AND false` is false, `NULL OR true` is true, `2 IN (1, NULL)` is unknown. `CASE NULL WHEN NULL` falls through. Evaluate only demanded branches under the specified scalar or vector mask. Do not propagate errors from arbitrary children.                                                                                               |
| Comparison                   | Top-level `NULL = NULL` is unknown. Spark compares non-null structs fieldwise with nested nulls ordered consistently, so `struct(1, NULL) = struct(1, NULL)` is true. Grouping treats nulls as equal. Normal equality joins do not match top-level nulls. NaNs compare equal and above positive infinity. Signed zeros compare equal.                          |
| Collation and hashing        | A named comparison is a total preorder on decoded values. Equality agrees with canonical keys. Binary shortcuts require the corresponding equality or ordering property. Equal grouping keys have equal hashes under the same hash family. Observable output retains the original representative.                                                              |
| Functions                    | For each supported typed configuration give a meaning, evaluation mask, error set and result typing law. Strictness applies after evaluating demanded arguments. Stable calls use statement state. Model volatile and partition-sensitive calls by occurrence and state transitions. Prove each algebraic simplification against its actual function identity. |
| Sources                      | A supported request reads the pinned visible rows with the declared order, partition, metadata, pushdown, skip/fetch and error behavior. Statistics used for semantic changes are exact at that scope. A scan cannot choose an arbitrary bag to make a theorem true.                                                                                           |
| Projection, filter and slice | Map, keep or slice each demanded sequence. A false filter or zero local fetch preserves required empty partitions. Global fetch slices one admissible sequence after skip. Optional short circuits have explicit demand rules. Preserve error order for demanded rows and calls.                                                                               |
| Join and subquery            | Enumerate matching pairs with multiplicity. Outer padding, semi/anti existence, marks and null-aware decisions follow their own truth tables. Specify scalar cardinality, empty grouping and correlated environments before converting them to a join.                                                                                                         |
| Group and window             | Define grouping sets, null keys, empty input, distinct, filter, order, peer groups and frame endpoints. Partial update, state encoding, merge and finalization must simulate a legal single evaluation including overflow and errors. Permit regrouping or permutation only under the relevant law.                                                            |
| Distribution and exchanges   | Every input occurrence reaches exactly the contracted readers. Prove completeness and disjointness for partitioning and explicit replication for broadcast. Preserve row order where required. Composition through fragment ports simulates the connected graph, including barriers and one evaluation per materialization.                                    |

A deterministic function on a fixed ordered input need not be invariant under permutation. Floating-point
sums, order-sensitive windows, collated extrema with different representatives, unordered limits, samples and
arbitrary tie selection all need explicit reasoning. Uniqueness of **successful bags** yields equality only
between two successes. The stronger `Refines.exact` above requires uniqueness over the entire observation,
including errors.

### A Checked Example of Residual Filtering

Take one deterministic, total residual predicate and a stable Boolean candidate test. The candidate may admit
false positives. Every row selected by the residual must survive pruning. The theorem uses lists so the
conclusion preserves order and multiplicity as well as the number of partitions. The type `α` can include a
row-group identifier when pruning is decided per group.

```lean
import Std

namespace SailPlan

inductive Truth where
  | yes | no | unknown

def keep (p : α → Truth) (x : α) : Bool :=
  match p x with
  | .yes => true
  | _ => false

theorem residual_filter {α : Type} (p : α → Truth) (candidate : α → Bool)
    (sound : ∀ x, keep p x = true → candidate x = true)
    (rows : List α) :
    (rows.filter candidate).filter (keep p) = rows.filter (keep p) := by
  induction rows with
  | nil => rfl
  | cons x xs ih =>
    cases h : keep p x with
    | false => cases hc : candidate x <;> simp [List.filter, hc, h, ih]
    | true => simp [List.filter, sound x h, h, ih]

theorem residual_partitions {α : Type} (p : α → Truth) (candidate : α → Bool)
    (sound : ∀ x, keep p x = true → candidate x = true)
    (parts : List (List α)) :
    (parts.map (List.filter candidate)).map (List.filter (keep p)) =
      parts.map (List.filter (keep p)) := by
  simp [List.map_map, Function.comp_def, residual_filter p candidate sound]

example :
    (([0, 1] : List Nat).take 1).filter (· > 0) ≠
      (([0, 1] : List Nat).filter (· > 0)).take 1 := by
  decide

end SailPlan
```

The provider still owes the `sound` premise and the stable subsequence property. The proof does not cover
early fetch, failing predicates or redistribution. The next bridge lemma must show that the extracted rule
leaves precisely this residual at the correct port.

### Reference Execution

Implement a small pure reference interpreter for supported finite plans. Keep it independent of search, kernel
selection and Arrow. A run owns a mutable `ValueStore` and symbol pool seeded from graph literals, with
checked allocation of fresh results including strings and nested values. Return the store with the outcome or
decode the rows before leaving the run. An immutable graph alone cannot hold a computed value. Constant
folding imports a successful result into the owned graph only for a closed, legal evaluation. Leave an
unsafe or failing optional fold in place.

Use `Partitions = Vec<Partition>`, `Partition = Vec<Batch>`, `Batch = Vec<Row>` and explicit partition, batch
and row cursors. A batch boundary is not a partition boundary. Thread outer and lambda frames, scalar and CTE
stores, evaluation sites, per-partition seeds and demand through the interpreter. Higher-order calls extend
the lambda frame. Validate table and function replies against typed requests. A parameterized oracle may
choose an admissible outcome. A harness must be able to replay the choices.

Model a logical join by matching pairs. Interpret each `JoinStrategy` by its actual build, probe, comparison
and emission rules. Model aggregates using their declared intermediate states. Replay exchange routing and
fragment ports. Prove the implementation simulates the logical model. Keep the finite interpreter total with
checked resource bounds. Unsupported features and exhausted budgets are distinct from a successful empty
result and from a SQL error. Reference command execution produces a simulated effect trace only.

### Streaming Proof Boundary

For the current flow model prove preservation of finite prefixes under each supported transformation,
including marker visibility and termination. Prove progress relative to the source under fair scheduling and
input availability. A filter that consumes rows but emits none is legitimate. A target that stops consuming
forever while the source makes observable progress is not.

For a future deterministic, error-free, bag-valued incremental fragment, let `Δs(k,t)` be a finitely supported
integer change bag for source `k`, with nonnegative integrated snapshots `S(k,t)`. Give an explicit initial
result `R₀ = Q(S₀)`, including aggregates on empty inputs. The proof target at every complete epoch `t` is

```text
R₀ + Σ(1 ≤ i ≤ t) Δout(i) = Q(k ↦ S(k,t))
Δ(L ⋈ R) = ΔL ⋈ Rprevious + Lprevious ⋈ ΔR + ΔL ⋈ ΔR
```

The join equation applies to a bilinear inner bag join with a fixed predicate. Outer, anti and mark joins need
match-count transitions. A first match, for example, retracts the previous null-padded row. Require consistent
multi-source epochs, compatible watermark policy and no unaccounted late data or eviction. Prove the equation
for the actual rewritten operator and its state transition. It says nothing about observable order, effects or
checkpoint progress.

### From Rust Contracts to Lean

Use the Rust expansion of `#[rule]` as input to the pinned hax, Charon and Aeneas workflow. Extract
`Rule::apply` and the actual method it calls, including the receiver, configuration and helpers. Extract the
four `PrimitiveRule` functions `requires`, `ensures`, `preserves` and `carries` and each `Constraint::holds`. Check
that the selected method is the resolved call target. Verify `Plan::apply` once as the shared typed boundary.
Extract the actual generic bodies of `Then`, `Optional` and `FixedPoint` with their trait calls, comparison, budgets
and branches. Include any specialized restart logic. Phantom evidence stays in the Rust interface. There is no
separate Rust-to-Lean contract generator or manually maintained Lean list of rule requirements.

For each key `K` let `H(K, g)` mean that its extracted predicate returns true normally. For an individual
primitive rule `R` prove the following characterizations from its generated bodies. Each conjunction over no
keys is true.

```text
RequiresR(g)      ↔  ∧ H(K, g)                     for K in requires
EnsuresR(g′)      ↔  ∧ H(K, g′)                    for K in ensures
PreservesR(g, g′) ↔  ∧ (H(K, g) → H(K, g′))        for K in preserves
CarriesR(g, g′)   ↔  ∧ (H(K, g) → H(K, g′))        for K in ensures ∪ preserves
```

**Every Rust implementation that introduces or propagates static evidence must correspond to a sound
inference rule in Lean.** Rust checks applications of those rules. Lean establishes their validity.
Extracting a methodless marker implementation does not certify its intended meaning. Check both the
translation from Rust bounds to premises and the mathematical implication from premises to conclusion.

Write `X` for the distinct keys available from an evidence type `C`, `T(R, X)` for the keys available
from `After<R, C>` and `OK(R, X)` for applicability. Interpret a key by its canonical type identity.
The sets below are mathematical predicates on keys. Rust never needs to enumerate them. Restrict the
model to canonical keys, engine-produced histories and the concrete rules and compositions reachable
from authorized schedules, including their hypothetical `Assume<K>` calculations. Check the actual
trait implementations selected at those sites. External
implementations on unrelated types are outside this induction.

| Rust Implementation                      | Inference Rule                                                                                                                                   |
| ---------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------ |
| `Initial`                                | Start with the empty set after storage checks, including imports and deserialization.                                                            |
| `Assume<K>`                              | Use exactly `{K}` in a hypothetical premise. No graph admission follows.                                                                         |
| Primitive `Applicable<C>`                | Require `requires(R) ⊆ X`.                                                                                                                       |
| Blanket `Satisfies<K>` for `After<R, C>` | From `R: Provides<C, K>` expose exactly `K ∈ T(R, X)`. The derivation issues no plan.                                                            |
| Primitive `Provides<C, K>`               | `T(R, X) = ensures(R) ∪ (preserves(R) ∩ X)`.                                                                                                     |
| `Applicable<C>` for `Then<A, B>`         | Require `OK(A, X)` and `OK(B, T(A, X))`.                                                                                                         |
| Sequential `Provides<C, K>`              | `T(Then<A, B>, X) = T(B, T(A, X))`.                                                                                                              |
| `Carries<K>`                             | Derive `K ∈ T(R, {K})`. For a primitive use the output union, for a sequence use both transfers and for either wrapper forward the inner result. |
| Wrapper `Applicable<C>`                  | Require `Skippable` and `OK(R, X)`. For a loop also require `OK(R, T(R, X))`.                                                                    |
| Wrapper `Provides<C, K>`                 | `T(W<R>, X) = X ∩ T(R, X)` for either unchanged-path control.                                                                                    |
| `Skippable`                              | Supply a proof of identity admissibility, including the common refinement and interface premises at each composition.                            |

By induction over checked construction and `Plan::apply`, require `H(K, g)` for each known key. No
converse is needed. A true predicate may have no witness in `C`. For the blanket implementation, unfold
the selected `Provides` premise and use the corresponding primitive or combinator theorem on the actual
result. Never infer `H` from an arbitrary public trait implementation. Account for every path that can
produce a typed plan, including resumed work and restarts. At dispatch prove that erasing the marker
preserves the exact graph. Prove the backend admission, range and worker checks separately over
portable data. They never recover a Rust evidence type.

This is a proposed extraction target. The existing [common-utils scenario](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/hax.toml) does not establish
that the pinned tools can extract these particular trait implementations or macro-generated items. Check
generated paths, short-circuit evaluation and result types with a minimal scenario. If a trait item is
difficult to select directly, expose a concrete Rust forwarding function such as `type_coercion_requires`
calling `<TypeCoercion as PrimitiveRule>::requires(graph)`. Inspect the extracted body and dependencies. A stub or an
opaque external assumption standing in for that call does not meet the gate.

Interpret a predicate as a proposition only when its extracted computation **returns normally with true**. A
returned false means the constraint fails. A panic or divergence fails the totality obligation, even in an
operand ordinarily skipped by short-circuiting. Prove totality separately for every individual predicate, then
prove totality of the generated conjunctions and implications. In particular, `!holds(before) || holds(after)`
is true when the original predicate is false. This case alone provides no evidence about the output.

The following standalone model uses `Option Bool` to illustrate the distinction between normal Boolean values
and failure to return one. It is independent of the generated result type. `andThen` models short-circuit
conjunction. `impliesResult` models a preservation clause. `evidence_intersection` simplifies the static rule.
The carry lemmas apply to each key in the union of the output lists after predicate totality and reflection.
In `after_sound`, fix an admitted input and let `success` relate a receiver and graph to a successful result.
The abstract predicates describe the static rule for `After`. `compatible` uses a carried fact and an
unconditional guarantee together to justify the next call. `repeat_preserves` covers an arbitrary number of
successful iterations, including zero. The extracted proofs also need the termination, error and semantic
obligations below.

```lean
import Std

namespace SailPlan.Contract

def Holds (result : Option Bool) : Prop := result = some true

def andThen (a b : Option Bool) : Option Bool :=
  match a with
  | some true => b
  | some false => some false
  | none => none

theorem holds_and (a b : Option Bool) :
    Holds (andThen a b) ↔ Holds a ∧ Holds b := by
  cases a with
  | none => simp [Holds, andThen]
  | some a => cases a <;> simp [Holds, andThen]

theorem holds_empty : Holds (some true) := rfl

theorem and_total (a b : Option Bool)
    (ha : ∃ x, a = some x) (hb : ∃ y, b = some y) :
    ∃ z, andThen a b = some z := by
  obtain ⟨x, rfl⟩ := ha
  obtain ⟨y, rfl⟩ := hb
  cases x <;> simp [andThen]

def impliesResult (before after : Option Bool) : Option Bool :=
  match before with
  | some true => after
  | some false => some true
  | none => none

theorem holds_implication (a b : Option Bool) (ha : ∃ x, a = some x) :
    Holds (impliesResult a b) ↔ (Holds a → Holds b) := by
  obtain ⟨x, rfl⟩ := ha
  cases x <;> simp [Holds, impliesResult]

theorem evidence_intersection (known ensured preserved : Prop) :
    (known ∧ (ensured ∨ (preserved ∧ known))) ↔
      (known ∧ (ensured ∨ preserved)) := by
  constructor
  · rintro ⟨input, direct | ⟨keep, _⟩⟩
    · exact ⟨input, Or.inl direct⟩
    · exact ⟨input, Or.inr keep⟩
  · rintro ⟨input, direct | keep⟩
    · exact ⟨input, Or.inl direct⟩
    · exact ⟨input, Or.inr ⟨keep, input⟩⟩

variable {G : Type}

def Carry (fact : G → Prop) (before after : G) : Prop :=
  fact before → fact after

theorem carry_reflexive (fact : G → Prop) (x : G) : Carry fact x x :=
  fun h => h

theorem carry_transitive {fact : G → Prop} {x y z : G}
    (first : Carry fact x y) (second : Carry fact y z) : Carry fact x z :=
  fun h => second (first h)

theorem carry_weaken {fact : G → Prop} {x y : G} {ensured preserved : Prop}
    (key : ensured ∨ preserved) (direct : ensured → fact y)
    (keep : preserved → Carry fact x y) : Carry fact x y :=
  key.elim (fun h _ => direct h) keep

theorem after_sound {Key Receiver : Type}
    (known ensured preserved : Key → Prop) (fact : Key → G → Option Bool)
    (success : Receiver → G → G → Prop)
    (before : G) (input : ∀ k, known k → Holds (fact k before))
    (contract : ∀ receiver result, success receiver before result →
      (∀ k, ensured k → Holds (fact k result)) ∧
      (∀ k, preserved k → Holds (impliesResult (fact k before) (fact k result))))
    (receiver : Receiver) (result : G) (ran : success receiver before result) :
    ∀ k, ensured k ∨ (preserved k ∧ known k) → Holds (fact k result) := by
  obtain ⟨establish, carry⟩ := contract receiver result ran
  intro k evidence
  rcases evidence with direct | ⟨keep, prior⟩
  · exact establish k direct
  · have original := input k prior
    exact (holds_implication _ _ ⟨true, original⟩).mp (carry k keep) original

theorem compatible
    (requiresR ensuresR requiresQ ensuresQ fact : G → Option Bool)
    (r q : G → G → Prop)
    (hr : ∀ x y, Holds (requiresR x) → r x y →
      Holds (ensuresR y) ∧ Holds (impliesResult (fact x) (fact y)))
    (edge : ∀ y, Holds (ensuresR y) → Holds (fact y) → Holds (requiresQ y))
    (hq : ∀ y z, Holds (requiresQ y) → q y z → Holds (ensuresQ z))
    (x y z : G) (hx : Holds (requiresR x)) (known : Holds (fact x))
    (hxy : r x y) (hyz : q y z) :
    Holds (ensuresQ z) := by
  obtain ⟨ensured, kept⟩ := hr x y hx hxy
  have carried := (holds_implication (fact x) (fact y) ⟨true, known⟩).mp kept known
  exact hq y z (edge y ensured carried) hyz

theorem repeat_preserves (state : Nat → G) (invariant : G → Prop)
    (initial : invariant (state 0))
    (step : ∀ i, invariant (state i) → invariant (state (i + 1))) :
    ∀ n, invariant (state n) := by
  intro n
  induction n with
  | zero => exact initial
  | succ i ih => exact step i ih

end SailPlan.Contract
```

The `after_sound` theorem proves the evidence step for arbitrary keys and receivers. Its premises come from
the extracted rule proof and the entry evidence. The `compatible` example specializes a pipeline edge to a
single carried key. For a full pipeline apply the evidence step inductively at each intermediate graph. The induction example supplies the general invariant rule. The termination measure and the proof
that the actual coordinator produces these states remain separate obligations.

1. **Reflection.** Prove that the unique predicate for each `K` agrees with an independent mathematical
   definition. For `ColumnsResolved` relate a successful lookup to lexical scope and field identity. For
   `WellTyped` use typing derivations. Prove that the generated functions reflect the conjunction of precisely
   these meanings. For `TypeCoercion` the output theorem adds typing and reestablishes the three input facts.
2. **Primitive transformation.** For every admitted receiver assume representation safety, `RequiresR(g)` and explicit
   world and resource hypotheses. Prove any configuration invariant from construction or validation. Show that
   the named method on this receiver and graph returns normally. In particular, quantify over
   each proposed join order and `maximum_relations` for join reordering and over `maximum_iterations` for bounded iteration. On success
   `g′` prove storage safety, `EnsuresR(g′)`, `PreservesR(g, g′)` and the appropriate semantic theorem.
   Coercion must implement the language elaboration judgment. An optimization must refine its input in every
   admissible context. Prove justified diagnostics on failure and success for supported valid inputs with
   adequate resources. A function that always fails is insufficient.
3. **Evidence composition.** Between consecutive primitives, for each key required by `Q` select it from
   `EnsuresR(g′)` or
   take `H(K, g)` from the incoming evidence and apply the matching implication in `PreservesR(g, g′)`. If
   neither derivation exists, the edge is inadmissible. For example, after `SimplifyPredicates` the schema
   consumer gets `WellTyped` directly. Its `ColumnsResolved` requirement also needs evidence from before
   simplification. An implication alone cannot establish the consequent. Prove sound evidence propagation by
   induction on the static calls. Discharge world, ownership and budget premises separately.
4. **Semantic composition.** Compose refinement or elaboration at the same call sites. Use the explicit
   invariant of a composite rule to handle zero iterations, internal steps, restarts and exits. For every
   branch derive both its unconditional facts and the same input-to-output implications. Evidence that a graph
   is well typed cannot justify a change in its meaning.
5. **Implementation correspondence.** For primitives match the generated bounds to the attribute lists,
   all four Boolean bodies and the call to the named method. For handwritten implementations check every
   generic premise, intermediate type and conclusion against the table above. Check the single blanket
   implementation, every local `Provides` premise, semantic permissions and the absence of alternate
   constructors or public paths that apply arbitrary rules to typed plans. Treat the
   macro, the Rust trait checker and any unverified mapping of implementations to Lean rules as part of
   the trusted boundary. Keep fixtures for both missing and spurious derivations.
6. **Shared typed boundary.** Prove once for `R: Applicable<C>` that `Plan::apply` invokes
   `<R as Rule>::apply` exactly once on the supplied receiver and owned graph. An error returns the same
   diagnostic. A success packages the returned graph with precisely one `After<R, C>`. Apply the corresponding
   graph theorem and `Provides` derivation for each rule selected by an authorized schedule. If extraction
   cannot cover the thin generic wrapper, record its implementation and the Rust type-checking
   correspondence as a trusted boundary. The graph methods and actual combinator control flow still
   require extraction.

The theorem for the extracted computation alone cannot establish that the procedural macro translated the
programmer input correctly. Review the small parser and emitter, keep expanded fixtures and test both
directions of correspondence in section 10.

### Structural Evidence Laws

Each primitive either adds, drops or keeps each key independently. The second step of a sequence
overrides the first action unless it keeps the key. Intersecting with the unchanged path turns an
addition into a keep. These operations close over the same three actions. Consequently every transfer
is monotone and idempotent. The latter means `T(R, T(R, X)) = T(R, X)`, even when another graph rewrite
would change the result. Applicability depends only on available keys for a fixed eligible schedule.
Equal key sets are interchangeable by extensionality. Adding facts preserves applicability.

This standalone Lean model proves those statements for the structural fragment. `Includes x y` means
that `y` contains every fact in `x`. The `effect` function models the static calculation, including
hypothetical inputs on which execution would be inadmissible. The model assumes semantic eligibility
and leaves the soundness premise of `semantic_carry` to the graph proof.

The last theorem treats each step as a total function returning `Except`. Here `refines g h` means
that `h` refines `g`. The state can include a graph, world and remaining budget. The proof explicitly
requires transitivity and diagnostic transport. Apply it only to steps satisfying those hypotheses.
The extracted program also needs proofs of normal return and correspondence with the Rust result type.

```lean
import Std

namespace SailPlan.Evidence

inductive Action where
  | add | drop | keep

variable {Key : Type}

abbrev Facts (Key : Type) := Key → Prop
def Includes (x y : Facts Key) := ∀ k, x k → y k

def run : Action → Prop → Prop
  | .add, _ => True
  | .drop, _ => False
  | .keep, p => p

def chain (a : Action) : Action → Action
  | .keep => a
  | b => b

def skip : Action → Action
  | .drop => .drop
  | _ => .keep

theorem chain_correct (a b : Action) (p : Prop) :
    run (chain a b) p ↔ run b (run a p) := by
  cases b <;> rfl

theorem skip_correct (a : Action) (p : Prop) :
    run (skip a) p ↔ p ∧ run a p := by
  cases a <;> simp [skip, run]

inductive Schedule (Key : Type) where
  | primitive (needs : Facts Key) (effect : Key → Action)
  | sequence (first second : Schedule Key)
  | optional (body : Schedule Key)
  | loop (body : Schedule Key)

def effect : Schedule Key → Key → Action
  | .primitive _ f, k => f k
  | .sequence a b, k => chain (effect a k) (effect b k)
  | .optional a, k => skip (effect a k)
  | .loop a, k => skip (effect a k)

def output (r : Schedule Key) (x : Facts Key) : Facts Key :=
  fun k => run (effect r k) (x k)

theorem monotone (r : Schedule Key) {x y : Facts Key} (h : Includes x y) :
    Includes (output r x) (output r y) := by
  intro k
  unfold output
  cases effect r k <;> simp [run]
  exact h k

theorem idempotent (r : Schedule Key) (x : Facts Key) :
    output r (output r x) = output r x := by
  funext k
  unfold output
  cases effect r k <;> rfl

def applicable : Schedule Key → Facts Key → Prop
  | .primitive needs _, x => Includes needs x
  | .sequence a b, x => applicable a x ∧ applicable b (output a x)
  | .optional a, x => applicable a x
  | .loop a, x => applicable a x ∧ applicable a (output a x)

theorem strengthen (r : Schedule Key) {x y : Facts Key} (h : Includes x y)
    (ok : applicable r x) : applicable r y := by
  induction r generalizing x y with
  | primitive needs f => exact fun k hk => h k (ok k hk)
  | sequence a b ha hb => exact ⟨ha h ok.1, hb (monotone a h) ok.2⟩
  | optional a ha => exact ha h ok
  | loop a ha => exact ⟨ha h ok.1, ha (monotone a h) ok.2⟩

theorem reenter (r : Schedule Key) (x : Facts Key)
    (ok : applicable r (output r x)) : applicable r (output r (output r x)) := by
  rwa [idempotent]

theorem lift_singleton (r : Schedule Key) (x : Facts Key) (k : Key)
    (carry : output r (fun j => j = k) k) (known : x k) : output r x k := by
  have h : Includes (fun j => j = k) x := by
    intro j equal
    exact equal.symm ▸ known
  exact monotone r h k carry

theorem semantic_carry (r : Schedule Key) (x before after : Facts Key) (k : Key)
    (sound : ∀ y, applicable r y → Includes y before → Includes (output r y) after)
    (ok : applicable r x) (valid : Includes x before)
    (carry : output r (fun j => j = k) k) (holds : before k) : after k :=
  sound before (strengthen r valid ok) (fun _ h => h) k
    (lift_singleton r before k carry holds)

variable {Graph Diagnostic : Type}

def execute (first second : Graph → Except Diagnostic Graph) (g : Graph) :=
  match first g with
  | .error d => Except.error d
  | .ok middle => second middle

variable (safe : Graph → Prop) (facts : Graph → Facts Key)
  (refines : Graph → Graph → Prop) (justified : Graph → Diagnostic → Prop)

def sound (r : Schedule Key) (step : Graph → Except Diagnostic Graph) :=
  ∀ x g, applicable r x → safe g → Includes x (facts g) →
    match step g with
    | .error d => justified g d
    | .ok h => safe h ∧ Includes (output r x) (facts h) ∧ refines g h

theorem sequence_sound (a b : Schedule Key) (first second : Graph → Except Diagnostic Graph)
    (ha : sound safe facts refines justified a first)
    (hb : sound safe facts refines justified b second)
    (compose : ∀ g m h, refines g m → refines m h → refines g h)
    (transport : ∀ g m d, refines g m → justified m d → justified g d) :
    sound safe facts refines justified (.sequence a b) (execute first second) := by
  intro x g ok valid known
  obtain ⟨entry, nextEntry⟩ := ok
  have left := ha x g entry valid known
  unfold execute
  cases e : first g with
  | error d => simpa [e] using left
  | ok m =>
    rw [e] at left
    obtain ⟨middleSafe, middleFacts, gm⟩ := left
    have right := hb (output a x) m nextEntry middleSafe middleFacts
    dsimp only
    cases f : second m with
    | error d =>
      rw [f] at right
      exact transport g m d gm right
    | ok h =>
      rw [f] at right
      obtain ⟨finalSafe, finalFacts, mh⟩ := right
      refine ⟨finalSafe, ?_, compose g m h gm mh⟩
      intro k hk
      exact finalFacts k ((chain_correct (effect a k) (effect b k) (x k)).mp hk)

end SailPlan.Evidence
```

#### A Worked Carry Derivation

Take `A = SimplifyPredicates`, `B = EliminateRedundantProjections` and `K = ColumnsResolved`.
The Rust implementation of `Carries<K> for Then<A, B>` asks for
`After<B, After<A, Assume<K>>>: Satisfies<K>`. The blanket implementation reduces this to
`B: Provides<After<A, Assume<K>>, K>`. The singleton contains the column fact. The simplifier
preserves it and projection removal ensures it. The premise holds even though the singleton lacks
`WellTyped` and cannot justify a call. For a stronger example, replace `A` with a rewrite that ensures
typing but omits column resolution, and `B` with a resolver that requires only typing and ensures
resolved columns. The first output loses `K`. The second restores it. The sequence still carries `K`.

`lift_singleton` proves the inference for any input containing `K` by monotonicity. Conversely, an
independent action that drops `K` cannot return it on any input. This gives the
[unchanged-path intersection](#evidence-for-unchanged-paths) and justifies forwarding `Carries` through
both wrappers without a second recursive search in `C`.

There is a separate claim about execution. For a fixed admissible success let `before` and `after` be
the sets of **all true graph predicates**. A sound execution theorem must work for every input fact set
consistent with the same graph, without changing execution or its world assumptions. Strengthen the
known set to `before`. Applicability persists, and the graph computation is independent of evidence.
Apply `lift_singleton` and the output theorem to obtain `after K` whenever `before K`, even if `C` did
not expose `K`. This reasoning uses mathematical facts only. It creates no Rust evidence and runs no
predicate scans. To avoid circularity, establish the graph theorem inductively on the rule structure,
using this consequence for already proved children. For a primitive, weaken each ensured fact to an
implication and take each preservation implication directly. Pointwise carry is reflexive and transitive.

### Proving Sequences and Control Flow

For `Then<A, B>` prove the extracted first call safe under its entry premises. On failure prove the
diagnostic is justified and that the second call is absent. On success the intermediate graph satisfies
`T(A, X)`, which supplies the second applicability premise. Transport world, ownership, interface and
budget conditions separately. Apply the second graph theorem. Compose safety, evidence and refinement,
or the appropriate elaboration judgments. Transport a second-step diagnostic back to the original
request with its source identity, precedence and resource history. Propagating the Rust error value
alone proves only control flow.

For `Optional` split on the flag. In the disabled case the input meets the same requirements, carry follows by
reflexivity and the skip permission justifies identity refinement. In the enabled case apply the inner
transformation theorem, weaken its postcondition and transport its diagnostics. In both cases the intersection
theorem establishes exactly the advertised evidence. The same reasoning applies to nested controls.

For the logical schedule, prove that `LowerSubqueries` refines the analyzed input and establishes
`Decorrelated` on every success. Prove that the optional round carries this fact. The zero-round case
then follows from the lowering theorem alone. Repeat the argument from the saved input on each restart.

For `FixedPoint` use `Aeneas.Std.loop.spec_decr_nat` on the extracted loop. Take the natural value of the
remaining fuel as the measure. Fix the initial graph and world. The invariant on the current state records
graph safety, inner applicability, public interface, semantic refinement of the original graph, carry from the
original graph for every advertised key, valid world assumptions, remaining allowance and statement budget.
Associate a normal Rust result with either a successful graph satisfying the postcondition or a justified
diagnostic. A panic or divergence does not satisfy this postcondition.

1. Establish the invariant at entry by admissibility and reflexivity. Zero fuel takes the unchanged exit.
   Track `X` before the first round and `T(R, X)` after any positive number of rounds. The two Rust
   applicability premises cover these cases. Use `idempotent` and `reenter` to discharge every later
   static obligation. Prove semantic repeatability and closure of the actual graph hypotheses separately.
2. Under positive fuel prove safe subtraction and account for the comparison and inner call. Apply the inner
   theorem, compose carry and refinement, recover requirements and reestablish safety and the world and budget
   conditions. Each `ControlFlow.cont` must strictly decrease the measure.
3. For every `ControlFlow.done` prove the postcondition. Include stability, fuel exhaustion, all early exits
   and errors from the rule or comparison. Exhaustion of optional rounds alone proves a valid result.
   Stability requires the separate comparison theorem in section 6. Bound successful work and prove progress
   under sufficient resources.
4. **Diagnostic transport** requires its own lemma. Show that an error justified on the current graph under
   the current budget is justified for the initial request, preserving source identity, ordering and relevant
   resource history. Success refinement alone does not imply this. Where this fails, restrict the rewrite or
   use a specialized fallback with its own proof.

A separate handwritten Lean 4.35 prototype checked the intersection and carry laws, optional execution, the
bounded loop and a combined evidence and refinement theorem under explicit hypotheses. With `Aeneas` and
`CoreModels` imported, it used `Aeneas.Std.RustM`, `WP.spec`, `CoreModels.core.result.Result`, `loop` and
`ControlFlow` without proof holes or nonstandard axioms. This establishes feasibility of the proof pattern.
The proposed Rust generic bodies still need extraction and a correspondence proof. For proof style see
[the existing Sail verification](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/lean/scenarios/common-utils/CommonUtils/Verification/CivilFromDays.lean).
In the pinned Aeneas sources consult `WP.lean` for the decreasing loop rule and `Issue1436LoopGenerics.lean`
for a generated generic loop.

### Extraction and Proof Dependencies

Use [the existing Lean verification workflow](/development/recipes/lean-verification.md),
[hax configuration](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/hax.toml),
[Lake project](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/lakefile.toml)
and [Lean pin](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/lean-toolchain).
Give the four crates in the pure planning path separate hax scenarios and Lake libraries. Extract each
shared definition once in its owning crate. Generate providers before consumers, starting from a clean
set of outputs.

| Scenario and library               | Rust package          | Linked providers                            | Selected code                                                                                                     |
| ---------------------------------- | --------------------- | ------------------------------------------- | ----------------------------------------------------------------------------------------------------------------- |
| `plan-core` / `PlanCore`           | `sail-plan-core`      | None                                        | Graph, constraints, fragment extraction, portable checks, evidence traits, combinators and reference evaluation   |
| `plan-analyzer` / `PlanAnalyzer`   | `sail-plan-analyzer`  | `PlanCore`                                  | Analysis rules and their expanded contracts                                                                       |
| `plan-optimizer` / `PlanOptimizer` | `sail-plan-optimizer` | `PlanCore`                                  | Lowering, optimization, preparation, physical rules, expanded contracts and proposal replay                       |
| `plan-engine` / `PlanEngine`       | `sail-plan-engine`    | `PlanCore`, `PlanAnalyzer`, `PlanOptimizer` | Typed construction and application, schedules, budgets, requests, responses, continuations, restarts and dispatch |

Set each `output-dir` to `../../lean/scenarios/<scenario>` relative to the Rust crate. Register the
corresponding library with `srcDir = "scenarios/<scenario>"` and include it in `defaultTargets`. Keep
`project-files = false`. Extract the engine independently against the three provider libraries.
Include the production `start` and `resume` transitions. The core scenario owns these files.

```text
lean/scenarios/plan-core/
  translation.json                   generated provider names
  PlanCore.lean                      library root importing extraction and proofs
  PlanCore/
    Extraction.lean                  generated entry point
    Extraction/                      generated types and functions
    Assumptions/FunsExternal.lean    reviewed external definitions when needed
    Model/                           World, Values, Scope, Behavior and Contracts
    Verification/                    Graph, Constraints, Evidence and Combinators
```

Keep rule proofs with their owning scenario. Import the core model and lemmas into analyzer and
optimizer proofs. Compose them in `PlanEngine.Verification.Pipeline`. Keep generated imports directed
towards provider extraction modules so no generated file depends on a downstream proof.

Follow the pinned Aeneas
[roundtrip-lib](https://github.com/pereq-dev/aeneas/tree/41977a5c4d200838c3db2997e962f2e2d079ab68/tests/src/roundtrip-lib)
and [roundtrip-user](https://github.com/pereq-dev/aeneas/tree/41977a5c4d200838c3db2997e962f2e2d079ab68/tests/src/roundtrip-user)
fixtures. Set `aeneas-args = ["-emit-json"]` on the core. Each intermediate scenario consumes core
names and emits its own. For example, use these additional Aeneas arguments in `plan-analyzer`.

```toml
aeneas-args = [
  "-emit-json",
  "-external-names", "../../lean/scenarios/plan-core/translation.json",
  "-extra-includes=PlanCore.Extraction",
]
```

hax runs Aeneas from the target crate and supplies `-split-files`. The pinned Aeneas fork writes
`translation.json` at the scenario destination and places generated Lean files in the extraction
subdirectory. For the engine, pass `-external-names` once for each distinct provider manifest and
`-extra-includes=PlanCore.Extraction,PlanAnalyzer.Extraction,PlanOptimizer.Extraction`.
Pass the core manifest only once per invocation. Reject duplicate Rust patterns and missing
mappings for required items. Regenerate manifests and consumers together for the same revision, tool
pins, target and compatible feature settings. Verify that a linked trait call resolves to the provider
implementation and that all scenarios use the same graph type.

The fixtures demonstrate name linking. The first project gate must also exercise generic calls across
these crate boundaries. Extract the engine schedule applying analyzer `TypeCoercion` followed by optimizer
`SimplifyPredicates`. Trace both calls through the core traits to their actual methods and predicates.
Check the methodless `Provides` and `Satisfies` derivations against Rust expansions separately.

Model the service as a source of responses. Prove the engine checks them and preserves the saved
schedule and budget across suspension. Extract proposal validation and replay while excluding optimizer
search. The macro runs before extraction. No service or backend library is needed to prove the engine.
The schedule proof ends at the portable statement. Extract fragment construction and validation
in the core. Prove composition for a job that connects the returned ports according to the extracted
dependencies. Check actual job assembly, transport and DataFusion lowering against this contract.
Treat the asynchronous loop, provider I/O, backend admission, live binding and kernel construction
as separate contracts until verified. Test the actual callers against those contracts.

Use generated signatures as the authority. A handwritten `Verification/Adapter.lean` in each scenario
normalizes the extracted computation and returned mutable state. Distinguish an outer extraction
failure or divergence from a returned Rust `Err`. Prove normal return as well as the success or
classified error postcondition. Avoid alternate executable code behind
extraction-only configuration. Pin the same arithmetic widths and overflow policy and review generated
external definitions.

| Proof Target                | Obligations                                                                                                                                                                                                                                                                                                                                                              |
| --------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `constraint_reflects`       | Each individual predicate terminates normally and is true exactly when its independent specification holds. Boundary admission establishes representation safety and all guarantees the importer publishes.                                                                                                                                                              |
| `contract_characterization` | Each generated function returns normally and characterizes exactly its declared predicates or preservation implications. Cover all four empty conjunctions, including an empty carry union.                                                                                                                                                                              |
| `combinator_sound`          | Prove structural transfer, singleton lifting, semantic carry, intermediate applicability, unchanged-path admissibility, reentry, diagnostic transport, termination and refinement of the extracted sequence, optional branch and bounded loop.                                                                                                                           |
| `compatible`                | For every edge, derive the consumer requirements from unconditional results and preserved facts backed by input evidence. Include branches, loop back edges, zero iterations and restarts.                                                                                                                                                                               |
| `append_preserves`          | Prove valid leaf initialization. Each successful append preserves prior lookups and returns the fresh relation root. Failure preserves the previous root and relation sequence. Prove root selection, root-neutral allocation and suspension separately.                                                                                                                 |
| `rebuild_preserves`         | Induct on the frozen combined rank. Prove prefix preservation across every arena, frame restoration between siblings, correct edge reconstruction and the full postcondition of skipped or synthesized subtrees. Prove compaction up to a bijection on retained entries. During import allow equivalent descriptions to share an entry while keeping distinct use sites. |
| `resource_import_sound`     | Prove typed lookup, source and snapshot agreement, import and remapping, reachability, and preservation of stable meanings through graph and fragment encoding. State external answer assumptions explicitly.                                                                                                                                                            |
| `resume_sound`              | Relate each accepted response to a pending request in the same statement and generation. Preserve saved inputs, evidence and remaining work accounting on resume and restart.                                                                                                                                                                                            |
| `dispatch_sound`            | Derive every dispatch fact from the authorized schedule. Show that erasure preserves the graph and that backend admission checks the same predicates. Recheck affected properties at range binding and all task requirements at fragment admission.                                                                                                                      |
| `extract_fragment_sound`    | Prove closure over all contract roots, total remapping and preservation of each port contract. Substituting the declared producers for the fragment inputs must recover the connected semantics including shared evaluation, control dependencies and errors.                                                                                                            |
| `materialization_sound`     | Show that local and worker resolution binds each required definition to an authorized, compatible object for its full use or fails before that use.                                                                                                                                                                                                                      |
| `analyze_sound`             | Under valid answers the resulting schema and bindings satisfy the independent elaboration judgment. A semantic error is justified by that judgment. For the supported fragment and sufficient resources a derivable success cannot be rejected.                                                                                                                          |
| `apply_sound`               | For each authorized application, relate the single shared `Plan::apply` call to `Rule::apply`. Preserve the exact error or return the successful graph with one `After` layer. Record the trust boundary if extraction omits the wrapper.                                                                                                                                |
| `rule_refines`              | For every admitted instance the graph method returns normally under its explicit requirements. Each success establishes its unconditional guarantees, conditional preservation and the relevant semantic judgment. Each failure is justified. Prove every guard and search replay, including rejection and unchanged paths.                                              |
| `compile_terminates`        | Induct on remaining compiler budget and the decreasing local traversal measure. State finite local work, cancellation and planning service assumptions. Separately show a finite successful derivation has a sufficient budget.                                                                                                                                          |
| `execute_sound`             | With adequate resources and matching oracles every supported finite run terminates in success or a permitted SQL error. Success satisfies the operational semantics and output facts. Errors have permitted traces. Exclude stuck, unsupported and exhausted outcomes under these premises.                                                                              |
| `strategy_refines`          | Prove logical invariance under strategy-only changes, exhaustive family checks and conditional simulation for every choice. Prove enforcement discharges the premises on actual ports. Verify explicit operation insertion separately.                                                                                                                                   |
| `compile_refines`           | Compose elaboration, logical rules, provider contracts, implementation selection, enforcement, exchange decisions and binding in one world. Relate the final observation to the analyzed meaning of the original statement.                                                                                                                                              |

A proof about extracted Rust applies to the selected code under the extraction and compiler assumptions. SQL
parsing, protocol decoding, catalog answers, foreign UDFs, format implementations, kernel adapters, storage
transactions and the scheduler remain separate trust boundaries until independently verified. State these
assumptions per theorem. An end-to-end production claim also needs a simulation from each actual kernel and
transport to its contract. Differential testing provides evidence for those assumptions.

## 9. Public APIs and Diagnostics

During coexistence, add `optimizer.planner` (`legacy` or `unified`, initially `legacy`) to
[the configuration schema](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-common/src/config/application.yaml) and `OptimizerConfig`. Support
`SAIL_OPTIMIZER__PLANNER=unified`. Install a typed selection on the server session in
[the session factory](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-session/src/session_factory/server.rs). Fix the mode for the statement,
including auxiliary queries. Worker sessions receive a versioned executable fragment and never choose a planner.

Expose the asynchronous `analyze`, `compile`, `input_files`, `explain`, `resolve_type` and `execute` APIs
through `sail-plan-service`. Share option capture, diagnostics, authorization and cleanup. Each operation
selects a fixed engine schedule with an explicitly bounded consumer. The service runs `start` and
`resume` until completion, failure or cancellation. `compile` returns a backend `CompiledStatement`
and optional snapshots at selected rule boundaries. `execute` submits the admitted statement and its
lease to the injected `JobRunner`. Ordinary `explain` renders the corresponding snapshots without
submitting a job. Format diagnostic text at the edge from a structured class,
parameters, SQL span or Connect site and cause chain. Redact secrets in traces and explain output.

| Caller or Request                                                                                                                                                              | Required Behavior                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [Connect execution](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-spark-connect/src/service/plan_executor.rs)                       | Preserve separate dispatch for relation and command roots, streaming starts, writes, registrations, temporary views, checkpoints, result schemas, cancellation and metrics. Route function registration and [native config updates](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-spark-connect/src/service/config_manager.rs) through the same selection. Rebuild affected functions and synchronize the session timezone on changes. |
| [Flight SQL](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-flight/src/service.rs)                                                   | Classify by `PlanRoot`. Preserve eager command execution and stored result handling, query streams and ticket lifetime. Do not repeat a command when reading a ticket.                                                                                                                                                                                                                                                                                                            |
| [AnalyzePlan](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-spark-connect/src/service/plan_analyzer.rs) `IsLocal` and `IsStreaming` | Inspect syntax without I/O. Commands are local and nonstreaming. Local and cached local roots are local. Compute streaming over the current relational input roles, including CTEs, references and grouped-map initial inputs.                                                                                                                                                                                                                                                    |
| `Schema` and `TreeString`                                                                                                                                                      | Stop after the same analysis used for execution, including CTEs and function rewrites. Return visible names, metadata and nullability. Respect tree depth.                                                                                                                                                                                                                                                                                                                        |
| `InputFiles`                                                                                                                                                                   | Inspect surviving scans after logical optimization. Use read-only listing preparation before metadata substitution or format expansion obscures the original scans. Resolve registered partitions with filters, respect globs and direct-file rules, percent-encode, sort and deduplicate as in [listing](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-data-source/src/listing/input_files.rs).                                       |
| `DdlParse`, `JsonToDdl` and `SparkVersion`                                                                                                                                     | Share the type codec and configured defaults where applicable. Keep protocol-only conversions and version reporting independent of execution.                                                                                                                                                                                                                                                                                                                                     |
| `SameSemantics` and `SemanticHash`                                                                                                                                             | Proposed additions over analyzed plans. Both handlers currently report unimplemented. Specify and test Spark compatibility before enabling them.                                                                                                                                                                                                                                                                                                                                  |
| `Persist`, `Unpersist` and `GetStorageLevel`                                                                                                                                   | Preserve current no-op and placeholder behavior until a separate cache implementation owns the lifecycle.                                                                                                                                                                                                                                                                                                                                                                         |
| [EXPLAIN](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-plan/src/explain.rs)                                                        | Support unspecified, simple, extended, cost, formatted, verbose, codegen and analyze modes. Capture initial, analyzed, optimized, physical and distributed forms from one run. Render choices under their operators in physical output. Keep logical output independent of strategy selection. Preserve partial output on physical errors. Only an explicit execution mode may run the input to obtain metrics.                                                                   |

Rendering operates on snapshots. Neither rendering nor a diagnostic retry invokes the optimizer or executes
effects again. Keep stable field and operator labels, show estimates separately from exact facts and include
exchange producers, read modes, placement and skipped rule reasons in verbose output. Release read-only leases on every exit.

## 10. Coverage and Verification Gates

### A Coverage Inventory That Can Fail

At migration start freeze the effective baseline from the pinned dependencies and session configuration. Keep
a machine-readable inventory alongside the tests with one entry per input variant, registered rule occurrence,
custom extension, function family, source operation and public entry point. Record the source symbol, target
owner, feature guard, order constraints, proof or external contract, test case and disposition. The
dispositions are implemented, intentionally unsupported with a baseline diagnostic, or pending. A pending
entry blocks retirement for that path.

- Generate the input inventory from exhaustive matches on the legacy types `QueryNode`, `CommandNode`, `Expr`,
  `DataType`, `Literal` and nested slot enums while the old types exist. Cover protocol conversions, SQL-only
  paths and persisted payloads. Reject wildcard conversion arms. Retain representative fixtures after
  deletion.
- Capture analyzer, function rewrite, logical and physical rule schedules with relevant flags enabled and
  disabled. Differentiate repeated occurrences by position. Include work outside registration lists, such as
  shared CTE restarts, metadata shortcuts, range planning, format callbacks and cluster rewrites. Require an
  explicit mapping for fused or retired rules.
- Inventory every operator family and each strategy variant, including families with a single execution path.
  Map each to its selector where applicable, legality checks, input obligations, simulation proof, codec,
  explain rendering and kernel. Require exhaustive matches so a new variant exposes missing coverage.
- For each new operator require edge enumeration, applicable constraint predicates, schema and property
  derivation, effect classification, evaluation or a named external contract, local and cluster lowering,
  explain, codec and tests. Fail if the driver advertises a capability the worker cannot decode.
- Check the resolved dependency graphs of server, worker-only and combined builds. Reject dependencies
  between analyzer and optimizer, from engine to service or backend, and from backend to any planning
  crate except core. Build a worker without service, engine, analyzer or optimizer, including through
  session and format dependencies. Exercise identical task admission in the combined build.

### Test Layers

| Layer                    | Acceptance Evidence                                                                                                                                                                                                                                                                               |
| ------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Core utilities           | Small generated graphs, invalid indices and cycles, shadowing, duplicate names, old-to-new binder maps, compaction, invalid exchange edges and inconsistent portable manifests                                                                                                                    |
| Analyzer and optimizer   | Compare snapshots at each scheduled checkpoint to independent fixtures, current gold tests and Spark behavior. Include the self-join in section 1, invalid nested names, hidden `ORDER BY`, correlated cardinality, null-aware anti joins, volatile shared CTEs, grouping sets and type metadata. |
| Engine                   | Replay deterministic response batches. Reject missing, duplicate and stale responses. Check proposal rejection, budget exhaustion across restarts and preservation of saved branches.                                                                                                             |
| Service                  | Exercise concurrent lookups, cancellation, auxiliary queries and cleanup. Check that only full compilation hands a graph to the backend and ordinary explain never submits the input job.                                                                                                         |
| Backend                  | Compare statement and fragment checks with the corresponding core predicates. Exercise local and worker bindings, range instantiation, expired leases and missing kernels.                                                                                                                        |
| Providers                | Test exact and inexact filtering against full reads across null pages, floating-point edge cases, collations, schema changes, partition filters, snapshot pins, deletion vectors and positional deletes. Exercise an exact-to-inexact downgrade.                                                  |
| Physical and distributed | Compare single task, local and local-cluster execution for offsets, ties, explicit partitioning, writer ordering, file metadata, empty builds with failing probes, shared broadcast limits, nested ranges, spill, retries and driver commits. Include all supported shuffle transports.           |
| Effects and flow         | Inject failure before and after publication, duplicate attempts, cancellation, cleanup and stale resource handles. Check ordered markers, retractions, bounded collection and unsupported streaming diagnostics.                                                                                  |
| Performance              | Compare planning time, allocation, node growth, peak memory, stage count, scan work and execution time on nested plans, repeated views, TPC-H and TPC-DS. Investigate regressions against recorded baselines before switching defaults.                                                           |

Test mandatory lowering with zero, one and many optional rounds. Run the
[correlated scalar cases](https://github.com/lakehq/sail/blob/415a15dbaf2c54e987b3565e4daf4891c6e5f618/python/pysail/tests/_dev/spark/features/correlated_queries.feature)
including missing, single and multiple matches, nested ordered limits and demanded cardinality errors.
Include `EXISTS`, projected `NOT IN` with nulls, lateral references and a CTE restart. Check the result
or diagnostic and require `Decorrelated` at dispatch for every successful compilation.

Test the construction API on owned graphs.

- Run `filtered_join`. Check the returned identifier and root at every step, preserve the left branch while
  working on the right and compare all prior lookups. Suspend after the right scan and resume the join.
- Reject invalid inputs, capacity overflow and failed reservation without replacing the root. Check that
  adding expressions, types, values and resources never selects a new root.
- Select an older relation, reject an invalid selection, nest a subquery in a command input and restore a
  command root. Verify that only publication discards unreachable siblings and that all retained edges,
  including exchange edges, survive renumbering. Reject mutable access through `Plan<C>` at compile time.

Test resource ownership and reachability at each boundary.

- Resolve a self-join through one source definition and one pinned snapshot. Require different sites,
  attribute bindings, projections and residual decisions. Repeat with two explicit versions. Reuse a function
  definition for calls with different inferred fields and preserve both evaluation sites.
- Reject a `FunctionId` in a source lookup at compile time. Reject out-of-range indices, a snapshot for
  another source and incompatible overloads at admission. Check unresolved syntax, a source with no snapshot
  requirement and a stale reply after cancellation. Run the synchronous predicates without a live registry.
- Import two graphs whose local indices collide. Share only equivalent definitions. Compact, serialize and
  decode an execution fragment with deliberately renumbered entries. Compare decoded meanings and verify that
  unreachable definitions, live handles, leases, credentials and lookup caches are absent.
- Compare local and worker materialization. Reject an unknown key, wrong version, expired lease, incompatible
  signature, missing capability and an attempt to reuse authorization from another statement. Cover failed
  batches, retries and release after the last reader.
- Pause the first live read after the provider selects version `v` but before the registry installs it.
  Commit `v + 1`, start a second read of the same table and confirm it waits. Resume the first read.
  Require one acquisition and version `v` for both reads, including a metadata-only read followed by a
  full scan. Verify an explicit read of `v + 1` leaves the live pin intact. Cancel a pending acquisition
  and verify all waiters finish and a late reply cannot install a pin.

Test fragment extraction and task execution together.

- Round-trip the two-shuffle join. Execute the decoded join fragment with supplied readers and no
  original graph, catalog or planning services. Compare schemas, multiplicities, ordering and errors
  against local execution. Cover a no-input fragment and a terminal command on the driver.
- Give one write two compatible readers with distinct modes. Require one producer and two ports.
  Preserve distinct writes with equal payloads. Reject a read targeting a scan, a dependency cycle,
  mismatched partition counts, a swapped port and a missing parameter.
- Use `Hash(a + b)` only in the output contract. Renumber every arena and verify identical channels.
  Reject missing routing expressions. Check range split points and barriers across fragments.
- Assert the unified wire format contains no DataFusion plans or expression payloads. Retry a task
  with fresh readers and writer, cancel it before the second input opens and check reader cleanup.
  Verify disjoint file assignments across tasks and fail on an unavailable selected kernel.

Test the boundary between strategy selection and enforcement directly.

- Compile the operator examples. Require compilation to fail for a `SortStrategy` assigned to `Join.strategy`
  or a strategy field on `Filter`. Reject mismatched wire payloads before constructing a typed graph.
- Resolve a join condition while leaving its strategy pending. Reject pending choices, invalid build sides,
  unsupported hash keys, mismatched aggregate state layouts and invalid partial-sort prefixes. Change only the
  strategy and check that the logical interpretation is stable.
- Give a legal partitioned hash join incompatible input routing. Expect `ImplementationsSelected` to hold and
  `RequirementsMet` to fail. Enforce the missing exchanges, check both predicates and compare results against
  matching pairs. Include a case with already aligned inputs that needs no exchange.
- Exercise both build sides for outer, semi, anti, mark and null-aware hash joins. Compare local and
  cluster results with the reference interpreter for unmatched build rows, matches in only one probe
  partition, matches in multiple partitions, a null in the last partition and empty inputs. Reject
  unsupported orientations at selection. Repeat the empty-build test with a failing computed probe key.
- Remove the last equality key, swap inputs, change a grouping call and shorten a sort order. Check
  invalidation or reselection and the guarantees available at the next rule. Exercise single, partial and
  final aggregation against the same reference query.

Keep user-visible execution and Arrow checks in [the BDD and Python suites](https://github.com/lakehq/sail/tree/415a15dbaf2c54e987b3565e4daf4891c6e5f618/python/pysail/tests/_dev), with
existing [gold tests](https://github.com/lakehq/sail/tree/415a15dbaf2c54e987b3565e4daf4891c6e5f618/crates/sail-gold-test) for plan and SQL regressions. Use Rust tests for compact pure
utilities. A differential harness should record the seed, world, settings, inputs, rule snapshots, proposals
and traces, shrink a failing case and reproduce it with fixed choices. Never shadow-execute a live write or an
effectful UDF.

Compare unordered deterministic results by exact decoded multiplicities. Compare ordered results with the
declared tie policy. For nondeterminism, check admissibility against the source, including nested limits,
independent of one particular reference run. Compare error class and observable prefix. A numerical tolerance
can be a useful diagnostic for floating-point aggregates. It is insufficient evidence for an exact rewrite
law.

### Contract Correspondence Tests

- Check that `Plan` and `Plan<Initial>` are interchangeable. Admit an already well-typed graph through
  construction, import and deserialization. Reject a consumer requiring `WellTyped` until an explicit rule
  establishes it. Reject invalid storage before any plan exists. Reject a constructor call specialized to
  `After<R, C>`.
- Compile the analyzer and optimizer rules in separate crates against the same core. Check that each
  local rule implements `Provides<C, K>` and the core supplies exactly one blanket `Satisfies<K>` for
  `After<R, C>`. Require a compile failure for a direct implementation on the foreign `After` type
  with a core key. Keep `Assume<K>` private to the core combinator and reject hypothetical plan admission.
- In a client crate, implement `Rule`, `Applicable<C>` and `Provides<C, WellTyped>` for a rule that simply
  returns the input graph. Confirm that raw application, composition and its type-level claim compile.
  Reject attempts to construct `Plan<After<ClientRule, Initial>>`, invoke `Plan::apply`, pass the
  composition into a trusted schedule, forge a continuation or `DispatchPlan`, or reuse a consumed
  continuation. Reject direct construction of a backend statement or checked task from private fields.
- Pass a raw graph from a client rule to backend admission. Violate each dispatch predicate separately,
  substitute a lease from another statement and exceed the authorized operation. Require rejection
  before execution. Reject an unbound worker fragment, a mismatched producer port and a range update that
  invalidates a waiting consumer. Check that a valid engine result passes with its matching lease.
- Expand annotated unit and stateful structs. Compare their visibility, fields and remaining attributes with
  the originals. Check that `method = coerce`, `method = simplify`, `method = reorder` and `method = eliminate`
  each select the corresponding inherent method. Use an instrumented fixture to verify one call with the
  supplied receiver and graph on success and error, unchanged diagnostics and no predicate scans.
- Require Rust compile failures for a missing method, an incompatible receiver or argument and a wrong result
  type. Require macro diagnostics for omitted or repeated clauses, invalid method syntax, unsupported items,
  malformed lists, duplicate keys, and a preserved key also required or ensured. Accept the same key in
  `requires` and `ensures`.
- Compare each expansion against the attribute. Check registration, the methodless `Applicable<C>`
  implementation and its input bounds, local `Provides<C, K>` bounds, the `Rule::apply` target, `Carries`
  implementations and all four `PrimitiveRule` bodies. Reject any generated `Satisfies` implementation.
  Shadow a key name in a rule crate and verify that the expansion still names the canonical core key.
  Include `requires()`, `ensures()` and both absent and empty preservation. Exhaust small synthetic before/after truth assignments. Only a
  true-to-false transition violates a single implication. Detect missing, swapped or extra keys and reversed
  implications with mutation tests.
- Test the shared `Plan::apply` with primitives and combinators. Require exactly one outer graph call, the
  original error on failure and one evidence layer on success. Reject a second typed wrapper in expansion
  snapshots. Compile the `analyze_schema` schedule and reject a caller lacking any required key. From a client
  crate accept a generic consumer of opaque plan evidence. Reject field access, unchecked construction
  and typed application outside the private engine schedule module, including from `sail-plan-service`.
- Compile `TypeCoercion` with different inputs. Expect different `After` types with the same four guarantees.
  Compile `SimplifyPredicates` with every subset of its four optional facts. Each preserved bound must be
  usable exactly when supplied, including through two nested calls. Require `WellTyped` on success. Reject
  `ColumnsBound` even when supplied on entry. Check that a later preserving rule cannot recover
  `SourcesPrepared` dropped by coercion, even on a graph where it still holds.
- Require compile failures for missing input evidence, unauthorized construction and retagging.
  Allow clients to implement `Satisfies` for their own types without admitting a plan with those types.
  Check zero storage for nested `After` types and verify that a rule type without `Send` or `Sync`
  does not by itself restrict the evidence. Measure compilation cost as static
  pipelines grow.
- Check the handwritten implementations against the inference table. Compile left- and right-nested
  sequences, a second rule enabled by the first, and a sequence that restores a dropped key before reentry.
  Reject incompatible neighbors, including inside disabled or zero-fuel wrappers. Check singleton carry
  without singleton applicability. Compare order and results with successive typed calls. Inject first and
  second errors and check call counts and diagnostic identity.
- Exercise `optimized_schema` with both flags and zero, one and many rounds. Check mandatory diagnostics
  when all optional work is skipped. Test `Optional<JoinReorder>` separately. Inspect the single outer
  `After` type on every success. Verify zero inner calls on skip, exact receiver forwarding, early stability,
  exhausted fuel, comparison failure, inner
  diagnostics, nested combinations and budget accounting. Test restart and fallback separately in specialized
  coordinators.
- Reject `Optional<LowerSubqueries>` and `FixedPoint<LowerSubqueries>`. Compile a consumer requiring
  `Decorrelated` after mandatory lowering and the optional round. Reject the same schedule if a round
  drops the fact or if the only producer runs inside a loop that permits zero iterations.
- Use a synthetic rule with an ensured key absent on entry and a distinct optional key. Check that neither
  unchanged-path wrapper exposes the new key, even when enabled. Check every input subset against the intersection rule.
  Test a graph that satisfies only one of two ensured keys before losing that key. `carries` must reject the
  pair. Require compile failures for missing entry evidence even on disabled or zero-fuel paths, unauthorized
  skips, and iteration of a rule that drops a requirement. Reject a nested skip that still loses a requirement.
- For primitive rules evaluate `requires` on the input, `ensures` on success and `preserves` and `carries` on the
  pair in tests. Compare with independent semantic fixtures. No production scan is needed. Measure pipelines
  with varying static depth, conditional proof length and distinct entry histories separately.

### Formal Gates

Start with a minimal linked extraction across core, analyzer, optimizer and engine. Inspect the four generated predicates,
individual keys, `Rule::apply` call target, receiver fields and actual generic control flow.
Check `Plan::apply` independently of rule expansion. Instantiate a sequence with an optional step inside a bounded loop. Compare generated trait
dispatch, loop state, result constructors and errors with the Rust expansions. Check the generic proofs against these definitions and prove
one composed evidence and refinement theorem, including an unchanged path. Reject opaque replacement bodies.
Extract the leaf constructor, `append` and checked root selection. Verify the two-branch example by
composing prefix and root lemmas, including a failure on the second branch. Exercise typed resource
lookups, checked arithmetic, a bounded arena walk, a suspended lookup and a domain error.
Extract one checked import and prove that a call still resolves to the same definition after compaction.
Extract a shared write with two reads and prove that reconnecting both ports preserves the single
evaluation and the output distribution, including an expression referenced only by the writer.
Regenerate the selected Rust items in dependency order. Once the proposed scenarios exist, run the
following from the workspace root.

```bash
for scenario in plan-core plan-analyzer plan-optimizer plan-engine
do
  env PYO3_PYTHON="$PWD"/.venvs/default/bin/python cargo hax extract --locked "$scenario" || exit 1
done
lake build PlanCore PlanAnalyzer PlanOptimizer PlanEngine
lake build
```

Use the same order in CI. Check the generated diff and validate that each provider manifest was
regenerated before its consumers. Fail if a consumer redeclares a provider type, substitutes an axiom
for an imported method or silently skips a required mapping. Remove a required mapping in a negative
fixture and verify that the correspondence check catches it even if the generated Lean still builds.

Check that each advertised theorem imports current generated definitions. Reject proof holes and unreviewed
external assumptions through transitive axiom reports, including `#print axioms` on entry theorems. Keep
assumption lists and tested contracts per family. Add negative examples with explicit witnesses. A nonempty
scan cannot refine to an empty result, an unordered scan cannot discharge a promised sort, a swapped binding
cannot validate by type alone, and a dropped commit cannot refine a successful write.

Track implementation, differential parity and formal coverage separately. A passing build of generated
definitions is only the extraction gate. Run the standard Rust, Python and documentation checks for
implementation changes, including the native extension and relevant Spark compatibility matrix.

## 11. Migration and Acceptance

Introduce the six planning crates and `sail-plan-macros` alongside the unchanged legacy `sail-plan`.
Start with checked graph construction, root selection, compaction and the single blanket implementation
of `Satisfies<K>` for `After<R, C>` in `sail-plan-core`. Exercise
one branching query and a nested command. In `sail-plan-engine` restrict `Plan<Initial>` admission and
`Plan::apply` to the schedule module. Suspend with a saved branch and let `sail-plan-service`
fulfill the lookup. Resume with a checked response. Exercise the handoff through the service to
`sail-plan-backend` and test backend admission in a worker-only build.

Declare `TypeCoercion` in `sail-plan-analyzer` and `SimplifyPredicates` in `sail-plan-optimizer` beside
their methods. Generate `Rule`, `PrimitiveRule`, `Applicable<C>`, `Provides<C, K>` and `Carries<K>`
from the attributes. Call the schema consumer from an engine schedule. Check both evidence layers,
conditional preservation and the loss of omitted facts. Link the extractions, compare all four Boolean
functions with the attributes and prove the composed result before porting more rules.

Replace adjacent calls with `then` in `sail-plan-engine/src/schedule/logical.rs` and compare the inferred
facts. Add `Optional` and `FixedPoint` after proving skip permission, reentry and semantic closure.
Keep rule contracts beside analyzer and optimizer methods. Compose and sequence them in the engine.
Keep candidate generation and checked replay in separate optimizer modules. Measure compilation before choosing further boundaries.

Keep temporary bridges in `sail-plan-service/src/migration/`. Translate legacy provider and function
objects there, retain them under a backend statement lease and import portable definitions into the
graph. On the unified path, temporary lowering must resolve the same validated bindings as the final
backend. Keep the legacy planner and its execution path unchanged. Remove each adapter only after
its version, capability and cleanup tests succeed.

Deliver a complete path for a small query first. Use a single input scan, a nullable filter, a projection and
a limit. Include one exact and one inexact provider, a distributed read, a checked residual rewrite, a failing
validation case and a client-visible result. Extend that path by operator family. Preserve one owner for every
decision in each mode.

| Milestone                           | Implementation and Temporary Boundary                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | Exit Condition                                                                                                                                                                                           |
| ----------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1. Graph and analysis               | Introduce `PlanGraph` construction, checked publication, operator-owned decisions, rule macros, independent predicates, statement context, linked extraction scenarios, planner switch and `from_legacy_plan`. Introduce typed `PlanResources` and a statement-scoped backend `ResourceRegistry`. Import retained facts from typed answers. Initialize unresolved choices as pending. Use `to_logical_plan` only for legacy execution of the analyzed subset. Keep a reversible mapping for duplicate fields and hidden inputs. | AnalyzePlan, diagnostics, schema, views, resource cleanup and the first proof bridge agree on the supported cases.                                                                                       |
| 2. Logical rules                    | Apply `LowerSubqueries` before chaining skippable primitives with `then` under `FixedPoint`. Prove reentry and diagnostic transport. Implement the CTE restart schedule in the engine. Bypass duplicate DataFusion analysis and optimization for unified-owned decisions. A legacy physical adapter consumes the optimized result.                                                                                                                                                                                              | Require `Decorrelated` even with zero rounds. Rule inventory, contract compatibility and intermediate fixtures succeed. No optimizer runs twice.                                                         |
| 3. Preparation and physical choices | Move asynchronous preparation to `sail-plan-service` and keep rule contracts, search, proposal checks and selectors in the optimizer. Port streaming, metadata, `Optional<JoinReorder>`, enforcement and binding. Provide a temporary `to_execution_plan` adapter for the existing runner. During partial rollout use the old physical pipeline only for paths wholly owned by it.                                                                                                                                              | Lower only validated family choices with separate evidence for selection, enforced requirements and binding. Retire `to_logical_plan` once no unified path uses it.                                      |
| 4. Exchanges and worker execution   | Port cluster rules, `ExchangeWrite`, `ExchangeRead` and range parameters. Extract checked fragments into `JobGraph`. Send Sail fragments with manifests and bind readers, DataFusion kernels and writers per task. Wire the backend job interface to `sail-execution`.                                                                                                                                                                                                                                                          | Planning, scheduling and transport use Sail types. Only task execution builds DataFusion plans. Require local and cluster parity, failure injection and proof gates before deleting `to_execution_plan`. |
| 5. Direct ingestion and retirement  | Switch SQL, Connect and Flight to direct construction on owned `PlanGraph` values. Complete the compatibility inventory, change the default, retain an explicit rollback window, then remove legacy mode and its adapters.                                                                                                                                                                                                                                                                                                      | All baseline paths are accounted for, the new default has passed deployment and rollback tests, and dependency checks find no remaining legacy plan consumer.                                            |

**Coexistence.** A server selects the pipeline before issuing external work. Until an operator family clears
its gates, keep it on the selected legacy pipeline or return an explicit unsupported diagnostic in opt-in
unified mode. Never retry a partially executed statement through a second planner. For global views shared
across modes, retain a versioned catalog envelope and an importer that preserves captured bindings and
providers. During rollout produce both readable forms only from the same captured definition and snapshot. If
safe translation is unavailable, keep the affected session group on one mode until the importer is ready. Test
create, read, refresh and drop across modes and after rollback.

**Retirement checklist.**

1. Move non-plan uses of `sail-common::spec` before deleting it. Preserve catalog column changes, create modes
   and snapshot operations, Spark interval and UDT metadata, wire discriminants such as `PySparkUdfType` and
   stored schema encodings. Audit catalog providers, `sail-common-spark`, `sail-system-store`,
   `sail-python-udf`, SQL, formats, functions and codecs. Keep wire compatibility fixtures.
2. Remove the legacy resolver, logical rewriters, rename workarounds, session extension planners, duplicated
   CTE/scalar planners and DataFusion rule registrations on the Sail path. Once consumers have moved and the rollback
   window has closed, retire the legacy `sail-plan`, `sail-logical-plan`, `sail-logical-optimizer` and
   `sail-physical-optimizer`.
3. Remove format-local planning callbacks, legacy stored views, old job rewrites and the physical extension
   codec only after all live view and worker versions have migrated or expired. Retain Arrow, task-local
   DataFusion construction and approved kernel adapters. Audit public types, dependency edges and serialization for hidden plan dependencies.
4. Delete the bridges and experimental switch. Keep the coverage inventory, negative cases, independent model
   and proof checks as ongoing gates for new operators and rules.
